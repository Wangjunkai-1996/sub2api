//go:build codexinterop && unit

package handler

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// The NewAPI controller test reads origin and writes done in the same fresh
// directory. Only the model provider is simulated at the transport boundary.
func TestCodexInterprojectSub2(t *testing.T) {
	dir := os.Getenv("CODEXINTEROP_DIR")
	require.NotEmpty(t, dir, "set CODEXINTEROP_DIR to the shared temporary directory")
	var warmups, inferences, signedPOSTs, signedUpgrades atomic.Int32
	var lastParent atomic.Value
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for {
			_, frame, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			if gjson.GetBytes(frame, "type").String() != "response.create" || gjson.GetBytes(frame, "stream_id").Exists() {
				t.Error("model must receive a create without the downstream stream_id")
				return
			}
			generate := gjson.GetBytes(frame, "generate")
			var id, output string
			var outputTokens int
			if generate.Type == gjson.False {
				id = fmt.Sprintf("resp_prewarm_%d", warmups.Add(1))
				output = "[]"
			} else {
				id = fmt.Sprintf("resp_business_%d", inferences.Add(1))
				lastParent.Store(gjson.GetBytes(frame, "previous_response_id").String())
				output = `[{"type":"message","id":"msg_test","role":"assistant","status":"completed","content":[{"type":"output_text","text":"yes"}]}]`
				outputTokens = 1
			}
			event := fmt.Sprintf(`{"type":"response.completed","response":{"id":%q,"model":"gpt-4o","object":"response","status":"completed","output":%s,"usage":{"input_tokens":100,"output_tokens":%d,"total_tokens":%d}}}`, id, output, outputTokens, 100+outputTokens)
			if err := conn.Write(r.Context(), coderws.MessageText, []byte(event)); err != nil {
				return
			}
		}
	}))
	t.Cleanup(provider.Close)
	target, err := url.Parse(provider.URL)
	require.NoError(t, err)
	originalClient := http.DefaultClient
	http.DefaultClient = &http.Client{Transport: codexRouteLoopback{target: target, transport: provider.Client().Transport}}
	t.Cleanup(func() { http.DefaultClient = originalClient })

	edge := httptest.NewUnstartedServer(nil)
	t.Cleanup(edge.Close)
	origin := "http://" + edge.Listener.Addr().String()
	cache := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = cache.Close() })
	attribution := func(cfg *config.Config, router *gin.Engine) {
		cfg.Gateway.NewAPIAttribution = config.NewAPIAttributionConfig{
			Origins: []string{origin}, Secret: "codexinterop-loopback-test-secret",
			SharedRelays: []config.NewAPISharedRelay{{Namespace: "interop", Origin: origin, UserID: 1, APIKeyIDs: []int64{101}}},
		}
		verify, err := middleware.NewAPIAttribution(cfg.Gateway.NewAPIAttribution, cache)
		require.NoError(t, err)
		router.Use(verify, func(c *gin.Context) {
			uid, _ := c.Request.Context().Value(ctxkey.NewAPIUserID).(int64)
			if uid <= 0 || c.Request.Context().Value(ctxkey.NewAPIOrigin) != origin {
				c.AbortWithStatus(http.StatusUnauthorized)
				return
			}
			switch c.Request.Method {
			case http.MethodPost:
				signedPOSTs.Add(1)
			case http.MethodGet:
				signedUpgrades.Add(1)
			}
			c.Next()
		})
	}
	account := service.Account{ID: 91, Platform: service.PlatformOpenAI, Type: service.AccountTypeOAuth, Concurrency: 1,
		Status: service.StatusActive, Schedulable: true, Credentials: map[string]any{"access_token": "test-only", "chatgpt_account_id": "example"},
		Extra: map[string]any{"openai_oauth_responses_websockets_v2_mode": service.OpenAIWSIngressModeOff}}
	fallback := &codexRouteHTTP{}
	_, edge.Config.Handler = continuationTestGatewayWithAccounts(t, &openAIWSUsageHandlerAccountRepoStub{account: account}, fallback, cache, &codexRouteSettings{}, attribution)
	edge.Start()
	ready := filepath.Join(dir, "origin")
	require.NoError(t, os.WriteFile(ready+".tmp", []byte(edge.URL), 0600))
	require.NoError(t, os.Rename(ready+".tmp", ready))
	require.Eventually(t, func() bool {
		_, err := os.Stat(filepath.Join(dir, "done"))
		return err == nil
	}, 100*time.Second, 50*time.Millisecond, "the NewAPI interop test did not finish")
	require.EqualValues(t, 2, signedPOSTs.Load())
	require.EqualValues(t, 1, signedUpgrades.Load())
	require.EqualValues(t, 3, warmups.Load())
	require.EqualValues(t, 3, inferences.Load())
	require.Zero(t, fallback.calls.Load())
	require.Equal(t, "resp_prewarm_3", lastParent.Load())
	t.Logf("verified POSTs=%d upgrades=%d prewarms=%d inferences=%d last_parent=%s HTTP_fallbacks=%d",
		signedPOSTs.Load(), signedUpgrades.Load(), warmups.Load(), inferences.Load(), lastParent.Load(), fallback.calls.Load())
}
