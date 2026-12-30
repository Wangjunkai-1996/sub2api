//go:build unit

package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/kkaiattribution"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type interruptModelConn struct {
	*openAIWSReaderLoopFakeConn
	requests chan []byte
}

func (m *interruptModelConn) WriteJSON(ctx context.Context, v any) error {
	data, err := json.Marshal(v)
	if err != nil {
		return err
	}
	select {
	case m.requests <- data:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// A native OAuth route must stay unconfirmed until the follow-up really
// finishes. The control itself never consumes a turn or authorizes migration.
func TestWSReconnectInterruptedTurn(t *testing.T) {
	const start = `{"type":"response.create","model":"gpt-5.4","store":false,"instructions":"local","client_metadata":{"x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"task1\"}"},`
	for _, follow := range []bool{false, true} {
		t.Run(map[bool]string{false: "disconnected", true: "continued"}[follow], func(t *testing.T) {
			cache := &wsRouteTestCache{openAIWSSessionPreemptCacheStub: openAIWSSessionPreemptCacheStub{GatewayCache: &stubGatewayCache{}}}
			cfg := newWSFailLoudTestConfig()
			cfg.Gateway.OpenAIWS.NativeReconnectEnabled = true
			pool := newOpenAIWSConnPool(cfg)
			t.Cleanup(pool.Close)
			up := &interruptModelConn{newOpenAIWSReaderLoopFakeConn(), make(chan []byte, 4)}
			pool.setClientDialerForTest(&openAIWSSingleConnDialer{conn: up})
			svc := &OpenAIGatewayService{
				cfg: cfg, cache: cache, openaiWSResolver: NewOpenAIWSProtocolResolver(cfg),
				toolCorrector: NewCodexToolCorrector(), openaiWSPool: pool,
			}
			account := &Account{
				ID: 2, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Concurrency: 2, Status: StatusActive, Schedulable: true,
				Extra:          map[string]any{"openai_oauth_responses_websockets_v2_enabled": true},
				SelectedEgress: &ResolvedAccountEgress{BindingID: "2:7", RouteID: 7},
			}
			field := kkaiattribution.WSInterruptField("fixture")
			done := make(chan error, 1)
			var receipts []int
			hooks := &OpenAIWSIngressHooks{AfterTurn: func(_ int, result *OpenAIForwardResult, _ error) {
				if result != nil {
					receipts = append(receipts, result.Usage.InputTokens)
				}
			}}
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				group := int64(7)
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = r
				c.Set("api_key", &APIKey{ID: 15, GroupID: &group})
				c.Set(kkaiattribution.WSInterruptHeader, field)
				conn, err := coderws.Accept(w, r, nil)
				if err == nil {
					defer conn.CloseNow()
					ctx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
					defer cancel()
					_, frame, readErr := conn.Read(ctx)
					err = readErr
					if err == nil {
						err = svc.ProxyResponsesWebSocketFromClient(ctx, c, conn, account, "local", frame, hooks)
					}
				}
				done <- err
			}))
			defer server.Close()
			client := dialOpenAIWSExecutionScopeClient(t, server.URL, "thread-test")
			defer client.CloseNow()
			next := func() []byte {
				t.Helper()
				select {
				case b := <-up.requests:
					return b
				case err := <-done:
					t.Fatalf("unexpected end of session: %v", err)
				case <-time.After(3 * time.Second):
					t.Fatal("missing upstream frame")
				}
				return nil
			}
			writeOpenAIWSExecutionScopeRequest(t, client, start+`"input":[{"type":"message","role":"user","content":"first"}]}`)
			require.Equal(t, "response.create", gjson.GetBytes(next(), "type").Str)
			up.messages <- []byte(`{"type":"response.created","response":{"id":"resp_A","status":"in_progress"}}`)
			up.messages <- []byte(`{"type":"response.output_text.delta","delta":"partial"}`)
			require.True(t, gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, client), field).Bool())
			require.Equal(t, "partial", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, client), "delta").Str)
			const interrupt = `{"type":"response.interrupt","response_id":"resp_A","mode":"discard_partial_items"}`
			writeOpenAIWSExecutionScopeRequest(t, client, interrupt)
			require.JSONEq(t, interrupt, string(next()))
			up.messages <- []byte(`{"type":"response.incomplete","response":{"id":"resp_A","status":"incomplete","incomplete_details":{"reason":"interrupted"},"output":[],"usage":{"input_tokens":10,"output_tokens":2}}}`)
			require.Equal(t, "response.incomplete", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, client), "type").Str)
			if follow {
				writeOpenAIWSExecutionScopeRequest(t, client, start+`"previous_response_id":"resp_A","input":[{"type":"message","role":"user","content":"extra"}]}`)
				frame := next()
				require.Equal(t, "resp_A", gjson.GetBytes(frame, "previous_response_id").Str)
				require.Equal(t, "extra", gjson.GetBytes(frame, "input.0.content").Str)
				require.EqualValues(t, 1, gjson.GetBytes(frame, "input.#").Int())
				up.messages <- []byte(`{"type":"response.completed","response":{"id":"resp_B","status":"completed","output":[],"usage":{"input_tokens":15,"output_tokens":3}}}`)
				require.Equal(t, "resp_B", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, client), "response.id").Str)
			}
			_ = client.CloseNow()
			require.NoError(t, <-done)
			require.Empty(t, up.requests)
			cache.mu.Lock()
			route := cache.route
			cache.mu.Unlock()
			if follow {
				require.Equal(t, []int{10, 15}, receipts)
				require.True(t, route.confirmed())
				require.Equal(t, "2:7", route.bindingID())
			} else {
				require.Equal(t, []int{10}, receipts)
				require.Contains(t, route.Revision, "unconfirmed/")
			}
		})
	}
}
