package service

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/wsttft"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestOpenAIWSTTFTPerTurn(t *testing.T) {
	const create = `{"type":"response.create","model":"gpt-5.4","input":[{"role":"user","content":"hello"}]}`
	field := wsttft.Field("test-connection")
	for _, mode := range []string{OpenAIWSIngressModeCtxPool, OpenAIWSIngressModePassthrough} {
		t.Run(mode, func(t *testing.T) {
			cfg := newWSFailLoudTestConfig()
			cfg.Gateway.OpenAIWS.ModeRouterV2Enabled = true
			cfg.Gateway.OpenAIWS.IngressModeDefault = OpenAIWSIngressModeCtxPool
			up := &openAIWSCaptureConn{}
			for i, kind := range []string{"reasoning_summary_text", "function_call_arguments"} {
				for _, frame := range []string{
					fmt.Sprintf(`{"type":"response.created","response":{"id":"resp_%d"}}`, i),
					`{"type":"response.output_text.delta","delta":""}`,
					fmt.Sprintf(`{"type":"response.%s.delta","delta":"x"}`, kind),
					`{"type":"response.output_text.delta","delta":"second"}`,
					fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_%d","usage":{"input_tokens":3,"output_tokens":1}}}`, i),
				} {
					up.events = append(up.events, []byte(frame))
				}
			}
			pool := newOpenAIWSConnPool(cfg)
			t.Cleanup(pool.Close)
			pool.setClientDialerForTest(&openAIWSCaptureDialer{conn: up})
			gated := &openAIWSTTFTModeConn{openAIWSCaptureConn: up, requests: make(chan struct{}, 1), nextTurn: true}
			svc := &OpenAIGatewayService{cfg: cfg, cache: &stubGatewayCache{}, openaiWSResolver: NewOpenAIWSProtocolResolver(cfg),
				toolCorrector: NewCodexToolCorrector(), openaiWSPool: pool, openaiWSPassthroughDialer: &openAIWSSingleConnDialer{conn: gated}}
			account := &Account{ID: 454, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1,
				Credentials: map[string]any{"api_key": "sk-test"}, Extra: map[string]any{"openai_apikey_responses_websockets_v2_mode": mode}}
			results := make(chan *OpenAIForwardResult, 2)
			hooks := &OpenAIWSIngressHooks{AfterTurn: func(_ int, result *OpenAIForwardResult, _ error) { results <- result }}
			done := make(chan error, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = r
				c.Set(wsttft.Header, field)
				conn, err := coderws.Accept(w, r, nil)
				if err == nil {
					defer conn.CloseNow()
					ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
					defer cancel()
					var frame []byte
					_, frame, err = conn.Read(ctx)
					if err == nil {
						err = svc.ProxyResponsesWebSocketFromClient(ctx, c, conn, account, "sk-test", frame, hooks)
					}
				}
				done <- err
			}))
			t.Cleanup(server.Close)
			client := dialOpenAIWSExecutionScopeClient(t, server.URL, "ttft-thread")
			defer client.CloseNow()
			for i := 0; i < 2; i++ {
				writeOpenAIWSExecutionScopeRequest(t, client, create)
				var measured int
				for j := 0; j < 5; j++ {
					frame := readOpenAIWSExecutionScopeEvent(t, client)
					v := gjson.GetBytes(frame, field)
					require.Equal(t, j == 2, v.Exists(), "turn %d, frame %s", i, frame)
					if j == 2 {
						require.Equal(t, "x", gjson.GetBytes(frame, "delta").Str)
						measured = int(v.Int())
					}
				}
				select {
				case result := <-results:
					require.NotNil(t, result)
					require.NotNil(t, result.FirstTokenMs)
					require.Equal(t, *result.FirstTokenMs, measured)
					require.Equal(t, fmt.Sprintf("resp_%d", i), result.RequestID)
				case <-time.After(3 * time.Second):
					t.Fatal("missing usage")
				}
			}
			_ = client.CloseNow()
			require.NoError(t, <-done)
			require.Len(t, up.writes, 2)
		})
	}
}

func TestOpenAIWSTTFTBridge(t *testing.T) {
	field := wsttft.Field("bridge")
	for _, opt := range []string{"", field} {
		sse := "data: " + `{"type":"response.created","response":{"id":"resp_t"}}` + "\n\ndata: " + `{"type":"response.output_text.delta","delta":"body"}` + "\n\ndata: " + `{"type":"response.completed","response":{"id":"resp_t","usage":{"input_tokens":1,"output_tokens":1}}}` + "\n\n"
		up := &httpUpstreamRecorder{resp: &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(sse))}}
		svc := &OpenAIGatewayService{cfg: newWSFailLoudTestConfig(), httpUpstream: up}
		account := &Account{ID: 5881, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Concurrency: 1}
		payload := []byte(`{"type":"response.create","model":"gpt-5.5","stream":true,"input":"hi"}`)
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = httptest.NewRequest(http.MethodGet, "/v1/responses", nil)
		c.Set(wsttft.Header, opt)
		var frames [][]byte
		result, err := svc.proxyOpenAIWSHTTPBridgeTurn(context.Background(), c, account, "test-token", payload, len(payload), "gpt-5.5", "", "", "", "", 1, nil, func(data []byte) error {
			frames = append(frames, data)
			return nil
		})
		require.NoError(t, err)
		require.Len(t, frames, 3)
		require.NotNil(t, result.FirstTokenMs)
		for i, data := range frames {
			v := gjson.GetBytes(data, field)
			require.Equal(t, i == 1 && opt != "", v.Exists())
			if v.Exists() {
				require.EqualValues(t, *result.FirstTokenMs, v.Int())
			}
		}
		require.NotContains(t, string(up.lastBody), field)
	}
}
