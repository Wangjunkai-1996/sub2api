//go:build unit

package service

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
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

type wsInterruptCooldownCache struct {
	selectionRecoveryTestCache
	waiting         chan struct{}
	recheck, resume chan struct{}
}

func (c *wsInterruptCooldownCache) AcquireOpenAI429Attempt(ctx context.Context, id int64, model, token string, ttl time.Duration) (OpenAI429Admission, error) {
	if len(c.attempts) == 1 {
		c.attempts = append(c.attempts, id)
		close(c.waiting)
		return OpenAI429Admission{RetryAfter: 146 * time.Millisecond}, nil
	}
	if len(c.attempts) == 2 && c.recheck != nil {
		close(c.recheck)
		select {
		case <-c.resume:
		case <-ctx.Done():
			return OpenAI429Admission{}, ctx.Err()
		}
	}
	return c.selectionRecoveryTestCache.AcquireOpenAI429Attempt(ctx, id, model, token, ttl)
}

// A native OAuth route must stay unconfirmed until the follow-up really
// finishes. The control itself never consumes a turn or authorizes migration.
func TestWSReconnectInterruptedTurn(t *testing.T) {
	const start = `{"type":"response.create","model":"gpt-5.4","store":false,"instructions":"local","client_metadata":{"x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"task1\"}"},`
	const stopped = `{"type":"response.incomplete","response":{"id":"resp_A","status":"incomplete","incomplete_details":{"reason":"interrupted"},"output":[],"usage":{"input_tokens":10,"output_tokens":2}}}`
	for _, scenario := range []string{
		"disconnected", "continued", "brief cooldown", "disconnect during cooldown", "cancel during cooldown",
		"disconnect during recheck", "interrupt after cooldown", "tool already delivered", "unrelated incomplete",
	} {
		t.Run(scenario, func(t *testing.T) {
			withCooldown := strings.HasSuffix(scenario, "cooldown") || scenario == "disconnect during recheck"
			follow := scenario == "continued" || withCooldown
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
			cooldown := &wsInterruptCooldownCache{waiting: make(chan struct{})}
			if scenario == "disconnect during recheck" {
				cooldown.recheck, cooldown.resume = make(chan struct{}), make(chan struct{})
			}
			if withCooldown {
				svc.concurrencyService = NewConcurrencyService(cooldown)
			}
			account := &Account{
				ID: 2, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Concurrency: 2, Status: StatusActive, Schedulable: true,
				Extra:          map[string]any{"openai_oauth_responses_websockets_v2_enabled": true},
				SelectedEgress: &ResolvedAccountEgress{BindingID: "2:7", RouteID: 7},
			}
			field := kkaiattribution.WSInterruptField("fixture")
			done := make(chan error, 1)
			var admissions, receipts []int
			hooks := &OpenAIWSIngressHooks{BeforeTurn: func(turn int) error {
				admissions = append(admissions, turn)
				return nil
			}, AfterTurn: func(_ int, result *OpenAIForwardResult, _ error) {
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
			terminal := stopped
			switch scenario {
			case "tool already delivered":
				up.messages <- []byte(`{"type":"response.output_item.done","item":{"type":"function_call","call_id":"old","name":"edit","arguments":"{}"}}`)
				require.Equal(t, "old", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, client), "item.call_id").Str)
			case "unrelated incomplete":
				terminal = strings.Replace(stopped, "interrupted", "max_output_tokens", 1)
			case "disconnected":
				terminal = strings.Replace(stopped, `"output":[]`, `"output":[{"type":"message","role":"assistant","status":"incomplete"}]`, 1)
			}
			const interrupt = `{"type":"response.interrupt","response_id":"resp_A","mode":"discard_partial_items"}`
			writeOpenAIWSExecutionScopeRequest(t, client, interrupt)
			require.JSONEq(t, interrupt, string(next()))
			up.messages <- []byte(terminal)
			require.Equal(t, "response.incomplete", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, client), "type").Str)
			if follow {
				writeOpenAIWSExecutionScopeRequest(t, client, start+`"previous_response_id":"resp_A","input":[{"type":"message","role":"user","content":"extra"}]}`)
				if scenario == "disconnect during recheck" {
					select {
					case <-cooldown.recheck:
					case <-time.After(3 * time.Second):
						t.Fatal("continuation never reached recheck")
					}
					require.NoError(t, client.Close(coderws.StatusNormalClosure, ""))
					close(cooldown.resume)
					require.ErrorIs(t, <-done, context.Canceled)
					require.Empty(t, up.requests)
					require.Equal(t, []int{10}, receipts)
					return
				}
				if strings.HasSuffix(scenario, "during cooldown") {
					select {
					case <-cooldown.waiting:
					case <-time.After(3 * time.Second):
						t.Fatal("continuation never reached cooldown")
					}
					if scenario == "cancel during cooldown" {
						writeOpenAIWSExecutionScopeRequest(t, client, `{"type":"response.cancel"}`)
						require.ErrorIs(t, <-done, context.Canceled)
					} else {
						_ = client.CloseNow()
						<-done
					}
					require.Equal(t, []int64{2, 2}, cooldown.attempts)
					require.Empty(t, up.requests)
					require.Equal(t, []int{10}, receipts)
					return
				}
				frame := next()
				require.Equal(t, "resp_A", gjson.GetBytes(frame, "previous_response_id").Str)
				require.Equal(t, "extra", gjson.GetBytes(frame, "input.0.content").Str)
				require.EqualValues(t, 1, gjson.GetBytes(frame, "input.#").Int())
				if scenario == "interrupt after cooldown" {
					up.messages <- []byte(`{"type":"response.created","response":{"id":"resp_B","status":"in_progress"}}`)
					up.messages <- []byte(`{"type":"response.output_text.delta","delta":"resumed"}`)
					require.True(t, gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, client), field).Bool())
					require.Equal(t, "resumed", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, client), "delta").Str)
					stopB := strings.Replace(interrupt, "resp_A", "resp_B", 1)
					writeOpenAIWSExecutionScopeRequest(t, client, stopB)
					require.JSONEq(t, stopB, string(next()))
					up.messages <- []byte(strings.Replace(stopped, "resp_A", "resp_B", 1))
					require.Equal(t, "interrupted", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, client), "response.incomplete_details.reason").Str)
					_ = client.CloseNow()
					require.NoError(t, <-done)
					require.Empty(t, up.requests)
					require.Equal(t, []int{1, 2}, admissions)
					require.Equal(t, []int{10, 10}, receipts)
					return
				}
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
				require.Equal(t, []int{1, 2}, admissions)
				require.Equal(t, []int{10, 15}, receipts)
				require.True(t, route.confirmed())
				require.Equal(t, "2:7", route.bindingID())
				if scenario == "brief cooldown" {
					require.Equal(t, []int64{2, 2, 2}, cooldown.attempts)
				}
			} else {
				require.Equal(t, []int{10}, receipts)
				require.Contains(t, route.Revision, "unconfirmed/")
				group := int64(7)
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = httptest.NewRequest("GET", "/", nil)
				c.Set("api_key", &APIKey{ID: 15, GroupID: &group})
				c.Request.Header.Set("thread-id", "thread-test")
				const question = `{"role":"user","content":"next"}`
				const history = `{"role":"user","content":"first"},{"type":"reasoning","id":"rs_a","encrypted_content":"opaque","summary":[]},{"role":"assistant","content":"done"},`
				for _, tc := range []struct {
					turn, input string
					allow       bool
				}{
					{"task2", question, true},
					{"task2", history + question, true},
					{"task1", history + question, false},
					{"task2", `{"type":"item_reference","id":"ref"},` + question, false},
					{"task2", strings.Replace(history, `"encrypted_content":"opaque",`, "", 1) + question, false},
					{"task2", `{"role":"user","content":"first"},{"type":"function_call","call_id":"old","name":"edit","arguments":"{}"},` + question, false},
					{"task2", `{"type":"function_call_output","call_id":"old","output":"done"}`, false},
				} {
					frame := strings.Replace(start, "task1", tc.turn, 1) + `"input":[` + tc.input + `]}`
					prepared, err := svc.WithOpenAIWSReconnectRoute(t.Context(), c, []byte(frame))
					if !tc.allow || scenario != "disconnected" {
						require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
						continue
					}
					require.NoError(t, err)
					r := openAIWSReconnectFromContext(prepared)
					require.NotNil(t, r)
					require.True(t, r.matches(r.key, route, "2:7"))
					require.False(t, r.matches(r.key, route, "3:8"))
				}
			}
		})
	}
}
