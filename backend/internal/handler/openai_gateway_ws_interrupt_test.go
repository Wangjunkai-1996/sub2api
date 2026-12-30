package handler

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/kkaiattribution"
	coderws "github.com/coder/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestOpenAIResponsesWebSocketInterrupt(t *testing.T) {
	const turn = `{"type":"response.create","model":"gpt-5.1","client_metadata":{"turn_id":"t1","x-codex-turn-metadata":"{\"turn_id\":\"t1\",\"request_kind\":\"turn\"}"},"input":[{"role":"user","content":"first"}]}`
	for _, scenario := range []string{"native", "unsupported", "server_error", "terminal_first", "ordinary_next", "unsigned", "unnegotiated"} {
		t.Run(scenario, func(t *testing.T) {
			active := scenario == "native" || scenario == "unsupported" || scenario == "server_error"
			var slots atomic.Int32
			upstream := func(conn *coderws.Conn, r *http.Request, count *atomic.Int32) {
				assert.Empty(t, r.Header.Get(kkaiattribution.WSInterruptHeader))
				ctx, cancel := context.WithTimeout(r.Context(), 6*time.Second)
				defer cancel()
				for {
					_, body, err := conn.Read(ctx)
					if err != nil {
						return
					}
					if !assert.Equal(t, "response.create", gjson.GetBytes(body, "type").Str) {
						return
					}
					n := count.Add(1)
					if n > 1 {
						if !assert.Equal(t, int32(2), n) {
							return
						}
						assert.Equal(t, "resp_first", gjson.GetBytes(body, "previous_response_id").Str)
						_ = conn.Write(ctx, coderws.MessageText, []byte(`{"type":"response.completed","response":{"id":"resp_next","status":"completed","output":[],"usage":{"input_tokens":3,"output_tokens":2}}}`))
						continue
					}
					for _, frame := range []string{`{"type":"response.created","response":{"id":"resp_first","status":"in_progress"}}`, `{"type":"response.output_text.delta","delta":"piece"}`} {
						if conn.Write(ctx, coderws.MessageText, []byte(frame)) != nil {
							return
						}
					}
					terminal := "completed"
					if active {
						_, control, err := conn.Read(ctx)
						if !assert.NoError(t, err) {
							return
						}
						assert.JSONEq(t, `{"type":"response.interrupt","response_id":"resp_first","mode":"discard_partial_items"}`, string(control))
						if scenario == "server_error" {
							_ = conn.Write(ctx, coderws.MessageText, []byte(`{"type":"error","status":500,"error":{"type":"server_error","message":"unsupported websocket event \"response.interrupt\""}}`))
							continue
						} else if scenario == "unsupported" {
							_ = conn.Write(ctx, coderws.MessageText, []byte(`{"type":"error","status":400,"error":{"type":"invalid_request_error","message":"unsupported websocket event \"response.interrupt\""}}`))
						} else {
							terminal = "incomplete"
						}
					}
					extra := ""
					if terminal == "incomplete" {
						extra = `,"incomplete_details":{"reason":"interrupted"}`
					}
					_ = conn.Write(ctx, coderws.MessageText, []byte(fmt.Sprintf(`{"type":"response.%s","response":{"id":"resp_first","status":"%s","output":[],"usage":{"input_tokens":2,"output_tokens":1}%s}}`, terminal, terminal, extra)))
				}
			}
			url, count := newOpenAIWSUserSlotTestPeer(t, func(_ int32) bool { slots.Add(1); return true }, upstream)
			target := "http" + strings.TrimPrefix(url, "ws")
			req, err := http.NewRequest(http.MethodGet, target, nil)
			require.NoError(t, err)
			if scenario != "unsigned" {
				signer, err := kkaiattribution.NewSigner([]string{strings.TrimSuffix(target, "/openai/v1/responses")}, wsSlotTestSecret)
				require.NoError(t, err)
				ok, err := signer.ApplyRequest(req, kkaiattribution.Claims{RequestID: "fixture", UserID: 42, TokenID: 1, ChannelID: 18, Model: "gpt-5.1", Source: "new-api"})
				require.NoError(t, err)
				require.True(t, ok)
			}
			if scenario != "unnegotiated" {
				req.Header.Set(kkaiattribution.WSInterruptHeader, "1")
			}
			ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
			defer cancel()
			conn, _, err := coderws.Dial(ctx, url, &coderws.DialOptions{HTTPHeader: req.Header})
			require.NoError(t, err)
			defer conn.CloseNow()
			writeOpenAIWSUserSlotTestMessage(t, conn, turn)
			data, err := readOpenAIWSUserSlotTestEvent(conn)
			require.NoError(t, err)
			require.Equal(t, "response.created", gjson.GetBytes(data, "type").Str)
			if active || scenario == "terminal_first" || scenario == "ordinary_next" {
				field := kkaiattribution.WSInterruptField(req.Header.Get(kkaiattribution.NonceHeader))
				require.True(t, gjson.GetBytes(data, field).Bool(), "capability absent")
			} else {
				require.NotContains(t, string(data), "_kkai_interrupt_")
			}
			data, err = readOpenAIWSUserSlotTestEvent(conn)
			require.NoError(t, err)
			require.Equal(t, "response.output_text.delta", gjson.GetBytes(data, "type").Str)
			const ctrl = `{"type":"response.interrupt","mode":"discard_partial_items","response_id":"resp_first","input":"discard"}`
			if active {
				writeOpenAIWSUserSlotTestMessage(t, conn, ctrl)
			}
			data, err = readOpenAIWSUserSlotTestEvent(conn)
			require.NoError(t, err)
			want := "response.completed"
			if scenario == "server_error" {
				require.Equal(t, "error", gjson.GetBytes(data, "type").Str)
				require.EqualValues(t, 500, gjson.GetBytes(data, "status").Int())
				require.EqualValues(t, 1, count.Load())
				require.EqualValues(t, 1, slots.Load())
				return
			}
			if scenario == "native" {
				want = "response.incomplete"
			}
			require.Equal(t, want, gjson.GetBytes(data, "type").Str)
			require.EqualValues(t, 2, gjson.GetBytes(data, "response.usage.input_tokens").Int())
			if scenario == "terminal_first" {
				writeOpenAIWSUserSlotTestMessage(t, conn, ctrl)
			}
			writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","previous_response_id":"resp_first","input":[{"role":"user","content":"second"}]}`)
			data, err = readOpenAIWSUserSlotTestEvent(conn)
			require.NoError(t, err)
			require.Equal(t, "resp_next", gjson.GetBytes(data, "response.id").Str)
			require.EqualValues(t, 2, count.Load())
			require.EqualValues(t, 2, slots.Load())
		})
	}
}
