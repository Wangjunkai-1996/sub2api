//go:build unit

package service

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestWSRotateBeforeToolResult(t *testing.T) {
	for _, tc := range []struct {
		name   string
		age    time.Duration
		opaque bool
		parent string
	}{
		{"reuse", 58*time.Minute + 55*time.Second, true, "resp_edit"},
		{"rotate", 59*time.Minute + 55*time.Second, false, "resp_edit"},
		{"original_http", 59*time.Minute + 55*time.Second, true, "resp_edit"},
		{"unknown_parent", 59*time.Minute + 55*time.Second, false, "resp_unknown"},
		{"different_parent", 59*time.Minute + 55*time.Second, false, "resp_other"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHandoffFixture(t)
			f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = true
			first := strings.Replace(handoffPrefix+handoffQuestion+"]}", "{", `{"type":"response.create",`, 1)
			c := f.request("GET")
			ctx, sel, err := f.selectWS(t, c, first)
			require.NoError(t, err)
			defer sel.ReleaseFunc()
			old := &openAIWSCaptureConn{}
			for _, event := range handoffToolEvents(tc.opaque) {
				old.events = append(old.events, []byte(event))
			}
			last := handoffFinal
			if tc.name != "reuse" {
				last = `{"type":"error","error":{"code":"websocket_connection_limit_reached","message":"connection lifetime exceeded"}}`
			}
			old.events = append(old.events, []byte(last))
			fresh := &openAIWSCaptureConn{events: [][]byte{[]byte(handoffFinal)}}
			dial := &openAIWSQueueDialer{conns: []openAIWSClientConn{old, fresh}}
			f.svc.openaiWSPool.setClientDialerForTest(dial)
			var completed int
			hooks := &OpenAIWSIngressHooks{AfterTurn: func(_ int, result *OpenAIForwardResult, _ error) {
				if result != nil && result.Usage.OutputTokens > 0 {
					completed++
				}
			}}
			client, done := f.connect(t, ctx, c, sel.Account, first, hooks)
			for _, event := range handoffToolEvents(tc.opaque) {
				require.Equal(t, gjson.Get(event, "type").Str, gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, client), "type").Str)
			}

			// Age the leased socket between turns, independently of its idle time.
			pool, ok := f.svc.openaiWSPool.getAccountPoolForBinding(sel.Account.ID, sel.Account.SelectedEgress.BindingID)
			require.True(t, ok)
			pool.mu.Lock()
			for _, conn := range pool.conns {
				conn.createdAtNano.Store(time.Now().Add(-tc.age).UnixNano())
			}
			pool.mu.Unlock()
			if tc.name == "different_parent" {
				require.NoError(t, bindOpenAIWSResponseRoutingPair(f.svc.getOpenAIWSStateStore(), ctx, f.group,
					tc.parent, sel.Account.ID, sel.Account.SelectedEgress.BindingID, time.Minute))
			}
			writeOpenAIWSExecutionScopeRequest(t, client, `{"type":"response.create","model":"gpt-5.1","store":false,"previous_response_id":"`+tc.parent+`","input":[`+handoffResult+`]}`)
			_, event, readErr := client.Read(ctx)
			_ = client.CloseNow()
			select {
			case err = <-done:
			case <-ctx.Done():
				t.Fatal("ingress stalled")
			}
			switch tc.name {
			case "reuse", "rotate":
				require.NoError(t, readErr)
				require.NoError(t, err)
				require.Equal(t, "response.completed", gjson.GetBytes(event, "type").Str)
				require.Equal(t, 2, completed)
				require.True(t, f.cache.route.confirmed())
				require.EqualValues(t, 901, f.cache.route.AccountID)
				require.EqualValues(t, 42, f.cache.route.RouteID)
				if tc.name == "reuse" {
					require.Equal(t, 1, dial.DialCount())
					require.Len(t, old.writes, 2)
					return
				}
				require.Len(t, old.writes, 1)
				require.Len(t, fresh.writes, 1)
				body := captureOpenAIWSWrite(t, fresh, 0)
				require.False(t, gjson.GetBytes(body, "previous_response_id").Exists())
				require.JSONEq(t, "["+handoffQuestion+","+wsPinnedTool+","+handoffResult+"]", gjson.GetBytes(body, "input").Raw)
			default:
				var refusal *OpenAIWSClientCloseError
				require.ErrorAs(t, err, &refusal)
				require.Equal(t, 1, completed)
				require.Len(t, old.writes, 1)
				require.Equal(t, 1, dial.DialCount())
				require.Contains(t, f.cache.route.Revision, "/tools/")
				if tc.name == "unknown_parent" {
					require.Equal(t, coderws.StatusPolicyViolation, refusal.StatusCode())
					require.ErrorIs(t, err, ErrAccountEgressNoRoute)
					require.Zero(t, refusal.NotSentTurn)
					return
				}
				require.Equal(t, coderws.StatusTryAgainLater, refusal.StatusCode())
				if tc.name == "different_parent" {
					require.Zero(t, refusal.NotSentTurn)
					return
				}
				require.Equal(t, 2, refusal.NotSentTurn)
				peer := &httpUpstreamSequenceRecorder{responses: []*http.Response{{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": {"text/event-stream"}},
					Body:       io.NopCloser(strings.NewReader("data: " + handoffFinal + "\n\n")),
				}}}
				f.svc.httpUpstream = peer
				post, request, account, finish := f.selectHTTP(t, handoffResume)
				defer finish()
				require.Equal(t, sel.Account.ID, account.ID)
				result, err := f.svc.Forward(post, request, account, []byte(handoffResume))
				require.NoError(t, err)
				require.Positive(t, result.Usage.OutputTokens)
				require.Equal(t, 1, peer.callCount)
				require.Equal(t, "opaque", gjson.GetBytes(peer.bodies[0], `input.#(type=="reasoning").encrypted_content`).Str)
				require.Equal(t, "saved", gjson.GetBytes(peer.bodies[0], `input.#(type=="function_call_output").output`).Str)
			}
		})
	}
}
