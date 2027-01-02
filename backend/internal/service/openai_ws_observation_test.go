//go:build unit

package service

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestResponsesTerminalObservation(t *testing.T) {
	const tool = `{"type":"function_call","arguments":"sensitive","name":"secret","call_id":"private","caller":null}`
	for _, tc := range []struct{ output, want string }{
		{"", "missing"}, {`null`, "non_array"}, {"[]", "empty"},
		{`[{"type":"reasoning","encrypted_content":"private"},{"type":"message","phase":"commentary"},` + tool + "]", "3_function_call_rtrue_ctrue_null"},
		{`[{"type":"secret","private_key":"sensitive"}]`, "1_other_rfalse_cfalse_none"},
		{`[{"type":"message","secret":true}]`, "1_message_rfalse_cfalse_value"},
		{"[" + strings.Repeat(tool+",", 16) + tool + "]", "over_limit"},
	} {
		body := `{"response":{}}`
		if tc.output != "" {
			body = `{"response":{"output":` + tc.output + "}}"
		}
		require.Equal(t, tc.want, observedTerminalShape([]byte(body)))
	}
	require.Equal(t, "oversize", observedTerminalShape(make([]byte, (1<<20)+1)))
}

func TestWSObservedRouteRelation(t *testing.T) {
	const frame = `{"client_metadata":{"x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"private\"}"}}`
	route := OpenAIWSSessionRoute{Owner: "sensitive", Revision: "unconfirmed/1:2/unique/turn/" + openAIWSRouteTurnDigest("private")}
	require.Equal(t, "prior_turn=same owner_held=true", wsObservedRoute(route, []byte(frame)))
	route.Owner = ""
	require.Equal(t, "prior_turn=different owner_held=false", wsObservedRoute(route, []byte(strings.Replace(frame, "private", "second", 1))))
	require.Equal(t, "prior_turn=unknown owner_held=false", wsObservedRoute(route, nil))
	route.Revision = "native/1:2/unique"
	require.Equal(t, "prior_turn=unknown owner_held=false", wsObservedRoute(route, []byte(frame)))
}

func TestWSFallbackHistoryDiagnostics(t *testing.T) {
	for _, tc := range []struct {
		name, item, issue string
	}{
		{"partial", `{"type":"message","role":"assistant","status":"incomplete","content":"private_body"}`, "status_not_completed"},
		{"origin_label", `{"type":"message","role":"assistant","id":"msg_` + strings.Repeat("x", 68) + `","status":"incomplete","content":"private_body"}`, "status_not_completed"},
		{"unknown", `{"type":"private_kind","content":"private_body"}`, "unsupported_type"},
		{"unmatched", `{"type":"function_call_output","call_id":"private_id","output":"private_result"}`, "unmatched_result"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			logs, restore := captureStructuredLog(t)
			defer restore()
			f := newHandoffFixture(t)
			f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = true
			f.cache.route.Revision = "unconfirmed/901:42/00000000-0000-4000-a000-000000000001/turn/" + openAIWSRouteTurnDigest("earlier")
			post := handoffPrefix + handoffQuestion + "," + tc.item + "," + handoffQuestion + "]}"
			ws := strings.Replace(post, "{", `{"type":"response.create",`, 1)
			_, err := f.svc.WithOpenAIWSReconnectRoute(f.ctx, f.request("GET"), []byte(ws))
			require.ErrorIs(t, err, ErrOpenAIWSFreshTurnNotSent)
			require.True(t, logs.ContainsMessage("input_reason=invalid_history_item item_index=1 item_issue="+tc.issue))
			_, finish, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(post))
			if finish != nil {
				defer finish()
			}
			if tc.name == "origin_label" {
				require.ErrorIs(t, err, ErrResponsesInvalidHistory)
				require.True(t, logs.ContainsMessage("input_reason=invalid_item_id item_index=1"))
			} else {
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				require.True(t, logs.ContainsMessage("responses_route outcome=unconfirmed_history"))
			}
			require.False(t, logs.ContainsMessage("private_"))
		})
	}
}
