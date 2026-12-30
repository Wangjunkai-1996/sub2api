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
