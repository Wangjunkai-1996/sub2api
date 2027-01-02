//go:build unit

package service

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const guardedPost = handoffPrefix + `{"role":"user","content":"read"},{"type":"reasoning","summary":[{"type":"summary_text","text":"prior read"}],"id":"rs_previous","content":null,"encrypted_content":null},` + wsPinnedFinal + "," + handoffQuestion + "," + wsPinnedTool + "," + handoffResult + "]}"

func TestResponsesToolGuard(t *testing.T) {
	added := `{"type":"response.output_item.added","item":{"type":"function_call","call_id":"next","name":"read","arguments":""}}`
	delta := `{"type":"response.function_call_arguments.delta","delta":"{}"}`
	argDone := `{"type":"response.function_call_arguments.done","arguments":"{}"}`
	fresh := `{"type":"function_call","call_id":"next","name":"read","arguments":"{}"}`
	custom := `{"type":"custom_tool_call","call_id":"custom","name":"write","input":"ok"}`
	oldID := strings.Replace(fresh, "next", "old", 1)
	sameCommand := strings.Replace(wsPinnedTool, "old", "next", 1)
	text := `{"type":"response.output_text.delta","delta":"ok"}`
	done := func(item string) string { return `{"type":"response.output_item.done","item":` + item + "}" }
	complete := func(items ...string) string {
		return strings.Replace(handoffFinal, `"output":[]`, `"output":[`+strings.Join(items, ",")+"]", 1)
	}
	for _, tc := range []struct {
		name    string
		events  []string
		success bool
	}{
		{"ordinary_text", []string{text, complete()}, true},
		{"full", []string{added, delta, argDone, done(fresh), complete(fresh)}, true},
		{"parallel", []string{done(fresh), done(custom), complete(fresh, custom)}, true},
		{"interleaved", []string{
			added,
			`{"type":"response.output_item.added","output_index":1,"item":{"type":"custom_tool_call","call_id":"custom","name":"write","input":""}}`,
			delta,
			`{"type":"response.custom_tool_call_input.delta","output_index":1,"delta":"ok"}`,
			argDone,
			`{"type":"response.custom_tool_call_input.done","output_index":1,"input":"ok"}`,
			done(fresh),
			strings.Replace(done(custom), "{", `{"output_index":1,`, 1), complete(fresh, custom),
		}, true},
		{"old_id", []string{done(oldID), complete(oldID)}, false},
		{"synthetic_terminal", []string{done(fresh), complete()}, false},
		{"duplicate_json", []string{strings.Replace(done(fresh), `"name":"read"`, `"name":"read","name":"edit"`, 1), complete(fresh)}, false},
		{"normalized_id", []string{done(strings.Replace(oldID, "old", "fc_old", 1)), complete(fresh)}, false},
		{"same_command", []string{done(sameCommand), complete(sameCommand)}, false},
		{"late_duplicate", []string{text, done(fresh), done(wsPinnedTool), complete(fresh, wsPinnedTool)}, false},
		{"terminal_duplicate", []string{complete(wsPinnedTool)}, false},
		{"terminal_only", []string{complete(fresh)}, false},
		{"conflicting_terminal", []string{done(fresh), complete(custom)}, false},
		{"conflicting_fragments", []string{added, strings.Replace(delta, "{}", "[]", 1), done(fresh), complete(fresh)}, false},
		{"partial", []string{text, added, delta}, false},
		{"no_terminal", []string{done(fresh)}, false},
		{"added_only", []string{added}, false},
	} {
		for _, pass := range []bool{false, true} {
			t.Run(map[bool]string{false: "ordinary", true: "passthrough"}[pass]+"/"+tc.name, func(t *testing.T) {
				f := newHandoffFixture(t)
				f.exhaust()
				f.accounts[1].Extra["openai_passthrough"] = pass
				batch := make(openAIWSReconnectBatch)
				require.True(t, batch.add(gjson.Parse(wsPinnedTool)))
				f.cache.route.Revision += "/tools/" + batch.digest("step")
				ctx, c, account, finish := f.selectHTTP(t, guardedPost)
				require.EqualValues(t, 902, account.ID)
				route := openAIHTTPRoute(ctx)
				require.Positive(t, route.history.publicThrough)
				require.Equal(t, guardedPost, string(route.post.replayInput))
				output := httptest.NewRecorder()
				client, _ := gin.CreateTestContext(output)
				c.Writer = client.Writer
				var wire strings.Builder
				for _, event := range tc.events {
					fmt.Fprintf(&wire, "event: %s\ndata: %s\n\n", gjson.Get(event, "type").Str, event)
				}
				peer := &httpUpstreamSequenceRecorder{responses: []*http.Response{{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(wire.String()))}}}
				f.svc.httpUpstream = peer
				result, err := f.svc.Forward(ctx, c, account, []byte(guardedPost))
				finish()
				require.Equal(t, 1, peer.callCount)
				input := gjson.GetBytes(peer.bodies[0], "input")
				require.NotContains(t, input.Raw, "rs_previous")
				require.NotContains(t, input.Raw, "encrypted_content")
				require.Contains(t, input.Raw, "prior read")
				require.Contains(t, input.Raw, "saved")
				body := output.Body.String()
				if strings.Contains(tc.events[len(tc.events)-1], "response.completed") {
					require.NotNil(t, result)
					require.Equal(t, 2, result.Usage.OutputTokens)
					require.Contains(t, body, `"output_tokens":2`)
				}
				executions := 0
				forEachOpenAISSEFrame(body, func(kind string, payload []byte) {
					// The fake client acts as early as a real item.done consumer.
					if kind == "response.output_item.done" && isResponsesLocalCall(gjson.GetBytes(payload, "item")) {
						executions++
					}
				})
				if tc.success {
					require.Equal(t, strings.Count(wire.String(), "event: response.output_item.done"), executions)
					require.NoError(t, err)
					require.True(t, f.cache.route.confirmed())
					require.Contains(t, body, `"type":"response.completed"`)
					if tc.name != "ordinary_text" {
						require.Contains(t, f.cache.route.Revision, "/tools/")
						for _, event := range tc.events[:len(tc.events)-1] {
							require.Contains(t, body, event)
						}
					}
					return
				}
				require.Zero(t, executions)
				require.ErrorIs(t, err, errResponsesToolBlocked)
				require.True(t, IsResponseCommitted(c))
				require.Equal(t, 1, strings.Count(body, `"type":"response.incomplete"`))
				require.Contains(t, body, "tool_replay_blocked")
				for _, fragment := range []string{"output_item", "response.completed", "function_call", "custom_tool_call"} {
					require.NotContains(t, body, fragment)
				}
				require.True(t, strings.HasPrefix(f.cache.route.Revision, "unconfirmed/"))
				_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(guardedPost))
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			})
		}
	}
}

func TestResponsesToolGuardBounds(t *testing.T) {
	route := &openAIWSReconnectRoute{post: &openAIHTTPExecution{turnID: "step", replayInput: []byte(guardedPost)}}
	ctx := context.WithValue(t.Context(), openAIWSReconnectRouteKey{}, route)
	var output bytes.Buffer
	body := io.NopCloser(strings.NewReader(""))
	route.post.migrating = true
	_, g := responsesOutput(ctx, &output, body, &responsesStreamDelivery{})
	require.Nil(t, g)
	route.history.publicClean = 3
	_, g = responsesOutput(ctx, &output, body, &responsesStreamDelivery{})
	require.NotNil(t, g, "a later migration also needs the tool guard")
	route.history.publicClean = 0
	route.history.publicThrough = 3
	route.post.migrating = false
	_, g = responsesOutput(ctx, &output, body, &responsesStreamDelivery{})
	require.Nil(t, g)
	route.post.migrating = true
	w, g := responsesOutput(ctx, &output, body, &responsesStreamDelivery{})
	require.NotNil(t, g)
	defer func() {
		if g.drain != nil {
			g.drain.Stop()
		}
	}()
	_, err := io.WriteString(w, `data: {"type":"response.function_call_arguments.delta","delta":"`+strings.Repeat("x", openAIFirstOutputStageMaxBytes))
	require.NoError(t, err)
	require.True(t, g.blocked)
	require.Empty(t, g.pending)
	require.Empty(t, output.String())
}
