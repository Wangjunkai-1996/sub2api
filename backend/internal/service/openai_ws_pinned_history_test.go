package service

import (
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

const wsPinnedReason = `{"type":"reasoning","id":"rs_a","summary":[{"type":"summary_text","text":"summary"}],"encrypted_content":"opaque","content":null}`
const wsPinnedTool = `{"type":"function_call","call_id":"old","name":"edit","arguments":"{}"}`
const wsPinnedFinal = `{"role":"assistant","phase":"final_answer","content":"done"}`
const wsPinnedHistoryFrame = `{"type":"response.create","model":"gpt-5.1","store":false,"instructions":"do this","client_metadata":{"x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"second\"}"},"input":[{"role":"user","content":"test"},` + wsPinnedReason + `,` + wsPinnedTool + `,{"type":"function_call_output","call_id":"old","output":"saved"},` + wsPinnedFinal + `,{"role":"user","content":"next"}]}`

func TestWSPinnedHistoryAdmission(t *testing.T) {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "/", nil)
	c.Request.Header.Set("thread-id", "th")
	old := OpenAIWSSessionRoute{AccountID: 901, RouteID: 42, Revision: "unconfirmed/901:42/lost/turn/" + openAIWSRouteTurnDigest("first")}
	for _, tc := range []struct {
		name, from, to string
		admit          bool
	}{
		{"closed history", "", "", true},
		{"large history", `"saved"`, `"` + strings.Repeat("a", 4<<20) + `"`, true},
		{"not stopped", wsPinnedFinal + ",", "", false},
		{"unfinished", `"final_answer"`, `"commentary"`, false},
		{"missing output", `{"type":"function_call_output","call_id":"old","output":"saved"},`, "", false},
		{"different call", `"old","output"`, `"other","output"`, false},
		{"dangling reasoning", wsPinnedFinal, wsPinnedFinal + "," + wsPinnedReason, false},
		{"same turn", "second", "first", false},
		{"unknown reasoning", `"opaque"`, `"opaque","extra":1`, false},
		{"reference", wsPinnedReason, `{"type":"item_reference","id":"rs_a"}`, false},
		{"compaction", wsPinnedReason, `{"type":"compaction","encrypted_content":"opaque"}`, false},
		{"file", wsPinnedReason, `{"type":"input_file","file_id":"fid"}`, false},
		{"nested reference", `"summary_text"`, `"summary_text","file_id":"fid"`, false},
		{"duplicate key", `"opaque"`, `"opaque","encrypted_content":"other"`, false},
		{"bad id", `"rs_a"`, `"rs_"`, false},
		{"empty content", `"opaque"`, `" "`, false},
		{"missing binding", "", "", false},
		{"held", "", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			frame := []byte(strings.Replace(wsPinnedHistoryFrame, tc.from, tc.to, 1))
			r := &openAIWSReconnectRoute{observed: old}
			if tc.name == "missing binding" {
				r.observed.AccountID = 0
				r.observed.RouteID = 0
			}
			if tc.name == "held" {
				r.observed.Owner = "native/901:42/old"
			}
			require.Equal(t, tc.admit, r.admitFreshTurn(c, frame, "th"))
			if tc.admit {
				require.True(t, r.matches(r.key, old, "901:42"))
				require.False(t, r.matches(r.key, old, "902:43"))
				require.False(t, r.canMove())
				require.False(t, openAIWSIndependentFrame(frame, "", ""))
			}
		})
	}
}
