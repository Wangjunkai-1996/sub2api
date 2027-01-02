//go:build unit

package handler

import (
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestOpenAIResponsesMissingCallIDDiagnostic(t *testing.T) {
	testLog := func(body string) (bool, map[string]any) {
		t.Helper()
		log, entries := newObservedLogger(t)
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		valid := (&OpenAIGatewayHandler{}).validateFunctionCallOutputRequest(c, []byte(body), log)
		if valid {
			require.Zero(t, entries.Len())
			return true, nil
		}
		require.Equal(t, 400, recorder.Code)
		require.Equal(t, "openai.request_validation_failed", entries.All()[0].Message)
		return false, entries.All()[0].ContextMap()
	}

	t.Run("mixed rejected items and private fields", func(t *testing.T) {
		valid, fields := testLog(`{"input":[
			{"type":"function_call_output","call_id":"PRIVATE_ID","output":"PRIVATE_HISTORY"},
			{"type":"tool_search_output","name":"PRIVATE_NAME","namespace":"PRIVATE_NS","output":{"PRIVATE_PROPERTY":"PRIVATE_OUTPUT"}},
			{"type":"function_call_output","name":"terminal_info","namespace":"agent","call_id":null,"output":"PRIVATE_TERMINAL"},
			{"type":"mcp_tool_call_output","call_id":" \t","output":["PRIVATE_ARRAY"]},
			{"type":"custom_tool_call_output","call_id":"","output":null}]}`)
		require.False(t, valid)
		raw, err := json.Marshal(fields)
		require.NoError(t, err)
		require.JSONEq(t, `{"reason":"function_call_output_missing_call_id","missing_call_id_items_truncated":false,"missing_call_id_items":[
			{"index":1,"type":"tool_search_output","name":"other","namespace":"other","call_id_shape":"missing","output_shape":"object"},
			{"index":2,"type":"function_call_output","name":"terminal_info","namespace":"agent","call_id_shape":"null","output_shape":"string"},
			{"index":3,"type":"mcp_tool_call_output","name":"missing","namespace":"missing","call_id_shape":"blank_string","output_shape":"array"},
			{"index":4,"type":"custom_tool_call_output","name":"missing","namespace":"missing","call_id_shape":"empty_string","output_shape":"null"}]}`, string(raw))
	})

	t.Run("bounded samples", func(t *testing.T) {
		item := `{"type":"function_call_output"}`
		_, fields := testLog(`{"input":[` + strings.Repeat(item+",", 8) + item + `]}`)
		require.True(t, fields["missing_call_id_items_truncated"].(bool))
		require.Len(t, fields["missing_call_id_items"], 8)
	})

	t.Run("automation blocker beyond the sample limit", func(t *testing.T) {
		const heartbeat = `{"type":"function_call_output","namespace":"codex_app","name":"automation_update","output":"<heartbeat><automation_id>task</automation_id></heartbeat>"}`
		for _, tc := range []struct {
			name, extra, sibling, reason string
			index                        int
		}{
			{name: "unknown output", sibling: `,{"type":"function_call_output","namespace":"PRIVATE_NAMESPACE","name":"PRIVATE_TOOL","output":"PRIVATE_PROMPT"}`, reason: "unexpected_tool_item", index: 8},
			{name: "bad envelope", sibling: `,{"type":"function_call_output","namespace":"codex_app","name":"automation_update","output":"PRIVATE_PROMPT"}`, reason: "invalid_envelope", index: 8},
			{name: "unidentified historical reference", sibling: `,{"type":"item_reference","id":""}`, reason: "item_reference", index: 8},
			{name: "declared tool", extra: `,"tools":[{"type":"namespace","name":"codex_app","tools":[{"type":"function","name":"automation_update","description":"PRIVATE_DESCRIPTION"}]}]`, reason: "declared_tool", index: -1},
		} {
			t.Run(tc.name, func(t *testing.T) {
				body := []byte(`{"input":[` + strings.Repeat(heartbeat+",", 7) + heartbeat + tc.sibling + `]` + tc.extra + `}`)
				out, changed, rejection := normalizeCodexAutomationBootstrapWithOutcome(body)
				require.False(t, changed)
				require.Equal(t, body, out)
				log, entries := newObservedLogger(t)
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				require.False(t, (&OpenAIGatewayHandler{}).validateFunctionCallOutputRequest(c, out, log, rejection))
				require.Equal(t, 1, entries.Len())
				fields := entries.All()[0].ContextMap()
				require.Equal(t, tc.reason, fields["automation_normalization_reason"])
				if tc.index < 0 {
					require.NotContains(t, fields, "automation_normalization_index")
				} else {
					require.EqualValues(t, tc.index, fields["automation_normalization_index"])
				}
				encoded, err := json.Marshal(fields)
				require.NoError(t, err)
				require.NotContains(t, string(encoded), "PRIVATE_")
			})
		}
	})

	t.Run("desktop source and private names", func(t *testing.T) {
		const desktopID = "fco_019a0123-4567-7abc-8def-0123456789ab"
		_, fields := testLog(`{"input":[
			{"type":"function_call_output","namespace":"agent","name":"browser_tabs"},
			{"type":"function_call_output","namespace":"agent","name":"codex_apps_writing_block_edits_part_2_of_12"},
			{"type":"function_call_output","namespace":"agent","name":"codex_apps_selected_page_part_1_of_2"},
			{"type":"function_call_output","namespace":"agent","name":"PRIVATE_TOOL","id":"` + desktopID + `"},
			{"type":"function_call_output","namespace":"agent","name":{"PRIVATE_FIELD":1},"id":"fco_019a0123-4567-4abc-8def-0123456789ab"},
			{"type":"function_call_output","namespace":"agent","name":null}]}`)
		items := fields["missing_call_id_items"].([]service.MissingCallIDItemShape)
		require.Len(t, items, 6)
		for i, name := range []string{"browser_tabs", "codex_apps_writing_block_edits_part", "codex_apps_selected_page_part"} {
			require.Equal(t, name, items[i].Name)
			require.Empty(t, items[i].NameShape)
			require.Empty(t, items[i].ItemIDShape)
		}
		for i, shape := range []struct{ name, id string }{{"string", "fco_uuidv7"}, {"object", "other"}, {"null", "missing"}} {
			require.Equal(t, "other", items[i+3].Name)
			require.Equal(t, shape.name, items[i+3].NameShape)
			require.Equal(t, shape.id, items[i+3].ItemIDShape)
		}
		raw, err := json.Marshal(fields)
		require.NoError(t, err)
		for _, private := range []string{"PRIVATE", desktopID, "019a0123", "_2_of_12", "_1_of_2"} {
			require.NotContains(t, string(raw), private)
		}
	})

	t.Run("other validation reasons", func(t *testing.T) {
		_, fields := testLog(`{"input":[{"type":"function_call_output","call_id":"valid"}]}`)
		require.NotContains(t, fields, "missing_call_id_items")
		valid, _ := testLog(`{"previous_response_id":"resp_test","input":[{"type":"function_call_output"}]}`)
		require.True(t, valid)
	})
}

func TestCodexDesktopContextName(t *testing.T) {
	for _, name := range []string{
		"browser_tabs", "latex_document", "codex_git_state", "codex_code_review_current_pull_request",
		"codex_code_review_merge_conflict", "codex_apps_page_task_chat_reference", "codex_apps_artifact_outline",
		"codex_apps_artifact_platform", "codex_apps_writing_block_edits",
	} {
		got, part, total := service.CodexDesktopContextName(name)
		require.Equal(t, name, got)
		require.Zero(t, part)
		require.Zero(t, total)
	}
	for _, family := range []string{"codex_apps_selected_page_part", "codex_apps_writing_block_edits_part"} {
		got, part, total := service.CodexDesktopContextName(family + "_2_of_12")
		require.Equal(t, family, got)
		require.Equal(t, 2, part)
		require.Equal(t, 12, total)
		for _, suffix := range []string{"", "_0_of_1", "_2_of_1", "_1_of_0", "_1_of_01", "_01_of_2", "_+1_of_2",
			"_1_of_2\n", "_1_of_2x", "_1_of_9999999999999999999999999"} {
			got, part, total := service.CodexDesktopContextName(family + suffix)
			require.Empty(t, got, suffix)
			require.Zero(t, part)
			require.Zero(t, total)
		}
	}
}
