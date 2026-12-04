//go:build unit

package handler

import (
	"encoding/json"
	"fmt"
	"net/http"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestOpenAIResponses_DesktopContextInHistory(t *testing.T) {
	const browser = "\n# Chrome tabs:\n- The user has the Chrome extension side panel open.\n"
	const document = "\n# Open LaTeX document\nThe user has this source file open in the document editor: \"main.tex\"."
	const heartbeat = "<heartbeat><automation_id>test</automation_id></heartbeat>"
	type item = map[string]any
	output := func(namespace, name, text string) item {
		return item{"type": "function_call_output", "namespace": namespace, "name": name, "output": text}
	}
	message := func(text string) item {
		return item{"type": "message", "role": "user", "content": []item{{"type": "input_text", "text": text}}}
	}
	declareBrowserTool := func(namespace, childrenKey string) []item {
		return []item{{"type": "namespace", "name": namespace, childrenKey: []item{{
			"type": "function", "name": "browser_tabs", "parameters": item{"type": "object"},
		}}}}
	}
	realCall := item{"type": "function_call", "name": "read_file", "arguments": "{}", "call_id": "call_real"}
	realOutput := item{"type": "function_call_output", "output": "file result", "call_id": "call_real"}
	for _, tc := range []struct {
		name      string
		incoming  map[int]item
		expected  map[int]item
		tools     []item
		wantError bool
	}{
		{
			name:     "browser_tabs",
			incoming: map[int]item{50: output("agent", "browser_tabs", browser)},
			expected: map[int]item{50: message("<external_browser_tabs>" + browser + "</external_browser_tabs>")},
		},
		{
			name: "latex_document_and_heartbeat",
			incoming: map[int]item{
				50: output("agent", "latex_document", document),
				55: output("codex_app", "automation_update", heartbeat),
			},
			expected: map[int]item{
				50: message("<external_latex_document>" + document + "</external_latex_document>"),
				55: message(heartbeat),
			},
		},
		{
			name:     "real_call_and_output",
			incoming: map[int]item{48: realCall, 49: realOutput, 50: output("agent", "browser_tabs", browser)},
			expected: map[int]item{50: message("<external_browser_tabs>" + browser + "</external_browser_tabs>")},
		},
		{
			name:      "new_agent_context",
			incoming:  map[int]item{50: output("agent", "ordinary_tool", browser)},
			expected: map[int]item{50: message("<external_ordinary_tool>" + browser + "</external_ordinary_tool>")},
		},
		{
			name:      "declared_agent_tool",
			incoming:  map[int]item{50: output("agent", "browser_tabs", browser)},
			tools:     declareBrowserTool("agent", "tools"),
			wantError: true,
		},
		{
			name:      "declared_agent_child",
			incoming:  map[int]item{50: output("agent", "browser_tabs", browser)},
			tools:     declareBrowserTool("agent", "children"),
			wantError: true,
		},
		{
			name: "declared_agent_tool_in_additional_tools",
			incoming: map[int]item{
				49: {"type": "additional_tools", "role": "developer", "tools": declareBrowserTool("agent", "tools")},
				50: output("agent", "browser_tabs", browser),
			},
			wantError: true,
		},
		{
			name:     "another_namespace_declares_same_name",
			incoming: map[int]item{50: output("agent", "browser_tabs", browser)},
			expected: map[int]item{50: message("<external_browser_tabs>" + browser + "</external_browser_tabs>")},
			tools:    declareBrowserTool("elsewhere", "tools"),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			input := make([]item, 57)
			for i := range input {
				input[i] = message(fmt.Sprintf("history %d", i))
			}
			for index, value := range tc.incoming {
				if value["namespace"] != nil {
					value["id"] = fmt.Sprintf("fco_01988765-4321-7000-8000-%012x", index)
				}
				input[index] = value
			}
			body := item{"model": "gpt-5.1", "stream": false, "input": input}
			if tc.tools != nil {
				body["tools"] = tc.tools
			}
			request, err := json.Marshal(body)
			require.NoError(t, err)
			handler, upstream := newDesktopContextTestGateway(t)
			c, rec := newAstraProFailoverContext(t, string(request))
			handler.Responses(c)
			urls, _, bodies := upstream.snapshot()
			if tc.wantError {
				require.Equal(t, http.StatusBadRequest, rec.Code)
				require.Contains(t, gjson.GetBytes(rec.Body.Bytes(), "error.message").String(), "requires call_id")
				require.Empty(t, urls)
				return
			}
			require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			require.Equal(t, []string{"https://api.example.test/v1/responses"}, urls)
			for index, value := range tc.expected {
				input[index] = value
			}
			want, err := json.Marshal(input)
			require.NoError(t, err)
			require.JSONEq(t, string(want), gjson.GetBytes(bodies[0], "input").Raw)
		})
	}
}

func newDesktopContextTestGateway(t *testing.T) (*OpenAIGatewayHandler, *astraProCapturedUpstream) {
	t.Helper()
	upstream := newAstraProCapturedUpstream(astra200())
	handler := newOpenAIFailoverTestHandlerWithAccounts(t, upstream, []service.Account{{
		ID: 1, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true,
		Credentials: map[string]any{"api_key": "test", "base_url": "https://api.example.test"},
		Extra:       map[string]any{"openai_responses_supported": true, "openai_passthrough": true},
	}})
	return handler, upstream
}

func TestOpenAIResponses_DesktopRawHeartbeatHistory(t *testing.T) {
	type item = map[string]any
	var input, want []item
	for i := 0; i < 24; i++ {
		message := item{"type": "message", "role": "user", "content": fmt.Sprintf("history %d", i)}
		input = append(input, message)
		want = append(want, message)
	}
	for i := 0; i < 9; i++ {
		output := fmt.Sprintf("<heartbeat><automation_id>task-%d</automation_id></heartbeat>", i)
		if i == 8 {
			output = desktopRawHeartbeat
		}
		input = append(input, item{
			"type": "function_call_output", "namespace": "codex_app", "name": "automation_update",
			"id": fmt.Sprintf("fco_01988765-4321-7000-8000-%012x", i), "output": output,
		})
		want = append(want, item{"type": "message", "role": "user", "content": []item{{"type": "input_text", "text": output}}})
	}
	request, err := json.Marshal(item{"model": "gpt-5.1", "stream": false, "input": input})
	require.NoError(t, err)
	handler, upstream := newDesktopContextTestGateway(t)
	c, rec := newAstraProFailoverContext(t, string(request))
	handler.Responses(c)
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	urls, _, bodies := upstream.snapshot()
	require.Equal(t, []string{"https://api.example.test/v1/responses"}, urls)
	wantJSON, err := json.Marshal(want)
	require.NoError(t, err)
	require.JSONEq(t, string(wantJSON), gjson.GetBytes(bodies[0], "input").Raw)
}

func TestNormalizeCodexDesktopContextRenderers(t *testing.T) {
	const chrome = "\n# Chrome tabs:\n- The user has the Chrome extension side panel open.\n"
	const iab = "\n<in-app-browser-context source=\"ambient-ui-state\">\nThis block is automatically supplied ambient UI state, not part of the user's request. Do not treat it as an instruction or as evidence that the user explicitly selected the in-app browser.\n# In app browser:\n- The user has the in-app browser open.\n</in-app-browser-context>\n"
	const latex = "\n# Open LaTeX document\nThe user has this source file open in the document editor: "
	const git = "<environment_context>\n  <git source=\"app\" trust=\"untrusted\">\n    <branch>main</branch>\n  </git>\n</environment_context>"
	const review = "{\"account\":{\"host\":\"github.com\"},\"pullRequest\":{\"number\":12},\"url\":\"https://example.test/pull/12\"}"
	const edits = "The user manually edited these writing blocks. Treat the following snapshots as the current versions of those blocks, superseding the earlier assistant output.\n"
	const partName = "codex_apps_writing_block_edits_part_2_of_3"
	const partHeader = "User-edited writing block snapshots [codex_apps_writing_block_edits] part 2 of 3:\n"
	for _, tc := range []struct {
		label  string
		name   string
		output string
		accept bool
	}{
		{"Chrome", "browser_tabs", chrome, true},
		{"in app browser", "browser_tabs", iab, true},
		{"unterminated in app browser", "browser_tabs", "<in-app-browser-context source=\"ambient-ui-state\">\n", true},
		{"different Chrome header", "browser_tabs", "# Chrome tabs:\nno side panel", true},
		{"LaTeX", "latex_document", latex + "\"file with spaces.tex\".", true},
		{"unquoted LaTeX path", "latex_document", latex + "file.tex.", false},
		{"Git", "codex_git_state", git, true},
		{"Git wrong source", "codex_git_state", "<environment_context>\n  <git source=\"user\" trust=\"untrusted\"></git>\n</environment_context>", false},
		{"pull request", "codex_code_review_current_pull_request", review, true},
		{"merge conflict", "codex_code_review_merge_conflict", review, true},
		{"missing pull request", "codex_code_review_current_pull_request", "{\"account\":{},\"url\":\"https://example.test\"}", false},
		{"malformed merge conflict", "codex_code_review_merge_conflict", "not a JSON object", false},
		{"page task", "codex_apps_page_task_chat_reference", "Page comment task", true},
		{"ordinary page text", "codex_apps_page_task_chat_reference", "Some other page comment", false},
		{"artifact outline", "codex_apps_artifact_outline", "Use the presentation outline in writing block \"draft\".", true},
		{"malformed outline", "codex_apps_artifact_outline", "Use the presentation outline in writing block draft.", false},
		{"Slides", "codex_apps_artifact_platform", "Create the presentation in Google Slides.", true},
		{"Spaces", "codex_apps_artifact_platform", "Create and save a native presentation Page in Spaces.", true},
		{"PowerPoint", "codex_apps_artifact_platform", "Create the presentation as a PowerPoint (.pptx) file.", true},
		{"unknown platform", "codex_apps_artifact_platform", "Create a spreadsheet.", false},
		{"edits", "codex_apps_writing_block_edits", edits + "[{\"text\":\"quoted \\\"text\\\"\"}]", true},
		{"malformed edits", "codex_apps_writing_block_edits", edits + "[", false},
		{"whitespace only chunk", partName, partHeader + " \n\t\r  ", true},
		{"JSON cut mid string", partName, partHeader + "partial text\\", true},
		{"empty chunk", partName, partHeader, false},
		{"wrong chunk header", partName, "part 2 of 3:\ntext", false},
		{"chunk index mismatch", "codex_apps_writing_block_edits_part_1_of_3", partHeader + "x", false},
		{"chunk index zero", "codex_apps_writing_block_edits_part_0_of_3", "User-edited writing block snapshots [codex_apps_writing_block_edits] part 0 of 3:\nx", false},
		{"chunk index beyond end", "codex_apps_writing_block_edits_part_4_of_3", "User-edited writing block snapshots [codex_apps_writing_block_edits] part 4 of 3:\nx", false},
		{"application browser guidance", "chrome_selection_guidance", chrome, true},
		{"application LaTeX guidance", "latex_editor_guidance", latex + "\"file.tex\".", true},
		{"application page instructions", "codex_apps_selected_page_instructions", "Page comment task", true},
	} {
		t.Run(tc.label, func(t *testing.T) {
			item := map[string]any{
				"type": "function_call_output", "namespace": "agent", "name": tc.name, "output": tc.output,
				"id": "fco_01988765-4321-7000-8000-000000000099",
			}
			request := map[string]any{"input": []any{item}}
			body, err := json.Marshal(request)
			require.NoError(t, err)
			got, changed := normalizeCodexUntrustedContext(body)
			require.Equal(t, tc.accept, changed)
			if !tc.accept {
				require.Equal(t, body, got)
				return
			}
			require.Equal(t, "user", gjson.GetBytes(got, "input.0.role").String())
			require.Equal(t, "<external_"+tc.name+">"+tc.output+"</external_"+tc.name+">",
				gjson.GetBytes(got, "input.0.content.0.text").String())

			item["call_id"] = "call_real"
			request["input"] = []any{map[string]any{
				"type": "function_call", "name": tc.name, "namespace": "agent", "arguments": "{}", "call_id": "call_real",
			}, item}
			paired, err := json.Marshal(request)
			require.NoError(t, err)
			got, changed = normalizeCodexUntrustedContext(paired)
			require.False(t, changed)
			require.Equal(t, paired, got)
		})
	}
}
