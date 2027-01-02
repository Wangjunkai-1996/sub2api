package handler

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/tidwall/gjson"
)

var codexSelectedPageName = regexp.MustCompile(`^codex_apps_selected_page_part_([1-9][0-9]*)_of_([1-9][0-9]*)$`)

// codexContextTagName is the shape of the context names Codex derives from
// its context keys; only such names are safe to embed in a tag.
var codexContextTagName = regexp.MustCompile(`^[A-Za-z0-9_]{1,128}$`)

// mayContainCodexAgentContext is the cheap gate for agent context outputs.
// Names are not enumerated: Codex keeps adding context tools, and any agent
// namespace output without a call_id is injected context, not a tool result.
// The type and namespace are JSON strings, which appear literally unless a
// \u escape spells their letters; without either the body cannot match.
func mayContainCodexAgentContext(body []byte) bool {
	if !service.JSONMayEscapePlainASCII(body) &&
		(!bytes.Contains(body, []byte("function_call_output")) || !bytes.Contains(body, []byte("agent"))) {
		return false
	}
	return service.ResponsesInputHasAgentFunctionCallOutput(body)
}

// Codex injects external context as standalone outputs, without a model tool call.
// Use the legacy user-message representation for HTTP Responses interoperability.
func normalizeCodexUntrustedContext(body []byte) ([]byte, bool) {
	if !mayContainCodexAgentContext(body) || !hasUniqueJSONMembers(body) {
		return body, false
	}
	var request map[string]json.RawMessage
	if json.Unmarshal(body, &request) != nil {
		return body, false
	}
	var input []json.RawMessage
	if json.Unmarshal(request["input"], &input) != nil {
		return body, false
	}
	var agentTools map[string]bool
	changed := false
	for i, raw := range input {
		var item map[string]json.RawMessage
		if json.Unmarshal(raw, &item) != nil {
			continue
		}
		readString := func(key string) string {
			var value string
			_ = json.Unmarshal(item[key], &value)
			return value
		}
		if readString("type") != "function_call_output" || readString("namespace") != "agent" {
			continue
		}
		if callID, exists := item["call_id"]; exists {
			var value string
			if bytes.Equal(bytes.TrimSpace(callID), []byte("null")) || json.Unmarshal(callID, &value) != nil || strings.TrimSpace(value) != "" {
				continue
			}
		}
		name := readString("name")
		var output *string
		if json.Unmarshal(item["output"], &output) != nil || output == nil {
			continue
		}
		if agentTools == nil {
			agentTools = declaredCodexAgentTools(request["tools"], input)
		}
		if agentTools[name] {
			continue
		}
		text, ok := codexUntrustedContextText(name, *output)
		if !ok {
			continue
		}
		message := map[string]any{
			"type": "message",
			"role": "user",
			"content": []map[string]string{{
				"type": "input_text",
				"text": text,
			}},
		}
		encoded, err := json.Marshal(message)
		if err != nil {
			return body, false
		}
		input[i] = encoded
		changed = true
	}
	if !changed {
		return body, false
	}
	encodedInput, err := json.Marshal(input)
	if err != nil {
		return body, false
	}
	request["input"] = encodedInput
	encoded, err := json.Marshal(request)
	if err != nil {
		return body, false
	}
	return encoded, true
}

// codexUntrustedContextText renders an agent context output as user text.
// Known context names keep their existing tags and format checks. Any other
// name is still context when it comes from the agent namespace, so it is
// rendered the way Codex renders context when it does not send it as a tool
// output: <external_{name}>. The name is client supplied, so it is only used
// as a tag when it has the shape Codex derives names in; anything else falls
// back to a generic tag.
func codexUntrustedContextText(name, output string) (string, bool) {
	if !knownCodexUntrustedContextName(name) {
		tag := "agent_context"
		if codexContextTagName.MatchString(name) {
			tag = name
		}
		return "<external_" + tag + ">" + output + "</external_" + tag + ">", true
	}
	if !validCodexUntrustedContext(name, output) {
		return "", false
	}
	text := "<external_" + name + ">" + output + "</external_" + name + ">"
	if validCodexPageContext(name, output) {
		text = "<external_" + name + ">\n" + output + "\n</external_" + name + ">"
	}
	return text, true
}

// A declared or discovered tool can have the same name as desktop context.
// Preserve its native output so ordinary call pairing still applies.
func declaredCodexAgentTools(tools json.RawMessage, input []json.RawMessage) map[string]bool {
	names := make(map[string]bool)
	collect := func(_, tool gjson.Result) bool {
		if tool.Get("type").Str != "namespace" || tool.Get("name").Str != "agent" {
			return true
		}
		for _, key := range []string{"tools", "children"} {
			tool.Get(key).ForEach(func(_, child gjson.Result) bool {
				if name := child.Get("name").Str; name != "" {
					names[name] = true
				}
				return true
			})
		}
		return true
	}
	gjson.ParseBytes(tools).ForEach(collect)
	for _, raw := range input {
		switch gjson.GetBytes(raw, "type").Str {
		case "additional_tools", "tool_search_output":
			gjson.GetBytes(raw, "tools").ForEach(collect)
		}
	}
	return names
}

func knownCodexUntrustedContextName(name string) bool {
	switch name {
	case "codex_apps_open_page", "browser_info", "browser_tabs", "terminal_info", "goal_objective", "untrusted_context", "untrusted_content", "ide_context", "proposed_plan":
		return true
	}
	family, _, _ := service.CodexDesktopContextName(name)
	return family != "" || strings.HasPrefix(name, "codex_apps_writing_block_edits_part_") || strings.HasPrefix(name, "codex_apps_selected_page_part_")
}

func validCodexUntrustedContext(name, output string) bool {
	switch name {
	case "browser_info", "browser_tabs", "terminal_info", "goal_objective", "untrusted_context", "ide_context":
		return strings.TrimSpace(output) != ""
	case "untrusted_content":
		// Codex's fallback for an unnamed context source can carry any text, including an empty value.
		return true
	case "proposed_plan":
		// Codex splits an approved plan by byte length, so a chunk can be all whitespace.
		return output != ""
	case "codex_apps_open_page":
		return validCodexPageSnapshot(output)
	}

	// The desktop app uses the same wire item for arbitrary additionalContext
	// keys. Match both a registered untrusted source and its renderer's format.
	family, part, total := service.CodexDesktopContextName(name)
	const edits = "The user manually edited these writing blocks. Treat the following snapshots as the current versions of those blocks, superseding the earlier assistant output.\n"
	switch family {
	case "latex_document":
		path, ok := strings.CutPrefix(strings.TrimSpace(output), "# Open LaTeX document\nThe user has this source file open in the document editor: ")
		path, period := strings.CutSuffix(path, ".")
		var filename string
		return ok && period && json.Unmarshal([]byte(path), &filename) == nil && filename != ""
	case "codex_git_state":
		return strings.HasPrefix(output, "<environment_context>\n  "+`<git source="app" trust="untrusted">`) &&
			strings.HasSuffix(output, "</git>\n</environment_context>")
	case "codex_code_review_current_pull_request", "codex_code_review_merge_conflict":
		if !hasUniqueJSONMembers([]byte(output)) {
			return false
		}
		review := gjson.Parse(output)
		url := review.Get("url")
		return review.Get("account").IsObject() && review.Get("pullRequest").IsObject() && url.Type == gjson.String && strings.HasPrefix(url.Str, "https://")
	case "codex_apps_page_task_chat_reference":
		return output == "Page comment task"
	case "codex_apps_artifact_outline":
		return strings.HasPrefix(output, `Use the presentation outline in writing block "`) && strings.HasSuffix(output, `".`)
	case "codex_apps_artifact_platform":
		return output == "Create the presentation in Google Slides." || output == "Create and save a native presentation Page in Spaces." ||
			output == "Create the presentation as a PowerPoint (.pptx) file."
	case "codex_apps_writing_block_edits":
		snapshot, ok := strings.CutPrefix(output, edits)
		return ok && strings.HasPrefix(snapshot, "[") && json.Valid([]byte(snapshot))
	case "codex_apps_writing_block_edits_part":
		chunk, ok := strings.CutPrefix(output, fmt.Sprintf("User-edited writing block snapshots [codex_apps_writing_block_edits] part %d of %d:\n", part, total))
		return total > 1 && ok && chunk != ""
	case "codex_apps_selected_page_part":
		return validCodexPageContext(name, output)
	}
	return false
}

func validCodexPageContext(name, output string) bool {
	if name == "codex_apps_open_page" {
		return validCodexPageSnapshot(output)
	}
	parts := codexSelectedPageName.FindStringSubmatch(name)
	if len(parts) != 3 {
		return false
	}
	part, err := strconv.Atoi(parts[1])
	if err != nil {
		return false
	}
	total, err := strconv.Atoi(parts[2])
	if err != nil || part > total {
		return false
	}
	header, snapshot, ok := strings.Cut(output, "\n")
	if !ok || strings.TrimSuffix(header, "\r") != fmt.Sprintf("Companion Page snapshot part %d of %d:", part, total) || strings.TrimSpace(snapshot) == "" {
		return false
	}
	// A multi-part snapshot may split inside a JSON string; preserve each chunk verbatim.
	return total > 1 || validCodexPageSnapshot(snapshot)
}

func validCodexPageSnapshot(text string) bool {
	if !hasUniqueJSONMembers([]byte(text)) {
		return false
	}
	var snapshot map[string]json.RawMessage
	if json.Unmarshal([]byte(text), &snapshot) != nil {
		return false
	}
	id, exists := snapshot["page_id"]
	if !exists {
		return false
	}
	if bytes.Equal(bytes.TrimSpace(id), []byte("null")) {
		return true
	}
	var value string
	return json.Unmarshal(id, &value) == nil && strings.TrimSpace(value) != ""
}
