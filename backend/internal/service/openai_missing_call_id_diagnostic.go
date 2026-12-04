package service

import (
	"regexp"
	"strconv"
	"strings"

	"github.com/tidwall/gjson"
)

var (
	codexDesktopPartName = regexp.MustCompile(`^(codex_apps_selected_page_part|codex_apps_writing_block_edits_part)_([1-9][0-9]*)_of_([1-9][0-9]*)$`)
	codexDesktopOutputID = regexp.MustCompile(`^fco_[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
)

// CodexDesktopContextName identifies a desktop context source and its optional 1-based part.
func CodexDesktopContextName(name string) (family string, part, total int) {
	switch name {
	case "browser_tabs", "latex_document", "codex_git_state", "codex_code_review_current_pull_request",
		"codex_code_review_merge_conflict", "codex_apps_page_task_chat_reference", "codex_apps_artifact_outline",
		"codex_apps_artifact_platform", "codex_apps_writing_block_edits":
		return name, 0, 0
	}
	match := codexDesktopPartName.FindStringSubmatch(name)
	if match == nil {
		return "", 0, 0
	}
	part, partErr := strconv.Atoi(match[2])
	total, totalErr := strconv.Atoi(match[3])
	if partErr != nil || totalErr != nil || part > total {
		return "", 0, 0
	}
	return match[1], part, total
}

// MissingCallIDItemShape contains only an input position and closed protocol categories.
type MissingCallIDItemShape struct {
	Index       int    `json:"index"`
	Type        string `json:"type"`
	Namespace   string `json:"namespace"`
	Name        string `json:"name"`
	CallID      string `json:"call_id_shape"`
	Output      string `json:"output_shape"`
	NameShape   string `json:"name_shape,omitempty"`
	ItemIDShape string `json:"item_id_shape,omitempty"`
}

// MissingCallIDItemShapes runs only for a rejected request. Bound the extra scan
// to the default text request limit and keep at most eight offending items.
func MissingCallIDItemShapes(body []byte) (items []MissingCallIDItemShape, truncated bool) {
	if len(body) > 32<<20 {
		return nil, true
	}
	parseRawJSONView(body).Get("input").ForEach(func(index, item gjson.Result) bool {
		typ := strings.TrimSpace(item.Get("type").String())
		if !isCodexToolCallOutputItemType(typ) {
			return true
		}
		id := item.Get("call_id")
		if strings.TrimSpace(id.String()) != "" {
			return true
		}
		if len(items) == 8 {
			truncated = true
			return false
		}
		name := item.Get("name")
		shape := MissingCallIDItemShape{
			Index: int(index.Int()), Type: strings.Clone(typ),
			Namespace: diagnosticProtocolValue(item.Get("namespace"), "agent", "codex_app", "codex_tui", "functions"),
			Name: diagnosticProtocolValue(name, "browser_info", "terminal_info", "goal_objective",
				"untrusted_context", "untrusted_content", "ide_context", "proposed_plan", "codex_apps_open_page",
				"create_thread", "send_message_to_thread", "automation_update"),
			CallID: diagnosticJSONShape(id), Output: diagnosticJSONShape(item.Get("output")),
		}
		if shape.Namespace == "agent" && shape.Name == "other" {
			if family, _, _ := CodexDesktopContextName(name.Str); family != "" {
				shape.Name = strings.Clone(family)
			} else {
				shape.NameShape = diagnosticJSONShape(name)
				itemID := item.Get("id")
				switch {
				case !itemID.Exists():
					shape.ItemIDShape = "missing"
				case codexDesktopOutputID.MatchString(itemID.Str):
					shape.ItemIDShape = "fco_uuidv7"
				default:
					shape.ItemIDShape = "other"
				}
			}
		}
		items = append(items, shape)
		return true
	})
	return items, truncated
}

func diagnosticProtocolValue(value gjson.Result, known ...string) string {
	if !value.Exists() {
		return "missing"
	}
	for _, token := range known {
		if value.Type == gjson.String && value.Str == token {
			return token
		}
	}
	return "other"
}

func diagnosticJSONShape(value gjson.Result) string {
	switch value.Type {
	case gjson.Null:
		if !value.Exists() {
			return "missing"
		}
		return "null"
	case gjson.String:
		if value.Str == "" {
			return "empty_string"
		}
		if strings.TrimSpace(value.Str) == "" {
			return "blank_string"
		}
		return "string"
	case gjson.Number:
		return "number"
	case gjson.JSON:
		if value.IsArray() {
			return "array"
		}
		return "object"
	default:
		return "boolean"
	}
}
