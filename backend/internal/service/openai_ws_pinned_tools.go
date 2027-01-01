package service

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/tidwall/gjson"
)

// A reasoning prefix is private to this binding. Prove a single inline
// prefix followed by a complete batch on both the delivered and terminal
// streams. The additional suffix cannot match an old portable batch.
type openAIWSToolDelivery struct {
	calls     openAIWSReconnectBatch
	reasoning string
	order     []string
}

func (d *openAIWSToolDelivery) add(item gjson.Result) bool {
	first := d.calls == nil
	if first {
		d.calls = make(openAIWSReconnectBatch)
	}
	kind := item.Get("type").Str
	if kind == "reasoning" {
		if !first || len(item.Raw) > 1<<20 || !openAIWSInlineReasoning(item) {
			return false
		}
		var summary []string
		item.Get("summary").ForEach(func(_, v gjson.Result) bool {
			summary = append(summary, v.Get("text").Str)
			return true
		})
		raw, _ := json.Marshal([]any{item.Get("encrypted_content").Str, summary})
		d.reasoning = fmt.Sprintf("%x", sha256.Sum256(raw))
		return true
	}
	if d.reasoning != "" {
		arg := "arguments"
		if kind == "custom_tool_call" {
			arg = "input"
		} else if kind != "function_call" {
			return false
		}
		if len(d.order) >= 16 || !openAIWSOnlyFields(item, "type", "id", "status", "call_id", "namespace", "name", arg) ||
			(item.Get("namespace").Exists() && item.Get("namespace").Type != gjson.String && item.Get("namespace").Type != gjson.Null) {
			return false
		}
		d.order = append(d.order, item.Get("call_id").Str)
	}
	return d.calls.add(item)
}

func (d *openAIWSToolDelivery) proof(turn string) string {
	base := d.calls.digest(turn)
	if base == "" || d.reasoning == "" {
		return base
	}
	raw, _ := json.Marshal([]any{d.reasoning, d.order})
	return fmt.Sprintf("%s/inline/%x", base, sha256.Sum256(raw))
}

func (d *openAIWSToolDelivery) confirm(turn string, output gjson.Result) string {
	if d.reasoning == "" {
		return d.calls.confirm(turn, output)
	}
	if !output.IsArray() {
		return ""
	}
	var final openAIWSToolDelivery
	valid := true
	output.ForEach(func(_, item gjson.Result) bool {
		valid = final.add(item)
		return valid
	})
	if !valid {
		return ""
	}
	proof := d.proof(turn)
	if proof != final.proof(turn) {
		return ""
	}
	return proof
}

// Never use this as evidence of portability. Rebuild the final batch from
// the original frame, not the validation copy with opaque fields removed.
func openAIWSPinnedToolFrame(raw []byte, batch string) bool {
	return new(openAIWSHistoryCheck).pinnedTools(raw, batch)
}

func (check *openAIWSHistoryCheck) pinnedTools(raw []byte, batch string) bool {
	base, _, inline := strings.Cut(batch, "/inline/")
	if !inline {
		return batch != "" && openAIWSIndependentFrame(raw, "", batch)
	}
	*check = openAIWSHistoryCheck{pinned: true, boundLabels: check.boundLabels, deliveredPrefix: check.deliveredPrefix}
	if base == "" || check.rejection(raw, "", base) != "" || !check.inline {
		return false
	}
	var d openAIWSToolDelivery
	ended := false
	parseRawJSONView(raw).Get("input").ForEach(func(i, item gjson.Result) bool {
		if int(i.Int()) < check.deliveredPrefix {
			return true
		}
		switch item.Get("type").Str {
		case "reasoning":
			d = openAIWSToolDelivery{}
			ended = false
			if !d.add(item) {
				return false
			}
		case "function_call", "custom_tool_call":
			if ended || d.reasoning == "" || !d.add(item) {
				d = openAIWSToolDelivery{}
			}
			ended = false
		case "function_call_output", "custom_tool_call_output":
			ended = true
		default:
			d = openAIWSToolDelivery{}
			ended = false
		}
		return true
	})
	return ended && d.reasoning != "" && d.proof(openAIWSReconnectTurnID(raw)) == batch
}
