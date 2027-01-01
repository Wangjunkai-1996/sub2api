package service

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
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
		if !first || len(item.Raw) > 1<<20 || !validReasoningItem(item, false) {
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

// Reconcile the actual stream with the terminal list. Ordinary parallel
// calls may reorder. Encrypted batches also bind the reasoning and order.
func (d *openAIWSToolDelivery) confirm(turn string, output gjson.Result) string {
	if turn == "" || len(d.calls) == 0 || !output.IsArray() {
		return ""
	}
	var terminal openAIWSToolDelivery
	for _, item := range output.Array() {
		if !terminal.add(item) {
			return ""
		}
	}
	if d.reasoning != terminal.reasoning || !slices.Equal(d.order, terminal.order) || !maps.Equal(d.calls, terminal.calls) {
		return ""
	}
	return d.proof(turn)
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
	*check = openAIWSHistoryCheck{pinned: true, boundLabels: check.boundLabels, originalTask: check.originalTask, deliveredPrefix: check.deliveredPrefix}
	if base == "" || check.rejection(raw, "", base) != "" || !check.inline {
		return false
	}
	turn := openAIWSReconnectTurnID(raw)
	_, want, _ := strings.Cut(batch, "/")
	input := parseRawJSONView(raw).Get("input").Array()
	end := len(input)
	for end > 0 && isResponsesToolResult(input[end-1]) {
		end--
	}
	return end > check.deliveredPrefix && end < len(input) && matchDeliveredTools(input[check.deliveredPrefix:end], turn, want)
}

// Use the unmodified client items for both closed tasks and inline
// continuations. Compare the complete contiguous batch before its results.
func matchDeliveredTools(prefix []gjson.Result, turn, want string) bool {
	i := len(prefix)
	for i > 0 && isResponsesLocalCall(prefix[i-1]) {
		i--
	}
	if i == len(prefix) {
		return false
	}
	if strings.Contains(want, "/inline/") {
		if i == 0 || prefix[i-1].Get("type").Str != "reasoning" {
			return false
		}
		i--
	}
	var delivery openAIWSToolDelivery
	for _, item := range prefix[i:] {
		if !delivery.add(item) {
			return false
		}
	}
	_, got, ok := strings.Cut(delivery.proof(turn), "/")
	return ok && got == want
}
