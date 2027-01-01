package service

import (
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"maps"
	"net/http"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/requestmodel"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

// A connection can keep its handshake headers across prewarm and turn. The
// normal scope resolver picks the first thread it sees, but a cold start must
// also check the remaining sources before sending this frame to another account.
func openAIWSReconnectThreadMatches(c *gin.Context, raw []byte, threadID string) bool {
	if strings.TrimSpace(threadID) == "" || openAIWSExecutionSubagent(c, raw) != "" {
		return false
	}
	var headers http.Header
	if c != nil && c.Request != nil {
		headers = c.Request.Header
	}
	for _, key := range []string{openAIWSThreadIDHeader, openAIWSTurnMetadataHeader, openAIWSWindowIDHeader, openAISubagentHeader} {
		if len(headers.Values(key)) > 1 {
			return false
		}
	}
	root := parseRawJSONView(raw)
	client := root.Get("client_metadata")
	if !root.IsObject() || (client.Exists() && !client.IsObject()) {
		return false
	}
	// Alternate role fields are not interpreted by the scope resolver.
	if client.Get("request_kind").Exists() || client.Get("subagent_kind").Exists() {
		return false
	}
	headerThread := strings.TrimSpace(headers.Get(openAIWSThreadIDHeader))
	if headerThread != "" && headerThread != threadID {
		return false
	}
	frameThread := client.Get("thread_id")
	for _, id := range []gjson.Result{root.Get("thread_id"), frameThread} {
		if id.Exists() && (id.Type != gjson.String || strings.TrimSpace(id.Str) != threadID) {
			return false
		}
	}
	// Only explicit thread sources used by resolveOpenAIWSClientThreadID count.
	strong := headerThread != "" || frameThread.Exists()
	windows := []string{headers.Get(openAIWSWindowIDHeader), client.Get(openAIWSWindowIDHeader).String()}
	frameMetadata := client.Get(openAIWSTurnMetadataHeader)
	if frameMetadata.Exists() && frameMetadata.Type != gjson.String {
		return false
	}
	kind := ""
	for _, encoded := range []string{headers.Get(openAIWSTurnMetadataHeader), frameMetadata.Str} {
		if encoded == "" {
			continue
		}
		meta, ok := parseCodexTurnMetadata(encoded)
		fields := gjson.Parse(encoded)
		if !ok || !fields.IsObject() || !openAIWSIndependentFields(fields, 1) || fields.Get("subagent_kind").String() != "" {
			return false
		}
		windows = append(windows, fields.Get("window_id").String())
		if fields.Get("thread_id").Exists() || meta.ThreadID != "" {
			if meta.ThreadID != threadID {
				return false
			}
			strong = true
		}
		switch meta.RequestKind {
		case "":
		case openAIWSRequestKindTurn, openAIWSRequestKindPrewarm:
			if kind == openAIWSRequestKindTurn && meta.RequestKind == openAIWSRequestKindPrewarm {
				return false
			}
			kind = meta.RequestKind
		default:
			return false
		}
	}
	for _, window := range windows {
		if prefix, _, ok := strings.Cut(window, ":"); ok && strings.TrimSpace(prefix) != threadID {
			return false
		}
	}
	if root.Get("generate").Type == gjson.False {
		return strong && kind != openAIWSRequestKindTurn
	}
	return strong && kind != openAIWSRequestKindPrewarm
}

var openAIWSReconnectItemID = regexp.MustCompile(`^(msg|fc|fco)_[a-zA-Z0-9_-]+$`)
var openAIWSDeclarationID = regexp.MustCompile(`^at_[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

// This format is never proof of an independent transcript. A POST may
// keep these direct labels only after matching its HTTP receipt and full
// tool batch on the original binding. Nested references still fail.
var responsesBoundItemID = regexp.MustCompile(`^(msg|fc|fco|ctc|ctco|ws)_[a-zA-Z0-9_-]+$`)

func responsesBoundLabel(item gjson.Result) bool {
	kind, id := item.Get("type").Str, item.Get("id")
	if kind == "" && item.Get("role").Type == gjson.String {
		kind = "message"
	}
	var prefix string
	switch kind {
	case "message":
		prefix = "msg_"
	case "web_search_call":
		prefix = "ws_"
	case "function_call":
		prefix = "fc_"
	case "function_call_output":
		prefix = "fco_"
	case "custom_tool_call":
		prefix = "ctc_"
	case "custom_tool_call_output":
		prefix = "ctco_"
	default:
		return false
	}
	return id.Type == gjson.Null || (id.Type == gjson.String && len(id.Str) <= 128 && strings.HasPrefix(id.Str, prefix) && responsesBoundItemID.MatchString(id.Str))
}

// Codex labels inline items. Drop only the direct item ID on an account
// change. The call_id linking each invocation to its output must survive.
func stripOpenAIWSReconnectItemIDs(body []byte) []byte {
	return new(openAIWSHistoryCheck).normalize(body)
}

// An interrupted turn and a closed transcript have different requirements.
// Neither validation copy nor inline reasoning ever authorizes a move.
type openAIWSHistoryCheck struct {
	initial         bool
	boundLabels     bool
	usedBoundLabel  bool
	strictEarlier   bool
	publicThrough   int
	publicDecorated bool
	projectPublic   bool
	stripHistory    bool
	cleanThrough    int
	prefixItems     int
	deliveredPrefix int
	originalTask    bool
	afterStop       bool
	pinned          bool
	inline          bool
	invalid         string
}

var openAIWSReasoningID = regexp.MustCompile("^rs_[a-zA-Z0-9_-]{1,125}$")

func openAIWSInlineReasoning(item gjson.Result) bool {
	id, status, summary := item.Get("id"), item.Get("status"), item.Get("summary")
	if !openAIWSOnlyFields(item, "type", "id", "status", "summary", "encrypted_content", "content") ||
		hasDuplicateJSONObjectKeys(item) || strings.TrimSpace(item.Get("encrypted_content").Str) == "" ||
		(id.Exists() && !openAIWSReasoningID.MatchString(id.Str)) || item.Get("content").Type != gjson.Null ||
		(status.Type != gjson.Null && status.Str != "completed") || !summary.IsArray() {
		return false
	}
	return openAIWSReasoningSummary(summary)
}

func openAIWSReasoningSummary(summary gjson.Result) bool {
	valid := true
	summary.ForEach(func(_, part gjson.Result) bool {
		valid = part.Get("type").Str == "summary_text" && part.Get("text").Type == gjson.String &&
			openAIWSOnlyFields(part, "type", "text") && !hasDuplicateJSONObjectKeys(part)
		return valid
	})
	return valid
}

// Public reasoning is fully inline. The optional ID is opaque and has
// no authority: a reference anywhere in the history still fails validation.
func publicReasoningItem(item gjson.Result) (string, bool) {
	if item.Get("type").Str != "reasoning" ||
		!openAIWSOnlyFields(item, "type", "id", "summary", "content", "encrypted_content", "status") ||
		hasDuplicateJSONObjectKeys(item) || item.Get("content").Type != gjson.Null || item.Get("encrypted_content").Type != gjson.Null {
		return "", false
	}
	if status := item.Get("status"); status.Exists() && status.Str != "completed" {
		return "", false
	}
	if id := item.Get("id"); id.Exists() && !openAIWSReasoningID.MatchString(id.Str) {
		return "", false
	}
	sum := item.Get("summary")
	if !sum.IsArray() || !sum.Get("0").Exists() || !openAIWSReasoningSummary(sum) {
		return "", false
	}
	return `{"type":"reasoning","summary":` + sum.Raw + "}", true
}

func (check *openAIWSHistoryCheck) normalize(body []byte) []byte {
	input := parseRawJSONView(body).Get("input")
	if !input.IsArray() {
		return body
	}
	var items []string
	var reasoningIDs map[string]bool
	changed, valid := false, true
	input.ForEach(func(index, item gjson.Result) bool {
		if check.cleanThrough > 0 && int(index.Int()) >= check.cleanThrough {
			items = append(items, item.Raw)
			return true
		}
		if !item.IsObject() {
			valid = false
			return false
		}
		raw := item.Raw
		kind := item.Get("type").Str
		switch kind {
		case "compaction", "item_reference", "input_file":
			check.invalid = kind
			valid = false
			return false
		}
		if kind == "reasoning" && !check.afterStop {
			if id := item.Get("id").Str; id != "" {
				if reasoningIDs == nil {
					reasoningIDs = make(map[string]bool)
				}
				wasPublic, seen := reasoningIDs[id]
				public := item.Get("encrypted_content").Type == gjson.Null
				if seen && (public || wasPublic || check.strictEarlier) {
					check.invalid, valid = "duplicate_reasoning_id", false
					return false
				}
				reasoningIDs[id] = public
			}
			switch {
			case check.cleanThrough > 0 && openAIWSInlineReasoning(item):
				changed = true
				return true
			case (check.initial || check.pinned) && openAIWSInlineReasoning(item):
				// A pinned continuation keeps its reasoning. A standalone POST
				// must remove it on migration and prove the old turn closed.
				check.inline, check.stripHistory = check.pinned, check.initial
				raw, changed = `{"type":"reasoning"}`, true
			default:
				projected, ok := publicReasoningItem(item)
				if !ok {
					check.invalid, valid = "private_reasoning", false
					return false
				}
				check.publicThrough = int(index.Int()) + 1
				if item.Get("id").Exists() || item.Get("content").Exists() || item.Get("encrypted_content").Exists() {
					check.publicDecorated = true
				}
				if check.projectPublic || check.cleanThrough > 0 {
					raw, changed = projected, true
				}
			}
		} else if check.afterStop && kind == "reasoning" {
			// Only the validation copy may omit inline encrypted reasoning.
			// Never treat a reference to an upstream item as inline history.
			id, status, summary := item.Get("id"), item.Get("status"), item.Get("summary")
			if !openAIWSOnlyFields(item, "type", "id", "status", "summary", "encrypted_content", "content") ||
				hasDuplicateJSONObjectKeys(item) || strings.TrimSpace(item.Get("encrypted_content").Str) == "" ||
				(id.Exists() && !strings.HasPrefix(id.Str, "rs_")) || item.Get("content").Type != gjson.Null ||
				(status.Type != gjson.Null && status.Str != "completed") || !summary.IsArray() || !openAIWSIndependentFields(summary, 3) {
				valid = false
				return false
			}
			raw, changed = `{"type":"reasoning"}`, true
		} else if id := item.Get("id"); id.Exists() {
			prefix, _, _ := strings.Cut(id.Str, "_")
			matches := kind == "message" && prefix == "msg" ||
				kind == "function_call" && prefix == "fc" ||
				kind == "function_call_output" && prefix == "fco"
			local := matches && len(id.Str) <= 64 && openAIWSReconnectItemID.MatchString(id.Str)
			if kind == "additional_tools" {
				local = openAIWSDeclarationID.MatchString(id.Str)
			}
			if !local && check.boundLabels && responsesBoundLabel(item) && (kind != "web_search_call" || check.originalTask || int(index.Int()) < check.deliveredPrefix) {
				local, check.usedBoundLabel = true, true
			}
			if !local || hasDuplicateJSONObjectKeys(item) {
				check.invalid = "invalid_item_id"
				valid = false
				return false
			}
			var err error
			raw, err = sjson.Delete(raw, "id")
			if err != nil || gjson.Get(raw, "id").Exists() {
				valid = false
				return false
			}
			changed = true
		}
		items = append(items, raw)
		return true
	})
	if !valid {
		return nil
	}
	if !changed {
		return body
	}
	return replaceOpenAIRawInput(body, input, items)
}

// Only inspect the original client frame. Compatibility transforms may have
// already removed an encrypted item by the time the upstream payload is built.
// The gateway cannot reconstruct omitted history or verify its semantics.
func openAIWSIndependentFrame(raw []byte, warmupID, expectedBatch string) bool {
	return new(openAIWSHistoryCheck).rejection(raw, warmupID, expectedBatch) == ""
}

// An empty reason means the input passed. A complete tool batch alone
// cannot attest to delivery on the previous connection.
func (check *openAIWSHistoryCheck) rejection(raw []byte, warmupID, expectedBatch string) string {
	check.projectPublic = true
	root := parseRawJSONView(check.normalize(raw))
	if check.invalid != "" {
		return check.invalid
	}
	if !root.IsObject() || !openAIWSIndependentFields(root, 0) {
		return "invalid_fields"
	}
	prev := root.Get("previous_response_id")
	if prev.Exists() && prev.Type != gjson.Null && (warmupID == "" || prev.Type != gjson.String || prev.Str != warmupID) {
		return "incomplete_or_unsupported"
	}
	generate := root.Get("generate")
	if generate.Exists() && generate.Type != gjson.True && generate.Type != gjson.False {
		return "incomplete_or_unsupported"
	}
	input := root.Get("input")
	if generate.Type == gjson.False {
		// A nonempty prewarm could be the missing prefix of a later delta.
		if warmupID == "" && (!input.Exists() || (input.IsArray() && !input.Get("0").Exists())) {
			return ""
		}
		return "warmup"
	}
	if check.initial && expectedBatch == "" && input.Type == gjson.String && strings.TrimSpace(input.Str) != "" {
		return ""
	}
	if !input.IsArray() {
		return "incomplete_or_unsupported"
	}
	// A result may resume an unfinished user turn only if the complete
	// last batch matches the calls delivered on the previous connection.
	var user, reply, current, awaitingReply, toolTail, followup, summaryPending bool
	var lastBatch []gjson.Result
	var batchStart, end int
	calls := map[string]string{}
	pending := 0
	input.ForEach(func(index, item gjson.Result) bool {
		end = int(index.Int()) + 1
		if end <= check.deliveredPrefix {
			// The previous HTTP input is immutable on the original binding.
			// Its historical transitions are not a new set of pending calls.
			// Retain all IDs so the suffix cannot reuse a historical call.
			if id := item.Get("call_id").Str; id != "" {
				calls[id] = "done"
			}
			if kind := item.Get("type").Str; (kind == "" || kind == "message") && item.Get("role").Str == "user" {
				user = true
			}
			return true
		}
		afterResult := toolTail
		current, toolTail, followup = false, false, false
		if !item.IsObject() {
			return false
		}
		if status := item.Get("status"); status.Exists() && status.String() != "completed" {
			return false
		}
		kind := item.Get("type").String()
		switch kind {
		case "reasoning":
			if !check.afterStop && (!check.inline || check.strictEarlier || item.Get("summary").IsArray()) {
				// A public summary may travel only inside a closed earlier
				// turn. It cannot certify the current tool continuation.
				summaryPending = true
				reply, awaitingReply = false, true
				return user && pending == 0
			}
			if check.inline {
				// Unlike an acknowledged stop, an unresolved turn still needs
				// a final assistant reply before a distinct user task.
				reply, awaitingReply = false, true
			}
			return (check.afterStop || check.inline) && user && pending == 0
		case "web_search_call":
			if !check.originalTask || !user || pending != 0 || item.Get("status").Str != "completed" ||
				!item.Get("action").IsObject() || !openAIWSOnlyFields(item, "type", "status", "action") {
				return false
			}
			reply, awaitingReply = false, true
		case "additional_tools":
			// A declaration is neither history nor a tool result. Accept the
			// Codex prefix only. Never splice declarations into a pending turn.
			return index.Int() == 0 && openAIWSInlineDeclaration(item, root.Get("tools"))
		case "", "message":
			if item.Get("call_id").Exists() || !openAIWSIndependentContent(item.Get("content")) {
				return false
			}
			role := item.Get("role").String()
			switch role {
			case "user":
				if pending != 0 || (awaitingReply && !afterResult) {
					return false
				}
				current, followup = (reply || check.afterStop || (check.initial && !user)) && !awaitingReply, afterResult
				if summaryPending {
					if !current {
						return false
					}
					summaryPending = false
				}
				user = true
			case "assistant":
				if !user || pending != 0 {
					return false
				}
				phase := item.Get("phase")
				reply = !phase.Exists() || phase.Str == "final_answer"
				awaitingReply = !reply
			case "developer", "system":
			default:
				return false
			}
		case "function_call", "custom_tool_call", "function_call_output", "custom_tool_call_output":
			id := item.Get("call_id")
			if !user || item.Get("role").Exists() || id.Type != gjson.String || id.Str == "" || strings.TrimSpace(id.Str) != id.Str {
				return false
			}
			if call, output := strings.CutSuffix(kind, "_output"); output {
				if calls[id.Str] != call || !openAIWSIndependentContent(item.Get("output")) {
					return false
				}
				calls[id.Str] = "done"
				pending--
				toolTail = true
			} else {
				arg := "arguments"
				if kind == "custom_tool_call" {
					arg = "input"
				}
				if calls[id.Str] != "" || strings.TrimSpace(item.Get("name").Str) == "" || item.Get(arg).Type != gjson.String {
					return false
				}
				if expectedBatch != "" {
					if pending == 0 {
						lastBatch = lastBatch[:0]
						batchStart = int(index.Int())
					}
					lastBatch = append(lastBatch, item)
				}
				calls[id.Str] = kind
				awaitingReply = true
				pending++
			}
		default:
			return false
		}
		return true
	})
	if end != int(input.Get("#").Int()) {
		return "invalid_history_item"
	}
	if summaryPending {
		return "open_reasoning"
	}
	if pending != 0 {
		return "incomplete_tool_batch"
	}
	if !toolTail && !followup {
		// A newer question cannot erase a pending, attested batch by
		// omitting its calls and presenting an older completed answer.
		if current && expectedBatch == "" {
			return ""
		}
		return "incomplete_or_unsupported"
	}
	turnID := openAIWSReconnectTurnID(raw)
	if expectedBatch == "" && followup {
		return "tool_followup_unverified"
	}
	if expectedBatch == "" || turnID == "" {
		return "unverified_tool_batch"
	}
	batch := make(openAIWSReconnectBatch, len(lastBatch))
	for _, item := range lastBatch {
		if !batch.add(item) {
			return "unverified_tool_batch"
		}
	}
	// Only a contiguous suffix can extend an attested HTTP input.
	if end-batchStart == 2*len(lastBatch) {
		check.prefixItems = batchStart
	}
	digest := batch.digest(turnID)
	if followup {
		// A withheld duplicate leaves no final assistant message. Accept
		// a fresh user task only with that same complete batch of results.
		previous, stopped := strings.CutPrefix(expectedBatch, "stopped/")
		oldTurn, oldCalls, ok := strings.Cut(previous, "/")
		newTurn, newCalls, _ := strings.Cut(digest, "/")
		if !stopped || !ok || oldTurn == "" || oldTurn == newTurn || oldCalls != newCalls {
			return "unverified_tool_batch"
		}
	} else if digest != expectedBatch {
		return "unverified_tool_batch"
	}
	return ""
}

// Check the original location and namespace of every inline definition.
// A local label alone is never proof that its contents can move.
func openAIWSInlineDeclaration(item, top gjson.Result) bool {
	if item.Get("role").Str != "developer" || !openAIWSOnlyFields(item, "type", "role", "tools", "id") {
		return false
	}
	if id := item.Get("id"); id.Exists() && !openAIWSDeclarationID.MatchString(id.Str) {
		return false
	}
	names := make(map[string]bool)
	top.ForEach(func(_, tool gjson.Result) bool {
		if name := tool.Get("name").Str; name != "" {
			names[name] = true
		}
		return true
	})
	return openAIWSInlineTools(item.Get("tools"), names, true)
}

func openAIWSOnlyFields(obj gjson.Result, allowed ...string) bool {
	ok := obj.IsObject()
	obj.ForEach(func(key, _ gjson.Result) bool {
		ok = slices.Contains(allowed, key.Str)
		return ok
	})
	return ok
}

func openAIWSInlineTools(tools gjson.Result, names map[string]bool, namespaceAllowed bool) bool {
	if !tools.IsArray() || !tools.Get("0").Exists() {
		return false
	}
	for _, tool := range tools.Array() {
		name := tool.Get("name").Str
		if name == "" || strings.TrimSpace(name) != name || names[name] {
			return false
		}
		names[name] = true
		if d := tool.Get("description"); d.Exists() && d.Type != gjson.String {
			return false
		}
		switch tool.Get("type").Str {
		case "namespace":
			if !namespaceAllowed || !openAIWSOnlyFields(tool, "type", "name", "description", "tools") ||
				!openAIWSInlineTools(tool.Get("tools"), make(map[string]bool), false) {
				return false
			}
		case "function":
			if !openAIWSOnlyFields(tool, "type", "name", "description", "parameters", "strict") {
				return false
			}
			if strict := tool.Get("strict"); strict.Exists() && strict.Type != gjson.True && strict.Type != gjson.False {
				return false
			}
			if schema := tool.Get("parameters"); !schema.IsObject() || !openAIWSLocalSchema(schema, 0) {
				return false
			}
		case "custom":
			if !openAIWSOnlyFields(tool, "type", "name", "description", "format") {
				return false
			}
			format := tool.Get("format")
			if !format.Exists() || (format.Get("type").Str == "text" && openAIWSOnlyFields(format, "type")) {
				continue
			}
			if !openAIWSOnlyFields(format, "type", "syntax", "definition") || format.Get("type").Str != "grammar" ||
				(format.Get("syntax").Str != "lark" && format.Get("syntax").Str != "regex") || strings.TrimSpace(format.Get("definition").Str) == "" {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// JSON Schema property names are data (including "id"). References must
// remain inside this document, and object keys must be unambiguous.
func openAIWSLocalSchema(value gjson.Result, depth int) bool {
	if depth > 32 {
		return false
	}
	if !value.IsArray() && !value.IsObject() {
		return true
	}
	if value.IsObject() && hasDuplicateJSONObjectKeys(value) {
		return false
	}
	ok := true
	value.ForEach(func(k, v gjson.Result) bool {
		switch k.Str {
		case "$ref", "$dynamicRef", "$recursiveRef":
			ok = strings.HasPrefix(v.Str, "#")
		case "$id":
			ok = false
		default:
			ok = openAIWSLocalSchema(v, depth+1)
		}
		return ok
	})
	return ok
}

func openAIWSIndependentContent(value gjson.Result) bool {
	if value.Type == gjson.String {
		return strings.TrimSpace(value.Str) != ""
	}
	if !value.IsArray() {
		return false
	}
	valid := false
	value.ForEach(func(_, part gjson.Result) bool {
		switch part.Get("type").String() {
		case "input_text", "output_text", "text":
			t := part.Get("text")
			valid = t.Type == gjson.String && strings.TrimSpace(t.Str) != ""
		case "input_image":
			valid = strings.HasPrefix(part.Get("image_url").String(), "data:image/")
		default:
			valid = false
		}
		return valid
	})
	return valid
}

// The handshake may belong to an earlier turn or prewarm. Only the original
// per-frame metadata identifies the user's task across tool continuations.
func openAIWSReconnectTurnID(raw []byte) string {
	meta := gjson.Parse(gjson.GetBytes(raw, "client_metadata."+openAIWSTurnMetadataHeader).Str)
	return openAIResponsesTurnID(meta, gjson.GetBytes(raw, "client_metadata.turn_id"))
}

func openAIResponsesTurnID(meta, top gjson.Result) string {
	id := meta.Get("turn_id").Str
	if meta.Get("request_kind").Str != openAIWSRequestKindTurn || strings.TrimSpace(id) != id {
		return ""
	}
	if top.Exists() && (top.Type != gjson.String || top.Str != id) {
		return ""
	}
	return id
}

// Store only the digest in the existing route revision. JSON sorts map keys,
// so parallel calls can complete in any order.
type openAIWSReconnectBatch map[string][sha256.Size]byte

func (b openAIWSReconnectBatch) digest(turnID string) string {
	if len(b) == 0 || turnID == "" {
		return ""
	}
	raw, _ := json.Marshal(b)
	return fmt.Sprintf("%x/%x", sha256.Sum256([]byte(turnID)), sha256.Sum256(raw))
}

func (b openAIWSReconnectBatch) add(item gjson.Result) bool {
	if status := item.Get("status"); status.Exists() && status.Str != "completed" {
		return false
	}
	if item.Get("type").Str == "message" && item.Get("phase").Str == "commentary" {
		return true
	}
	id := item.Get("call_id").Str
	if _, duplicate := b[id]; duplicate || id == "" || item.Get("name").Str == "" || hasDuplicateJSONObjectKeys(item) {
		return false
	}
	// Require unambiguous arguments for admission. Keep legacy history
	// matching independent of this stricter check.
	if item.Get("type").Str == "function_call" {
		args := item.Get("arguments").Str
		if !gjson.Valid(args) {
			return false
		}
		// Tool argument names are case-sensitive, unlike request fields.
		if _, conflict := requestmodel.ConflictingField("application/json", []byte(`{"arguments":`+args+`}`)); conflict {
			return false
		}
	} else if item.Get("input").Str == "" {
		return false
	}
	key, ok := openAIWSReconnectCallKey(item)
	if !ok {
		return false
	}
	b[id] = key
	return true
}

// The replay collector intentionally deduplicates items. Check the actual
// delivered calls against the terminal list so it can't hide a conflict.
func (b openAIWSReconnectBatch) confirm(turnID string, output gjson.Result) string {
	if turnID == "" || len(b) == 0 || !output.IsArray() {
		return ""
	}
	terminal := make(openAIWSReconnectBatch)
	for _, item := range output.Array() {
		if !terminal.add(item) {
			return ""
		}
	}
	if !maps.Equal(terminal, b) {
		return ""
	}
	return b.digest(turnID)
}

// Keep only call IDs and fingerprints of pre-switch commands in memory.
type openAIWSReconnectTools struct {
	ids    map[string]bool
	calls  map[[sha256.Size]byte]bool
	turnID string
}

func openAIWSReconnectCallKey(item gjson.Result) ([sha256.Size]byte, bool) {
	kind := item.Get("type").Str
	var input string
	switch kind {
	case "function_call":
		// Normalize the comparison only. Preserve strings (including shell
		// whitespace) and exact JSON numbers, and never rewrite the wire.
		input = string(normalizeOpenAIWSJSONForCompareOrRaw([]byte(item.Get("arguments").Str)))
	case "custom_tool_call":
		input = item.Get("input").Str
	default:
		return [sha256.Size]byte{}, false
	}
	raw, _ := json.Marshal([4]string{kind, item.Get("namespace").Str, item.Get("name").Str, input})
	return sha256.Sum256(raw), true
}

func (h *openAIWSReconnectTools) collect(payload []byte, turnID string) {
	var current map[[sha256.Size]byte]bool
	var endsWithUser bool
	parseRawJSONView(payload).Get("input").ForEach(func(_, item gjson.Result) bool {
		endsWithUser = item.Get("role").Str == "user"
		if endsWithUser {
			current = nil
		}
		if key, ok := openAIWSReconnectCallKey(item); ok {
			if h.ids == nil {
				h.ids = make(map[string]bool)
				h.calls = make(map[[sha256.Size]byte]bool)
			}
			h.ids[strings.Clone(item.Get("call_id").Str)] = true
			h.calls[key] = true
			if current == nil {
				current = make(map[[sha256.Size]byte]bool)
			}
			current[key] = true
		}
		return true
	})
	// Independent-frame admission already verified a final answer or a
	// stopped batch before a new question. Retain old IDs for the whole
	// new turn, but only compare arguments from this task.
	if current != nil || (endsWithUser && turnID != "") {
		h.calls = current
		h.turnID = turnID
	}
}

func (h *openAIWSReconnectTools) repeated(eventType string, message []byte) bool {
	if len(h.ids) == 0 {
		return false
	}
	if eventType == "response.output_item.added" {
		return h.ids[gjson.GetBytes(message, "item.call_id").Str]
	}
	repeated := false
	forEachOpenAIWSReplayOutputItem(eventType, message, func(item gjson.Result) bool {
		key, ok := openAIWSReconnectCallKey(item)
		repeated = h.ids[item.Get("call_id").Str] || (ok && h.calls[key])
		return !repeated
	})
	return repeated
}

// The request was already dispatched. Report an incomplete response with
// real usage when available, never a pre-dispatch rejection or a retry signal.
func openAIWSBlockedToolEvent(id, model, stream string, terminal []byte, observed OpenAIUsage) []byte {
	const code = "tool_replay_blocked"
	response := map[string]any{
		"id": id, "object": "response", "model": model, "created_at": time.Now().Unix(),
		"status": "incomplete", "output": []any{},
		"incomplete_details": map[string]string{"reason": code},
		"error":              map[string]string{"type": code, "code": code, "message": "A repeated tool call was blocked. Check the previous result before continuing."},
	}
	if openAIUsageHasTokens(&observed) {
		response["usage"] = observed
	}
	// Prefer the original wire format (including cache and reasoning details).
	for _, path := range []string{"usage", "response.usage", "data.usage", "data.response.usage"} {
		raw := gjson.GetBytes(terminal, path)
		if usage, ok := openAIUsageFromGJSON(raw); ok {
			if openAIUsageHasTokens(&usage) || !openAIUsageHasTokens(&observed) {
				response["usage"] = json.RawMessage(raw.Raw)
			}
			break
		}
	}
	event := map[string]any{"type": "response.incomplete", "sequence_number": openAIResponsesFailedSequenceNumber(terminal), "response": response}
	if stream != "" {
		event["stream_id"] = stream
	}
	body, err := json.Marshal(event)
	if err != nil {
		return []byte(`{"type":"response.incomplete","response":{"status":"incomplete","incomplete_details":{"reason":"tool_replay_blocked"}}}`)
	}
	return body
}

// Do not pass opaque upstream references, including nested file/tool resources.
// Function schemas and literal text are data, not resource references.
func openAIWSIndependentFields(value gjson.Result, depth int) bool {
	if depth > 32 {
		return false
	}
	if !value.IsObject() && !value.IsArray() {
		return true
	}
	safe := true
	var seen map[string]bool
	if value.IsObject() {
		seen = make(map[string]bool)
	}
	value.ForEach(func(key, v gjson.Result) bool {
		k := strings.ToLower(key.Str)
		if seen != nil {
			if seen[k] {
				safe = false
				return false
			}
			seen[k] = true
		}
		if depth == 0 {
			// An unknown top-level extension could name an upstream resource.
			switch key.Str {
			case "type", "model", "input", "instructions", "previous_response_id", "generate", "store", "stream",
				"tools", "tool_choice", "parallel_tool_calls", "reasoning", "text", "include",
				"service_tier", "prompt_cache_key", "prompt_cache_retention", "truncation", "max_output_tokens", "max_tool_calls",
				"temperature", "top_p", "top_logprobs", "client_metadata", "metadata",
				"session_id", "thread_id", "event_id", "stream_id", "safety_identifier", "user", "context_management":
			default:
				safe = false
				return false
			}
		}
		switch k {
		case "encrypted_content", "item_reference", "conversation", "conversation_id", "prompt", "id", "file_id", "file_ids",
			"vector_store_id", "vector_store_ids", "container", "container_id", "response_id", "item_id",
			"authorization", "approval_request_id", "x-codex-turn-state", "turn_state":
			safe = false
			return false
		case "tools":
			if !v.IsArray() {
				safe = false
				return false
			}
			v.ForEach(func(_, tool gjson.Result) bool {
				switch tool.Get("type").String() {
				case "function", "custom", "web_search", "web_search_preview", "image_generation", "local_shell", "namespace", "tool_search":
					return true
				default:
					safe = false
					return false
				}
			})
			if !safe {
				return false
			}
		case "type":
			switch v.Str {
			case "compaction", "item_reference", "file_search", "code_interpreter", "mcp", "computer", "computer_use_preview", "input_file":
				safe = false
				return false
			}
		case "previous_response_id":
			if depth != 0 || key.Str != k {
				safe = false
				return false
			}
		case "parameters":
			if value.Get("type").String() == "function" {
				return true
			}
		}
		safe = openAIWSIndependentFields(v, depth+1)
		return safe
	})
	return safe
}

// Fold canonical items in order. A delivered commentary message extends
// this same prefix. Numbers, array order and literal strings stay exact.
type responsesInputProof struct {
	count  int
	digest [sha256.Size]byte
}

func (p *responsesInputProof) add(item gjson.Result) {
	data := normalizeOpenAIWSJSONForCompareOrRaw([]byte(item.Raw))
	h := sha256.New()
	h.Write(p.digest[:])
	h.Write(data)
	h.Sum(p.digest[:0])
	p.count++
}

func responsesInputDigest(scope string, raw []byte, limit int) responsesInputProof {
	return historyInputDigest(scope, raw, limit, false)
}

// Use this projection only for new receipts after checking the full frame.
// Legacy receipts continue to hash the exact canonical JSON they observed.
func historyInputDigest(scope string, raw []byte, limit int, public bool) responsesInputProof {
	root := parseRawJSONView(raw)
	input := root.Get("input")
	if limit == 0 || !input.IsArray() || root.Get("model").Str == "" {
		return responsesInputProof{}
	}
	p := responsesInputProof{digest: sha256.Sum256([]byte(scope + "\x00" + root.Get("model").Str))}
	input.ForEach(func(_, item gjson.Result) bool {
		if public {
			if projected, ok := publicReasoningItem(item); ok {
				item = gjson.Parse(projected)
			}
		}
		p.add(item)
		return p.count != limit
	})
	return p
}

// A task must end in a new user question after complete history. The
// ordinary validator checks every field, reference, call and output pair.
// Never abandon an outstanding tool receipt by omitting its calls: the
// original batch must be present, closed and from a different turn.
func closedHTTPTask(frame []byte, turn, batch string) bool {
	input := parseRawJSONView(frame).Get("input")
	n := int(input.Get("#").Int())
	if n < 1 || turn == "" || input.Get(fmt.Sprintf("%d.role", n-1)).Str != "user" {
		return false
	}
	check := openAIWSHistoryCheck{initial: true, boundLabels: true, originalTask: true}
	if check.rejection(frame, "", "") != "" {
		return false
	}
	if batch == "" {
		return true
	}
	previous, want, ok := strings.Cut(batch, "/")
	if !ok || len(previous) != 64 || previous == openAIWSRouteTurnDigest(turn) {
		return false
	}
	inline := strings.Contains(want, "/inline/")
	var d openAIWSToolDelivery
	matched := false
	input.ForEach(func(_, item gjson.Result) bool {
		switch item.Get("type").Str {
		case "reasoning":
			d = openAIWSToolDelivery{}
			if inline {
				d.add(item)
			}
		case "function_call", "custom_tool_call":
			if !d.add(item) {
				return false
			}
		case "function_call_output", "custom_tool_call_output":
			// Check the stored call proof at the first output. Full pairing
			// and a later assistant answer were checked above.
			_, got, _ := strings.Cut(d.proof(turn), "/")
			if got != "" && got == want {
				matched = true
				return false
			}
			d = openAIWSToolDelivery{}
		default:
			d = openAIWSToolDelivery{}
		}
		return true
	})
	return matched
}

// Older transcripts can contain history transitions that do not describe a
// new WS turn. Authenticate the old prefix separately, retaining all field
// checks, consumed call IDs, and the entire current tool proof. The caller
// still checks the original input digest and restricts delivery to the origin.
func checkDeliveredHTTPBatch(frame []byte, batch string) (openAIWSHistoryCheck, bool) {
	boundary := responsesToolBoundary(frame)
	inline := strings.Contains(batch, "/inline/")
	if inline {
		boundary--
	}
	if boundary <= 0 {
		return openAIWSHistoryCheck{}, false
	}
	local := openAIWSHistoryCheck{pinned: true, boundLabels: true, deliveredPrefix: boundary}
	if inline {
		ok := local.pinnedTools(frame, batch) && local.prefixItems == boundary+1
		return local, ok
	}
	ok := local.rejection(frame, "", batch) == "" && local.prefixItems == boundary
	return local, ok
}

// Only a contiguous complete tool batch can follow a saved HTTP input.
// This finds a possible boundary, not evidence. Both the original prefix
// digest and delivered calls must still match before admission.
func responsesToolBoundary(frame []byte) int {
	count, outputs := 0, 0
	parseRawJSONView(frame).Get("input").ForEach(func(_, item gjson.Result) bool {
		count++
		switch item.Get("type").Str {
		case "function_call_output", "custom_tool_call_output":
			outputs++
		default:
			outputs = 0
		}
		return true
	})
	if outputs < 1 || outputs > 16 || count <= 2*outputs {
		return 0
	}
	return count - 2*outputs
}

// Codex assigns a local msg_<UUIDv7> to a commentary item delivered
// without an ID. Check only the last prefix item, after validating the
// complete batch. Every other field must still match the stored digest.
// Never drop a provider ID from the receipt or change the forwarded input.
var codexCommentaryID = regexp.MustCompile(`^msg_[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)

func (h *responsesHistory) matchToolPrefix(scope string, frame []byte, version string, count int) bool {
	if count <= 0 {
		return false
	}
	if h.match(scope, frame, version, count) {
		return true
	}
	path := fmt.Sprintf("input.%d", count-1)
	item := gjson.GetBytes(frame, path)
	if item.Get("type").Str != "message" || item.Get("role").Str != "assistant" ||
		item.Get("phase").Str != "commentary" || !codexCommentaryID.MatchString(item.Get("id").Str) ||
		hasDuplicateJSONObjectKeys(item) || !openAIWSIndependentContent(item.Get("content")) {
		return false
	}
	check, err := sjson.DeleteBytes(frame, path+".id")
	if err != nil || !h.match(scope, check, version, count) {
		return false
	}
	// A client-generated label is never evidence for migration.
	h.pinnedOnly = true
	logOpenAIWSModeInfo("ingress_ws_reconnect outcome=commentary_id_verified")
	return true
}

// The client keeps the original transcript. Remove only the proven closed
// prefix's account-local data, including on subsequent tool continuations.
type responsesHistory struct {
	publicDigest  bool
	publicThrough int
	publicClean   int
	pinnedOnly    bool
	cleanThrough  int
	onMove        int
}

func (h responsesHistory) boundary(moving bool) int {
	if moving {
		return max(h.cleanThrough, h.onMove)
	}
	return h.cleanThrough
}

func (h responsesHistory) receipt(p responsesInputProof, moving bool) string {
	legacy := fmt.Sprintf("%d:%d:%x", p.count, h.boundary(moving), p.digest)
	if !h.publicDigest && !h.pinnedOnly && h.publicClean == 0 {
		return legacy
	}
	public := h.publicClean
	if moving {
		public = max(public, h.publicThrough)
	}
	return fmt.Sprintf("v2:%t:%d:%s", h.pinnedOnly, public, legacy)
}

func (h *responsesHistory) match(scope string, raw []byte, version string, want int) bool {
	var count, clean int
	var digest string
	payload := version[strings.LastIndexByte(version, '/')+1:]
	var pin bool
	var public int
	modern := strings.HasPrefix(payload, "v2:")
	if modern {
		var suffix string
		if _, err := fmt.Sscanf(payload, "v2:%t:%d:%s", &pin, &public, &suffix); err != nil || public < 0 || payload != fmt.Sprintf("v2:%t:%d:%s", pin, public, suffix) {
			return false
		}
		payload = suffix
	}
	if _, err := fmt.Sscanf(payload, "%d:%d:%s", &count, &clean, &digest); err != nil || public > count ||
		payload != fmt.Sprintf("%d:%d:%s", count, clean, digest) ||
		count <= 0 || clean < 0 || clean > count || (want >= 0 && count != want) {
		return false
	}
	p := historyInputDigest(scope, raw, count, modern)
	if p.count != count || fmt.Sprintf("%x", p.digest) != digest {
		return false
	}
	h.cleanThrough, h.publicClean, h.pinnedOnly = clean, public, pin
	return true
}

func (h responsesHistory) body(raw []byte, moving bool) []byte {
	cutPublic := h.publicClean
	if moving {
		cutPublic = max(cutPublic, h.publicThrough)
	}
	if cutPublic > 0 {
		// Transform only the verified positions, even when there was no
		// encrypted-history cut. Preserve the client's raw frame for retries.
		input := parseRawJSONView(raw).Get("input")
		var items []string
		if !input.IsArray() {
			return nil
		}
		input.ForEach(func(i, item gjson.Result) bool {
			v := item.Raw
			if int(i.Int()) < cutPublic {
				if projected, ok := publicReasoningItem(item); ok {
					v = projected
				}
			}
			items = append(items, v)
			return true
		})
		if len(items) < cutPublic {
			return nil
		}
		raw = replaceOpenAIRawInput(raw, input, items)
		if raw == nil {
			return nil
		}
	}
	if cut := h.boundary(moving); cut > 0 {
		return (&openAIWSHistoryCheck{cleanThrough: cut}).normalize(raw)
	}
	return raw
}
