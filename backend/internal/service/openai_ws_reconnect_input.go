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

// Codex labels inline items. Drop only the direct item ID on an account
// change. The call_id linking each invocation to its output must survive.
func stripOpenAIWSReconnectItemIDs(body []byte) []byte {
	return new(openAIWSHistoryCheck).normalize(body)
}

// An interrupted turn and a closed transcript have different requirements.
// Neither validation copy nor inline reasoning ever authorizes a move.
type openAIWSHistoryCheck struct {
	afterStop bool
	pinned    bool
	inline    bool
	invalid   string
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
	valid := true
	summary.ForEach(func(_, part gjson.Result) bool {
		valid = part.Get("type").Str == "summary_text" && part.Get("text").Type == gjson.String &&
			openAIWSOnlyFields(part, "type", "text") && !hasDuplicateJSONObjectKeys(part)
		return valid
	})
	return valid
}

func (check *openAIWSHistoryCheck) normalize(body []byte) []byte {
	input := parseRawJSONView(body).Get("input")
	if !input.IsArray() {
		return body
	}
	var items []string
	changed, valid := false, true
	input.ForEach(func(_, item gjson.Result) bool {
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
		if check.pinned && kind == "reasoning" {
			if !openAIWSInlineReasoning(item) {
				check.invalid, valid = "invalid_inline_reasoning", false
				return false
			}
			check.inline = true
			raw, changed = `{"type":"reasoning"}`, true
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
	if !input.IsArray() {
		return "incomplete_or_unsupported"
	}
	// A result may resume an unfinished user turn only if the complete
	// last batch matches the calls delivered on the previous connection.
	var user, reply, current, awaitingReply, toolTail, followup bool
	var lastBatch []gjson.Result
	calls := map[string]string{}
	pending := 0
	input.ForEach(func(index, item gjson.Result) bool {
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
			if check.inline {
				// Unlike an acknowledged stop, an unresolved turn still needs
				// a final assistant reply before a distinct user task.
				reply, awaitingReply = false, true
			}
			return (check.afterStop || check.inline) && user && pending == 0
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
				current, followup = (reply || check.afterStop) && !awaitingReply, afterResult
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
	id := meta.Get("turn_id").Str
	if meta.Get("request_kind").Str != openAIWSRequestKindTurn || strings.TrimSpace(id) != id {
		return ""
	}
	if top := gjson.GetBytes(raw, "client_metadata.turn_id"); top.Exists() && (top.Type != gjson.String || top.Str != id) {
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
