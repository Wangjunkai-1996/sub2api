package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"sort"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const codexOAuthTransportReason = "codex_oauth_upstream"
const codexOAuthPrewarmConfirmedField = "sub2_codex_prewarm_confirmed"

var errCodexOAuthPrewarmRequiresWebsocket = errors.New("Codex prewarm requires an available WebSocket")

type codexOAuthBeforeDispatchError struct{ error }

func (e *codexOAuthBeforeDispatchError) Unwrap() error { return e.error }

var errCodexOAuthMessageTooLarge = &CodexSessionError{http.StatusRequestEntityTooLarge, "websocket_message_too_large", OpenAIRequestBodyTooLargeClientMessage}

func codexOAuthSizeRejection(code string) bool {
	return code == "websocket_message_too_large" || code == "websocket_request_too_large"
}

func codexOAuthRequiresHTTP(err error) bool {
	var dial *openAIWSDialError
	return errors.Is(err, errCodexOAuthMessageTooLarge) || (errors.As(err, &dial) && dial.StatusCode == http.StatusUpgradeRequired)
}

func codexOAuthEventForClient(frame []byte, confirmed bool) []byte {
	if confirmed {
		frame, _ = sjson.SetBytes(frame, codexOAuthPrewarmConfirmedField, true)
	} else if gjson.GetBytes(frame, codexOAuthPrewarmConfirmedField).Exists() {
		frame, _ = sjson.DeleteBytes(frame, codexOAuthPrewarmConfirmedField)
	}
	return frame
}

func codexOAuthSSEFrame(frame []byte) []byte {
	kind := gjson.GetBytes(frame, "type").String()
	var buf bytes.Buffer
	if kind != "" && !strings.ContainsAny(kind, "\x00\r\n") {
		buf.WriteString("event: ")
		buf.WriteString(kind)
		buf.WriteByte('\n')
	}
	for _, line := range bytes.Split(frame, []byte{'\n'}) {
		buf.WriteString("data: ")
		buf.Write(line)
		buf.WriteByte('\n')
	}
	buf.WriteByte('\n')
	return buf.Bytes()
}

// A response can contain several messages and tool calls interleaved by output_index.
// Keep the provider's raw item and terminal fields, and apply deltas by content_index.
type codexOAuthOutput struct {
	items  map[int]*codexOAuthOutputItem
	done   []json.RawMessage
	budget ResponsesWSBridgeHistory
}

type codexOAuthOutputItem struct {
	body     []byte
	fields   map[string]*strings.Builder
	complete bool
}

func (out *codexOAuthOutput) close() { out.budget.Release(out.budget.bytes) }

func (out *codexOAuthOutput) observe(frame []byte, kind string) error {
	index := gjson.GetBytes(frame, "output_index")
	if !index.Exists() || !strings.HasPrefix(kind, "response.") {
		return nil
	}
	n := int(index.Int())
	if n < 0 || n >= ResponsesWSBridgeHistoryLimit/responsesWSBridgeHistoryItemOverhead {
		return NewResponsesWSBridgeHistoryCloseError()
	}
	if out.items == nil {
		out.items = make(map[int]*codexOAuthOutputItem)
	}
	item := out.items[n]
	if item == nil {
		if !out.budget.TryReserve(responsesWSBridgeHistoryItemOverhead) {
			return NewResponsesWSBridgeHistoryCloseError()
		}
		item = &codexOAuthOutputItem{}
		out.items[n] = item
	}
	if item.complete {
		return nil
	}
	if !out.budget.TryReserve(len(frame)) {
		return NewResponsesWSBridgeHistoryCloseError()
	}
	switch kind {
	case "response.output_item.added", "response.output_item.done":
		raw := gjson.GetBytes(frame, "item")
		if raw.IsObject() {
			item.body = []byte(raw.Raw)
			if kind == "response.output_item.done" {
				item.complete = true
				item.fields = nil
				out.done = append(out.done, json.RawMessage(item.body))
			}
		}
	default:
		part := int(gjson.GetBytes(frame, "content_index").Int())
		if strings.Contains(kind, "reasoning_summary") {
			part = int(gjson.GetBytes(frame, "summary_index").Int())
		}
		// Avoid sparse-array allocation proportional to an untrusted index.
		if part < 0 || part > 4096 {
			return NewResponsesWSBridgeHistoryCloseError()
		}
		contentPath := "content." + strconv.Itoa(part)
		itemType, path, partType, fullField := "", "", "", ""
		switch strings.TrimSuffix(strings.TrimSuffix(kind, ".done"), ".delta") {
		case "response.output_text":
			itemType, path, partType, fullField = "message", contentPath+".text", "output_text", "text"
		case "response.refusal":
			itemType, path, partType, fullField = "message", contentPath+".refusal", "refusal", "refusal"
		case "response.reasoning_summary_text":
			contentPath = "summary." + strconv.Itoa(part)
			itemType, path, partType, fullField = "reasoning", contentPath+".text", "summary_text", "text"
		case "response.reasoning_text":
			itemType, path, partType, fullField = "reasoning", contentPath+".text", "reasoning_text", "text"
		case "response.function_call_arguments":
			itemType, path, fullField = "function_call", "arguments", "arguments"
		case "response.custom_tool_call_input":
			itemType, path, fullField = "custom_tool_call", "input", "input"
		default:
			return nil
		}
		if len(item.body) == 0 {
			item.body = []byte("{}")
		}
		if item.fields == nil {
			item.fields = make(map[string]*strings.Builder)
		}
		field := item.fields[path]
		if field == nil {
			field = &strings.Builder{}
			item.fields[path] = field
			item.body, _ = sjson.SetBytes(item.body, "type", itemType)
			if itemType == "message" {
				item.body, _ = sjson.SetBytes(item.body, "role", "assistant")
			}
			for src, dest := range map[string]string{"item_id": "id", "call_id": "call_id", "name": "name"} {
				if val := gjson.GetBytes(frame, src); val.Type == gjson.String {
					item.body, _ = sjson.SetBytes(item.body, dest, val.String())
				}
			}
			if partType != "" {
				item.body, _ = sjson.SetBytes(item.body, contentPath+".type", partType)
			}
		}
		if strings.HasSuffix(kind, ".done") {
			if val := gjson.GetBytes(frame, fullField); val.Exists() {
				field.Reset()
				field.WriteString(val.String())
			}
		} else {
			field.WriteString(gjson.GetBytes(frame, "delta").String())
		}
	}
	return nil
}

// A terminal-only item is useful for client delivery but did not produce the
// OutputItemDone event that establishes the official continuation prefix.
func (out *codexOAuthOutput) historyIncomplete(frame []byte) bool {
	if len(gjson.GetBytes(frame, "response.output").Array()) > len(out.done) {
		return true
	}
	for _, item := range out.items {
		if !item.complete {
			return true
		}
	}
	return false
}

func (out *codexOAuthOutput) restoreTerminal(frame []byte) []byte {
	if len(out.items) == 0 || !gjson.GetBytes(frame, "response").IsObject() {
		return frame
	}
	existing := gjson.GetBytes(frame, "response.output").Array()
	indexes := make([]int, 0, len(out.items))
	for n := range out.items {
		indexes = append(indexes, n)
	}
	sort.Ints(indexes)
	for _, n := range indexes {
		item := out.items[n]
		if len(item.body) == 0 {
			continue
		}
		raw := item.body
		if n < len(existing) && existing[n].IsObject() {
			// A complete provider item wins. Use accumulated fields only to fill gaps.
			raw = []byte(existing[n].Raw)
			for k, v := range gjson.ParseBytes(item.body).Map() {
				value := gjson.GetBytes(raw, k)
				if !value.Exists() || (value.IsArray() && len(value.Array()) == 0) {
					raw, _ = sjson.SetRawBytes(raw, k, []byte(v.Raw))
				}
			}
		}
		for path, b := range item.fields {
			if n < len(existing) && existing[n].Get(path).String() != "" {
				continue
			}
			raw, _ = sjson.SetBytes(raw, path, b.String())
		}
		frame, _ = sjson.SetRawBytes(frame, "response.output."+strconv.Itoa(n), raw)
	}
	return frame
}

// A restored or divergent history may contain generated items. Keep the warm socket
// but send that history in full unless it is an independent initial prompt.
func codexOAuthWarmAnchorReusable(payload map[string]any) bool {
	items, ok := payload["input"].([]any)
	if !ok {
		return false
	}
	for _, value := range items {
		item, ok := value.(map[string]any)
		if !ok {
			return false
		}
		role, _ := item["role"].(string)
		switch role {
		case "user", "developer", "system":
		default:
			return false
		}
	}
	return len(items) != 0
}

// codexOAuthWSWriter translates the existing HTTP response handlers' complete
// SSE records into WebSocket messages. Its headers and byte count are turn-local.
type codexOAuthWSWriter struct {
	gin.ResponseWriter
	downstream    func([]byte) error
	relayStreamID string
	header        http.Header
	pending       []byte
	size          int
	status        int
	err           error
}

func newCodexOAuthWSWriter(base gin.ResponseWriter, write func([]byte) error, relayStreamID string) *codexOAuthWSWriter {
	return &codexOAuthWSWriter{ResponseWriter: base, downstream: write, relayStreamID: relayStreamID, header: make(http.Header), size: -1, status: http.StatusOK}
}
func (w *codexOAuthWSWriter) writeFrame(frame []byte) error {
	if w.relayStreamID != "" && !gjson.GetBytes(frame, "stream_id").Exists() {
		var err error
		frame, err = sjson.SetBytes(frame, "stream_id", w.relayStreamID)
		if err != nil {
			return err
		}
	}
	return w.downstream(frame)
}

func (w *codexOAuthWSWriter) Header() http.Header { return w.header }
func (w *codexOAuthWSWriter) Status() int         { return w.status }
func (w *codexOAuthWSWriter) Size() int           { return w.size }
func (w *codexOAuthWSWriter) Written() bool       { return w.size >= 0 }
func (w *codexOAuthWSWriter) WriteHeader(status int) {
	if !w.Written() {
		w.status = status
	}
}
func (w *codexOAuthWSWriter) WriteHeaderNow() {
	if w.size < 0 {
		w.size = 0
	}
}
func (w *codexOAuthWSWriter) Flush()                            {}
func (w *codexOAuthWSWriter) WriteString(s string) (int, error) { return w.Write([]byte(s)) }
func (w *codexOAuthWSWriter) Write(p []byte) (int, error) {
	if w.err != nil {
		return 0, w.err
	}
	if w.header.Get("Content-Type") != "text/event-stream" {
		if json.Valid(p) {
			frame := p
			if !gjson.GetBytes(frame, "type").Exists() {
				frame, _ = sjson.SetBytes(frame, "type", "error")
			}
			w.err = w.writeFrame(frame)
		}
	} else {
		if len(w.pending)+len(p) > ResponsesWSBridgeHistoryLimit {
			w.err = NewResponsesWSBridgeHistoryCloseError()
			return 0, w.err
		}
		w.pending = append(w.pending, p...)
		for {
			end := bytes.Index(w.pending, []byte("\n\n"))
			if end < 0 {
				break
			}
			var data []byte
			for _, line := range bytes.Split(w.pending[:end], []byte{'\n'}) {
				if bytes.HasPrefix(line, []byte("data:")) {
					value := bytes.TrimPrefix(line[5:], []byte(" "))
					if len(data) > 0 {
						data = append(data, '\n')
					}
					data = append(data, value...)
				}
			}
			w.pending = w.pending[end+2:]
			if len(data) == 0 || bytes.Equal(data, []byte("[DONE]")) {
				continue
			}
			if !json.Valid(data) {
				w.err = errors.New("invalid upstream Responses event")
				break
			}
			if w.err = w.writeFrame(data); w.err != nil {
				break
			}
		}
	}
	if w.err != nil {
		return 0, w.err
	}
	w.WriteHeaderNow()
	w.size += len(p)
	return len(p), nil
}

const codexOAuthHTTPOutputKey = "openai.codex_oauth_http_output"

type codexOAuthHTTPOutput struct {
	output     codexOAuthOutput
	terminal   string
	receiptErr error
}

func codexOAuthHTTPOutputFrom(c *gin.Context) *codexOAuthHTTPOutput {
	if c == nil {
		return nil
	}
	value, _ := c.Get(codexOAuthHTTPOutputKey)
	state, _ := value.(*codexOAuthHTTPOutput)
	return state
}
func (s *OpenAIGatewayService) observeCodexOAuthHTTPEvent(ctx context.Context, c *gin.Context, a *Account, state *codexOAuthHTTPOutput, data []byte, kind string) error {
	if kind == "codex.rate_limits" {
		s.observeCodexQuotaEvent(ctx, a, data)
	}
	if state.terminal != "" {
		return nil
	}
	if err := state.output.observe(data, kind); err != nil {
		return err
	}
	if !isOpenAIWSTerminalEvent(kind) {
		return nil
	}
	state.terminal = openAIWSTerminalTypeWithStatus(data, kind)
	if state.terminal == "response.completed" || state.terminal == "response.done" {
		id := gjson.GetBytes(data, "response.id").String()
		if id == "" {
			return ErrCodexUpstreamExecutionUncertain
		}
		if state.output.historyIncomplete(data) {
			markCodexOAuthHistoryIncomplete(c)
		}
		state.receiptErr = s.completeCodexOAuthTurn(ctx, c, a, id, "", state.output.done)
		return state.receiptErr
	}
	return nil
}
