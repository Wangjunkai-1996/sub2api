package service

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/tidwall/gjson"
)

// One downstream read can overlap a native upstream generation. It either
// delivers exactly one targeted interrupt or retains the next ordinary frame
// for serial admission. Never start a second reader on the same client.
type openAIWSInterruptWindow struct {
	attempt string
	read    chan openAIWSClientReadResult
	mu      sync.Mutex
	retired bool
	sent    bool
}

func (w *openAIWSInterruptWindow) start(ctx context.Context, client *coderws.Conn, lease *openAIWSConnLease, responseID, streamID string, timeout time.Duration, pending <-chan openAIWSClientReadResult) {
	w.read = make(chan openAIWSClientReadResult, 1)
	go func() {
		var m openAIWSClientReadResult
		if pending != nil {
			m = <-pending
		} else {
			m.messageType, m.payload, m.err = client.Read(context.Background())
		}
		if m.err == nil && len(m.payload) <= 4096 && gjson.GetBytes(m.payload, "type").Str == "response.interrupt" {
			w.forward(ctx, lease, m.payload, responseID, streamID, timeout)
		}
		// The handler closes the client on all exits, including a transport
		// failure before the next turn. The sender never waits for a consumer.
		w.read <- m
	}()
}

// No upstream write may outlive the lease or target a later response. Do
// not relay the raw frame: only NewAPI's scoped control fields are allowed.
func (w *openAIWSInterruptWindow) forward(ctx context.Context, lease *openAIWSConnLease, data []byte, responseID, streamID string, timeout time.Duration) {
	var cmd struct {
		Type       string `json:"type"`
		ResponseID string `json:"response_id"`
		Mode       string `json:"mode,omitempty"`
		StreamID   string `json:"stream_id,omitempty"`
	}
	if json.Unmarshal(data, &cmd) != nil || cmd.Type != "response.interrupt" || cmd.ResponseID == "" || cmd.ResponseID != responseID ||
		(cmd.StreamID != "" && cmd.StreamID != streamID) || (cmd.Mode != "" && cmd.Mode != "discard_partial_items") {
		return
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.retired || w.sent || ctx.Err() != nil {
		return
	}
	if err := lease.WriteJSONWithContextTimeout(ctx, cmd, timeout); err != nil {
		// The generation was already sent. A partial control write is not
		// grounds for a second generation or a signed not-sent response.
		lease.MarkBroken()
		logOpenAIWSModeInfo("ingress_ws_interrupt outcome=write_failed attempt=%s", w.attempt)
		return
	}
	w.sent = true
	logOpenAIWSModeInfo("ingress_ws_interrupt outcome=sent attempt=%s", w.attempt)
}

func (w *openAIWSInterruptWindow) retire() {
	if w == nil {
		return
	}
	w.mu.Lock()
	w.retired = true
	w.mu.Unlock()
}

// A stopped answer can include partial text or reasoning. Do not issue a
// stop receipt if any tool or unknown output could have reached the client.
func openAIWSInterruptTextItem(item gjson.Result) bool {
	kind := item.Get("type").Str
	return !item.Get("call_id").Exists() && (kind == "reasoning" || (kind == "message" && item.Get("role").Str == "assistant"))
}

// Called after retire, when no more control writes can race the terminal.
// Match NewAPI's targeted stop receipt. A disconnect alone proves nothing.
func (w *openAIWSInterruptWindow) confirmed(eventType, responseID string, response gjson.Result, event []byte) bool {
	if w == nil || !w.sent || responseID == "" || response.Get("id").Str != responseID ||
		response.Get("error").Type != gjson.Null || gjson.GetBytes(event, "error").Type != gjson.Null {
		return false
	}
	input, output := response.Get("usage.input_tokens"), response.Get("usage.output_tokens")
	if input.Type != gjson.Number || input.Float() < 0 || output.Type != gjson.Number || output.Float() < 0 {
		return false
	}
	if items := response.Get("output"); items.Exists() {
		if !items.IsArray() {
			return false
		}
		for _, item := range items.Array() {
			if !openAIWSInterruptTextItem(item) {
				return false
			}
		}
	}
	status := response.Get("status").Str
	switch eventType {
	case "response.incomplete":
		return status == "incomplete" && response.Get("incomplete_details.reason").Str == "interrupted"
	case "response.cancelled", "response.canceled":
		return status == "cancelled" || status == "canceled"
	}
	return false
}

// A peer that explicitly rejected this control may still be producing
// the original answer. Never swallow an ambiguous generation error.
func (w *openAIWSInterruptWindow) unsupported(data []byte, responseID, streamID string) bool {
	if w == nil {
		return false
	}
	w.mu.Lock()
	sent := w.sent
	w.mu.Unlock()
	if !sent || gjson.GetBytes(data, "response").Exists() || gjson.GetBytes(data, "usage").Exists() {
		return false
	}
	for key, expected := range map[string]string{
		"response_id": responseID, "stream_id": streamID, "error.type": "invalid_request_error",
	} {
		if field := gjson.GetBytes(data, key); field.Exists() && (field.Type != gjson.String || field.Str != expected) {
			return false
		}
	}
	if status := gjson.GetBytes(data, "status"); status.Exists() && status.Raw != "400" {
		return false
	}
	switch strings.ToLower(strings.TrimSpace(gjson.GetBytes(data, "error.message").Str)) {
	case `unsupported websocket event "response.interrupt"`, `unsupported websocket request type "response.interrupt"`:
		return true
	}
	return false
}
