package service

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

var errResponsesToolBlocked = errors.New("responses tool replay blocked")

// During recovery or migration the model can repeat a
// command already executed by the client. Inspect the actual SSE bytes after
// all aliases, namespaces and tool formats have been restored. A client may
// execute on item.done, so verify the whole tool suffix before releasing it.
type responsesToolGuard struct {
	dst      io.Writer
	upstream io.Closer
	history  openAIWSReconnectTools
	pending  []byte
	terminal []byte
	start    int
	parts    map[int64]*responsesToolParts
	delivery *responsesStreamDelivery
	count    int
	drain    *time.Timer
	blocked  bool
}

type responsesToolParts struct {
	added  gjson.Result
	kind   string
	itemID string
	deltas strings.Builder
	final  gjson.Result
}

func responsesOutput(ctx context.Context, dst io.Writer, upstream io.Closer, delivery *responsesStreamDelivery) (io.Writer, *responsesToolGuard) {
	r := openAIHTTPRoute(ctx)
	if r == nil || (r.resumeInput == nil && !r.guardsMigration()) {
		return dst, nil
	}
	g := &responsesToolGuard{dst: dst, upstream: upstream, delivery: delivery}
	g.history.collectDeliveredBatch(r.post.replayInput)
	if len(g.history.ids) == 0 {
		return dst, nil
	}
	g.parts = make(map[int64]*responsesToolParts)
	return g, g
}

func (r *openAIWSReconnectRoute) guardsMigration() bool {
	return r.post.migrating && (r.history.publicThrough > 0 || r.history.publicClean > 0 || strings.Contains(r.observed.Revision, "/tools/"))
}

func (g *responsesToolGuard) ready() bool {
	return g == nil || (!g.blocked && len(g.pending) == 0)
}

// All writes reaching this adapter have LF framing from the two scanners.
// Keep at most one ordinary event, or one bounded suffix starting at a tool.
// Discarding a blocked suffix still lets the normal parser collect usage.
func (g *responsesToolGuard) Write(p []byte) (int, error) {
	n := len(p)
	for len(p) > 0 && !g.blocked {
		end := bytes.IndexByte(p, '\n') + 1
		if end == 0 {
			end = len(p)
		}
		if end > openAIFirstOutputStageMaxBytes-len(g.pending) {
			g.blocked = true
			break
		}
		g.pending = append(g.pending, p[:end]...)
		p = p[end:]
		frame := g.pending[g.start:]
		if !bytes.HasSuffix(frame, []byte("\n\n")) && !bytes.Equal(frame, []byte("\n")) {
			continue
		}
		g.start = len(g.pending)
		forEachOpenAISSEFrame(string(frame), g.inspect)
		if g.blocked || len(g.parts) != 0 || g.count != 0 {
			continue
		}
		wire := g.pending
		g.start, g.pending = 0, g.pending[:0]
		if written, err := g.dst.Write(wire); err != nil {
			return n - len(p), err
		} else if written != len(wire) {
			return n - len(p), io.ErrShortWrite
		}
	}
	if g.blocked && g.drain == nil {
		g.pending, g.parts = nil, nil
		// Bound the wait for a terminal usage event even on a stalled peer.
		g.drain = time.AfterFunc(3*time.Second, func() { _ = g.upstream.Close() })
	}
	return n, nil
}

func (g *responsesToolGuard) inspect(kind string, data []byte) {
	if g.blocked {
		return
	}
	event := parseRawJSONView(data)
	if !gjson.ValidBytes(data) || !event.IsObject() || hasDuplicateJSONObjectKeys(event) || g.history.repeated(kind, data) {
		g.blocked = true
		return
	}
	if kind != "response.completed" && kind != "response.done" {
		event.Get("response.output").ForEach(func(_, item gjson.Result) bool {
			g.blocked = isResponsesLocalCall(item)
			return !g.blocked
		})
		if g.blocked {
			return
		}
	}
	switch kind {
	case "response.completed", "response.done":
		response := event.Get("response")
		// The ordinary receipt verifier compares the delivered calls to
		// the terminal output, rejects synthetic output and checks commentary.
		// A terminal-only call has no corresponding verified batch either.
		hasCalls := g.count > 0
		response.Get("output").ForEach(func(_, item gjson.Result) bool {
			g.blocked = hasDuplicateJSONObjectKeys(item)
			hasCalls = hasCalls || isResponsesLocalCall(item)
			return !g.blocked
		})
		g.blocked = g.blocked || hasDuplicateJSONObjectKeys(response) || len(g.parts) > 0 ||
			(hasCalls && (g.delivery.batch == "" || !g.delivery.completed || g.delivery.invalidBatch))
		g.count = 0
	case "response.output_item.added", "response.output_item.done":
		item := event.Get("item")
		if hasDuplicateJSONObjectKeys(item) {
			g.blocked = true
		} else if isResponsesLocalCall(item) {
			g.blocked = !g.acceptPart(kind, event, item.Get("type").Str)
		}
	case "response.function_call_arguments.delta", "response.function_call_arguments.done":
		g.blocked = !g.acceptPart(kind, event, "function_call")
	case "response.custom_tool_call_input.delta", "response.custom_tool_call_input.done":
		g.blocked = !g.acceptPart(kind, event, "custom_tool_call")
	}
}

func isResponsesLocalCall(item gjson.Result) bool {
	kind := item.Get("type").Str
	return kind == "function_call" || kind == "custom_tool_call"
}

// A benign done item must not authorize conflicting added/delta bytes.
// Compare each parallel output independently, allowing done-only streams.
func (g *responsesToolGuard) acceptPart(kind string, event gjson.Result, tool string) bool {
	index := event.Get("output_index").Int()
	part := g.parts[index]
	if part == nil {
		if len(g.parts)+g.count >= 16 {
			return false
		}
		part = &responsesToolParts{kind: tool}
		g.parts[index] = part
	}
	if part.kind != tool {
		return false
	}
	item := event.Get("item")
	id := event.Get("item_id").Str
	if item.Exists() {
		id = item.Get("id").Str
	}
	if id != "" {
		if part.itemID != "" && id != part.itemID {
			return false
		}
		part.itemID = id
	}
	arg := "arguments"
	if tool == "custom_tool_call" {
		arg = "input"
	}
	switch {
	case kind == "response.output_item.added":
		if part.added.Exists() {
			return false
		}
		part.added = item
	case kind == "response.output_item.done":
		for _, field := range []string{"call_id", "id", "name", "namespace", arg} {
			if v := part.added.Get(field).Str; v != "" && v != item.Get(field).Str {
				return false
			}
		}
		value := item.Get(arg).Str
		delete(g.parts, index)
		g.count++
		return (!part.final.Exists() || part.final.Str == value) &&
			(part.deltas.Len() == 0 || part.deltas.String() == value)
	case strings.HasSuffix(kind, ".delta"):
		if part.final.Exists() || event.Get("delta").Type != gjson.String {
			return false
		}
		part.deltas.WriteString(event.Get("delta").Str)
	default:
		if part.final.Exists() || event.Get(arg).Type != gjson.String {
			return false
		}
		part.final = event.Get(arg)
	}
	return true
}

func (g *responsesToolGuard) observeTerminal(kind string, data []byte) {
	if g != nil && openAIStreamEventTypeIsTerminal(kind) && len(data) <= openAIFirstOutputStageMaxBytes {
		g.terminal = data
	}
}

func (g *responsesToolGuard) finish(c *gin.Context, id, model string, usage OpenAIUsage, disconnected bool) error {
	if g.drain != nil {
		g.drain.Stop()
	}
	if g.ready() {
		return nil
	}
	// The upstream has already accepted the request. This is neither
	// a retryable transport error nor evidence of a successful handoff.
	MarkResponseCommitted(c)
	logOpenAIWSModeInfo("responses_route outcome=tool_replay_blocked")
	if disconnected {
		return errResponsesToolBlocked
	}
	event := openAIWSBlockedToolEvent(id, model, "", g.terminal, usage)
	_, _ = fmt.Fprintf(g.dst, "event: response.incomplete\ndata: %s\n\n", event)
	c.Writer.Flush()
	return errResponsesToolBlocked
}

// Even an empty tool prologue must cross the no-replay boundary. It can
// remain private in this guard, but cannot be mistaken for an empty stream.
func (g *responsesToolGuard) startsTool(kind string, data []byte) bool {
	if g == nil {
		return false
	}
	return (kind == "response.output_item.added" && isResponsesLocalCall(gjson.GetBytes(data, "item"))) ||
		strings.HasPrefix(kind, "response.function_call_arguments.") || strings.HasPrefix(kind, "response.custom_tool_call_input.")
}
