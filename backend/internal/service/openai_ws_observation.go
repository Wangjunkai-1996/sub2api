package service

import (
	"encoding/hex"
	"fmt"
	"strings"

	"github.com/tidwall/gjson"
)

// Diagnostic labels only. Never copy field names, raw items or route identities
// into the log. The route guard and the replay collector do not read this data.
func wsObservedRoute(current OpenAIWSSessionRoute, frame []byte) string {
	relation := "unknown"
	parts := strings.Split(current.Revision, "/")
	if len(parts) == 5 && parts[0] == "unconfirmed" && (parts[3] == "turn" || parts[3] == "interrupted") && len(parts[4]) == 64 {
		turn := openAIWSReconnectTurnID(frame)
		if _, err := hex.DecodeString(parts[4]); err == nil && turn != "" {
			relation = "different"
			if openAIWSRouteTurnDigest(turn) == parts[4] {
				relation = "same"
			}
		}
	}
	return fmt.Sprintf("prior_turn=%s owner_held=%t", relation, current.Owner != "")
}

func observedOutputKind(item gjson.Result) string {
	switch item.Get("type").Str {
	case "message":
		return "message"
	case "function_call":
		return "function_call"
	case "custom_tool_call":
		return "custom_tool_call"
	case "reasoning":
		return "reasoning"
	default:
		return "other"
	}
}

// Keep the terminal scan bounded even for large contexts. Keys are only
// classified by schema membership, never emitted.
func observedTerminalShape(body []byte) string {
	if len(body) > 1<<20 {
		return "oversize"
	}
	out := gjson.GetBytes(body, "response.output")
	if !out.Exists() {
		return "missing"
	}
	if !out.IsArray() {
		return "non_array"
	}
	n := 0
	tail, extra := "none", "none"
	reasoning, commentary := false, false
	out.ForEach(func(_, item gjson.Result) bool {
		n++
		if n > 16 {
			return false
		}
		tail = observedOutputKind(item)
		reasoning = reasoning || tail == "reasoning"
		commentary = commentary || item.Get("phase").Str == "commentary"
		if tail == "other" || !item.IsObject() {
			return true
		}
		item.ForEach(func(key, v gjson.Result) bool {
			switch key.Str {
			case "id", "type", "status":
				return true
			case "role", "content", "phase":
				if tail == "message" || (tail == "reasoning" && key.Str == "content") {
					return true
				}
			case "summary", "encrypted_content":
				if tail == "reasoning" {
					return true
				}
			case "name", "call_id", "namespace":
				if tail == "function_call" || tail == "custom_tool_call" {
					return true
				}
			case "arguments":
				if tail == "function_call" {
					return true
				}
			case "input":
				if tail == "custom_tool_call" {
					return true
				}
			}
			if v.Type != gjson.Null {
				extra = "value"
				return false
			}
			if extra == "none" {
				extra = "null"
			}
			return true
		})
		return true
	})
	if n == 0 {
		return "empty"
	}
	if n > 16 {
		return "over_limit"
	}
	return fmt.Sprintf("%d_%s_r%t_c%t_%s", n, tail, reasoning, commentary, extra)
}

type wsTurnObservation struct {
	attempt, stage, raw, sent, batch string
	done                             int
	disconnected, written            bool
}

func (o *wsTurnObservation) finish() {
	if o.attempt == "" {
		return
	}
	logOpenAIWSModeInfo("ingress_ws_observe attempt=%s stage=%s upstream_shape=%s client_shape=%s done_count=%d batch=%s written=%t disconnected=%t",
		o.attempt, o.stage, o.raw, o.sent, o.done, o.batch, o.written, o.disconnected)
}
