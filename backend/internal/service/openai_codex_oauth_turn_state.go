package service

import (
	"context"
	"net/http"
	"strings"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

// A WebSocket Upgrade describes the first create. Later frames must name their
// own logical turn; the client's thread, credentials and transport can outlive it.
func codexLogicalTurnID(c *gin.Context, body []byte, laterFrame bool) string {
	meta := parseRawJSONView(body).Get("client_metadata")
	field := meta.Get("turn_id")
	if !field.Exists() {
		field = meta.Get("turn-id")
	}
	raw := meta.Get(openAIWSTurnMetadataHeader)
	var nested gjson.Result
	if raw.IsObject() {
		nested = raw.Get("turn_id")
	} else if raw.Type == gjson.String {
		nested = gjson.Get(raw.Str, "turn_id")
	}
	if field.Exists() && nested.Exists() && (field.Type != gjson.String || nested.Type != gjson.String || field.Str != nested.Str) {
		return ""
	}
	if !field.Exists() {
		field = nested
	}
	if !field.Exists() && !laterFrame && c != nil && c.Request != nil {
		field = gjson.Get(c.GetHeader(openAIWSTurnMetadataHeader), "turn_id")
		if !field.Exists() {
			id := strings.TrimSpace(c.GetHeader("turn-id"))
			if id != "" && len(id) <= 256 {
				return id
			}
			return ""
		}
	}
	if field.Type != gjson.String || len(field.Str) > 256 {
		return ""
	}
	return strings.TrimSpace(field.Str)
}

func singleCodexState(h http.Header) string {
	all := h.Values(openAIWSTurnStateHeader)
	if len(all) != 1 {
		return ""
	}
	state := strings.TrimSpace(all[0])
	if len(state) > 8192 || strings.ContainsAny(state, "\r\n\x00") {
		return ""
	}
	return state
}

// The raw value is held only in this logical request. Its cross-request
// capability is a digest in an immutable receipt whose owner was authenticated.
func (s *OpenAIGatewayService) authorizedCodexEcho(ctx context.Context, c *gin.Context, a *Account) string {
	t := currentCodexTurn(c)
	if t == nil || c.Request == nil {
		return ""
	}
	route, err := s.codexRoute(ctx, c, a)
	if err != nil {
		return ""
	}
	if t.observedState != "" && t.observedRoute == route {
		return t.observedState
	}
	state := singleCodexState(c.Request.Header)
	if t.turnID == "" || state == "" || t.parent == nil || t.parent.Route != route || t.parent.TurnStateProof != codexDigest(t.turnID, route, state) {
		return ""
	}
	return state
}

func (s *OpenAIGatewayService) observeCodexEcho(ctx context.Context, c *gin.Context, a *Account, state string) {
	t := currentCodexTurn(c)
	if t == nil || state == "" || len(state) > 8192 || strings.ContainsAny(state, "\r\n\x00") {
		return
	}
	route, err := s.codexRoute(ctx, c, a)
	if err == nil {
		t.observedRoute, t.observedState = route, state
	}
}

func (t *codexTurn) stampTurnState(rec *codexReceipt) {
	if t.turnID == "" {
		return
	}
	if t.observedRoute == rec.Route && t.observedState != "" {
		rec.TurnStateProof = codexDigest(t.turnID, rec.Route, t.observedState)
	} else if t.acceptedEcho != "" && t.parent != nil && t.parent.Route == rec.Route && t.parent.TurnStateProof == codexDigest(t.turnID, rec.Route, t.acceptedEcho) {
		rec.TurnStateProof = t.parent.TurnStateProof
	}
}
