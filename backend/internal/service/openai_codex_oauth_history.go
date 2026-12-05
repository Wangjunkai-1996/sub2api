package service

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"strconv"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

const maxCodexDependencyIDs = 256
const codexInternalItemMetadata = "internal_chat_message_metadata_passthrough"

// The fixed Codex ResponseItem comparison clears this field after checking
// recorded tool observations and their call bindings. Preserve the entire
// field when such calls exist so wire data can never mask a changed result.
func normalizeCodexPrefixItem(item json.RawMessage) ([]byte, error) {
	view := parseRawJSONView(item)
	meta := view.Get(codexInternalItemMetadata)
	if meta.Exists() && (meta.Type == gjson.Null || meta.IsObject()) && !codexHasRecordedToolCalls(meta) {
		switch view.Get("type").String() {
		case "message", "agent_message", "reasoning", "local_shell_call", "function_call",
			"tool_search_call", "function_call_output", "custom_tool_call", "custom_tool_call_output",
			"tool_search_output", "web_search_call", "image_generation_call", "compaction", "context_compaction":
			var err error
			item, err = sjson.DeleteBytes(item, codexInternalItemMetadata)
			if err != nil {
				return nil, err
			}
		}
	}
	return normalizeOpenAIWSJSONForCompare(item)
}

func codexHasRecordedToolCalls(meta gjson.Result) bool {
	calls := meta.Get("executed_tool_calls")
	return calls.Exists() && calls.Type != gjson.Null && (!calls.IsArray() || calls.Get("0").Exists())
}

// A chaining digest allows a child to extend a verified prefix without storing
// prompt text, upstream output, tool arguments, or one digest per input item.
type codexPrefix struct {
	Count      int             `json:"count"`
	Digest     string          `json:"digest"`
	Calls      map[string]bool `json:"calls,omitempty"`
	Items      map[string]bool `json:"items,omitempty"`
	Incomplete bool            `json:"incomplete,omitempty"`
	Overflow   bool            `json:"overflow,omitempty"`
}

func codexExtendDigest(previous string, item json.RawMessage) (string, error) {
	canonical, err := normalizeCodexPrefixItem(item)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	h.Write([]byte(previous))
	var size [8]byte
	binary.BigEndian.PutUint64(size[:], uint64(len(canonical)))
	h.Write(size[:])
	h.Write(canonical)
	return hex.EncodeToString(h.Sum(nil)), nil
}
func (p *codexPrefix) remember(dst *map[string]bool, id string) {
	if id == "" || p.Overflow {
		return
	}
	key := codexDigest(id)
	if (*dst)[key] {
		return
	}
	if len(p.Calls)+len(p.Items) >= maxCodexDependencyIDs {
		p.Overflow = true
		return
	}
	if *dst == nil {
		*dst = make(map[string]bool)
	}
	(*dst)[key] = true
}
func (p *codexPrefix) appendItems(items []json.RawMessage, live bool) error {
	// Calls beyond the receipt limit can still pair with an output in this batch.
	// Only the bounded receipt carries dependencies into a later turn.
	overflowCalls := make(map[string]bool)
	for _, item := range items {
		v := gjson.ParseBytes(item)
		typ, id, call := v.Get("type").String(), v.Get("id").String(), v.Get("call_id").String()
		switch {
		case typ == "item_reference":
			if !live || id == "" || !p.Items[codexDigest(id)] {
				return errCodexExpired
			}
		case isCodexToolCallOutputItemType(typ) && !isCodexStandaloneToolOutput(typ, v):
			key := codexDigest(call)
			if call == "" || (!p.Calls[key] && !overflowCalls[call]) {
				return errCodexExpired
			}
			delete(p.Calls, key)
			delete(overflowCalls, call)
		case isCodexToolCallContextItemType(typ):
			p.remember(&p.Calls, call)
			if p.Overflow && call != "" {
				overflowCalls[call] = true
			}
		}
		if typ != "item_reference" {
			p.remember(&p.Items, id)
		}
		digest, err := codexExtendDigest(p.Digest, item)
		if err != nil {
			return err
		}
		p.Count++
		p.Digest = digest
	}
	return nil
}
func codexMatchesPrefix(items []json.RawMessage, p codexPrefix) bool {
	if p.Incomplete || p.Count <= 0 || p.Count > len(items) {
		return false
	}
	var d string
	for _, item := range items[:p.Count] {
		var err error
		d, err = codexExtendDigest(d, item)
		if err != nil {
			return false
		}
	}
	return d == p.Digest
}
func codexClonePrefix(p codexPrefix) codexPrefix {
	p.Calls = cloneCodexIDs(p.Calls)
	p.Items = cloneCodexIDs(p.Items)
	return p
}
func cloneCodexIDs(src map[string]bool) map[string]bool {
	if src == nil {
		return nil
	}
	dst := make(map[string]bool, len(src))
	for k := range src {
		dst[k] = true
	}
	return dst
}

func (s *OpenAIGatewayService) codexRoute(ctx context.Context, c *gin.Context, a *Account) (string, error) {
	if a == nil {
		return "", errCodexState
	}
	cred := codexAccountIdentitySource(c, a)
	if a.IsShadow() && cred.ID != *a.ParentAccountID {
		if s.accountRepo == nil {
			return "", errCodexState
		}
		var err error
		cred, err = resolveCredentialAccount(ctx, s.accountRepo, a)
		if err != nil || cred == nil {
			return "", errCodexState
		}
	}
	// A principal may be rotated in place. When it lacks a stable provider
	// subject, a token change conservatively requires a full history replay.
	subject := cred.GetChatGPTAccountID()
	user := cred.GetChatGPTUserID()
	if subject == "" && user == "" {
		subject = codexDigest("token", cred.GetOpenAIAccessToken())
	}
	var binding, identity string
	if a.SelectedEgress != nil {
		binding, identity = a.SelectedEgress.BindingID, a.SelectedEgress.IdentityID
	} else if a.LegacyEgressAdmission != nil {
		binding, identity = a.LegacyEgressAdmission.BindingID, a.LegacyEgressAdmission.IdentityID
	} else if a.ProxyID != nil {
		binding = "proxy:" + strconv.FormatInt(*a.ProxyID, 10)
	} else {
		binding = "direct"
	}
	return codexDigest(strconv.FormatInt(a.ID, 10), strconv.FormatInt(cred.ID, 10), subject, user, cred.GetOpenAIOrganizationID(), binding, identity), nil
}

func (s *OpenAIGatewayService) prepareCodexOAuthTurn(ctx context.Context, c *gin.Context, account *Account, body []byte, connID string) ([]byte, error) {
	t := currentCodexTurn(c)
	if t == nil || account == nil {
		return nil, errCodexState
	}
	if t.previous != "" && t.parent == nil {
		return nil, errCodexHidden
	}
	items, _, err := openAIWSExtractNormalizedInputSequence(body)
	if err != nil {
		return nil, err
	}
	options, err := normalizeOpenAIWSPayloadWithoutInputAndPreviousResponseID(body)
	if err != nil {
		return nil, err
	}
	route, err := s.codexRoute(ctx, c, account)
	if err != nil {
		return nil, err
	}
	transport := "http"
	if connID != "" {
		transport = "ws"
	}
	rec := &codexReceipt{Owner: t.owner, Session: t.scope, Account: account.ID, Route: route, Transport: transport, Options: codexDigest(string(options))}
	target, id := t.parent, t.previous
	if t.owner != "" && t.session != "" {
		store := s.codexState()
		if store == nil {
			return nil, errCodexState
		}
		head, readErr := store.ReadCodexState(ctx, "head:"+t.session)
		if readErr != nil {
			return nil, errCodexState
		}
		t.head = head
		if id == "" && head != "" && head != "!" {
			target, err = s.readCodexReceipt(ctx, t, head)
			if err != nil {
				return nil, err
			}
			id = head
		}
	}
	// The caller holds the exclusive physical connection lease here. A response
	// from this connection is usable only while it is still its confirmed head.
	var actualHead string
	if connID != "" {
		if t.physical == nil || t.physical.id != connID {
			return nil, errCodexState
		}
		if last := t.physical.codexHead.Load(); last != nil {
			actualHead = *last
		}
	} else {
		t.physical = nil
	}

	live := target != nil && connID != "" && actualHead == id && target.Route == route && target.Transport == "ws"
	if target != nil {
		full := codexMatchesPrefix(items, target.History)
		allowShortening := !t.recordedToolCalls && target.Options == rec.Options
		switch {
		case t.previous != "" && live && (!full || allowShortening):
			// With an explicit parent the client may supply either a delta or complete history.
			if full {
				items = items[target.History.Count:]
				body, err = sjson.SetBytes(body, "input", items)
			}
			rec.History = codexClonePrefix(target.History)
			rec.Parent = codexDigest(id)
			if err == nil {
				body, err = sjson.SetBytes(body, "previous_response_id", id)
			}
		case t.previous != "" && !full:
			return nil, rejectCodexContinuation(ctx, errCodexExpired, "parent_replay_prefix_mismatch")
		case t.previous != "":
			rec.Parent = codexDigest(id)
			body, err = sjson.DeleteBytes(body, "previous_response_id")
		case live && full && allowShortening:
			items = items[target.History.Count:]
			rec.History = codexClonePrefix(target.History)
			rec.Parent = codexDigest(id)
			body, err = sjson.SetBytes(body, "input", items)
			if err == nil {
				body, err = sjson.SetBytes(body, "previous_response_id", id)
			}
		}
	}
	if err != nil {
		return nil, err
	}
	// A transport transform cannot introduce a parent that was never authorized.
	if wireParent := gjson.GetBytes(body, "previous_response_id").String(); wireParent != "" && (target == nil || wireParent != id || !live) {
		return nil, errCodexHidden
	}
	if !live && t.unresolvedInput {
		return nil, rejectCodexContinuation(ctx, errCodexExpired, "cold_input_dependency")
	}
	if err = rec.History.appendItems(items, rec.Parent != "" && live); err != nil {
		if err == errCodexExpired {
			return nil, rejectCodexContinuation(ctx, errCodexExpired, "unresolved_wire_item")
		}
		return nil, err
	}
	t.receipt = rec

	return body, nil
}

func (s *OpenAIGatewayService) completeCodexOAuthTurn(ctx context.Context, c *gin.Context, account *Account, id, connID string, output []json.RawMessage) error {
	t := currentCodexTurn(c)
	if t == nil || t.receipt == nil || account == nil || id == "" || len(id) > 512 {
		return errCodexState
	}
	if connID == "" {
		// HTTP delivery can publish a confirmed terminal after client disconnect.
		ctx = context.WithoutCancel(ctx)
	} else if err := ctx.Err(); err != nil {
		return err
	}
	rec := *t.receipt
	t.stampTurnState(&rec)
	rec.History = codexClonePrefix(rec.History)
	if err := rec.History.appendItems(output, true); err != nil {
		return err
	}
	ttl := s.openAIWSResponseStickyTTL()
	if t.owner != "" {
		store := s.codexState()
		if store == nil {
			if t.session == "" && t.previous == "" {
				return nil
			}
			return errCodexState
		}
		receipt, err := json.Marshal(rec)
		if err != nil {
			return err
		}
		durable, cancel := context.WithTimeout(ctx, openAIWSStateStoreRedisTimeout)
		defer cancel()
		var headKey string
		if t.session != "" {
			headKey = "head:" + t.session
		}
		expected := t.head
		if t.previous != "" && t.head != "" && t.head != "!" && t.head != t.previous {
			expected = t.previous
		}
		next := id
		if t.head == "!" && t.previous == "" {
			next = "!"
		}
		if err = store.CommitCodexState(durable, t.nodeKey(id), string(receipt), headKey, expected, next, ttl); err != nil {
			// A standalone completed request can be delivered without publishing
			// any continuation privileges, physical connection, or legacy owner.
			if t.session == "" && t.previous == "" {
				return nil
			}
			return errCodexState
		}
	} else if t.socket != nil {
		t.socket.publish(id, &rec, ttl)
	}
	if t.owner != "" {
		binding := ""
		if account.SelectedEgress != nil {
			binding = account.SelectedEgress.BindingID
		} else if account.LegacyEgressAdmission != nil {
			binding = account.LegacyEgressAdmission.BindingID
		}
		routeCtx, cancel := context.WithTimeout(ctx, openAIWSStateStoreRedisTimeout)
		defer cancel()
		s.bindOpenAIResponseRouting(routeCtx, c, account, id, binding, connID)
	}
	if connID != "" {
		if err := ctx.Err(); err != nil {
			return err
		}
		state := s.getOpenAIWSStateStore()
		if t.physical == nil || t.physical.id != connID {
			return errCodexState
		}
		t.physical.codexHead.Store(&id)
		state.BindSessionConn(t.group, t.scope, connID, ttl)
		if t.socket != nil && t.owner == "" {
			state.BindResponseConn(t.routingID(id), connID, ttl)
		}
	}
	return nil
}

// An observer gap still permits a live, explicitly authorized parent on the
// same socket. It cannot prove a complete replay or an implicit prefix.
func markCodexOAuthHistoryIncomplete(c *gin.Context) {
	if t := currentCodexTurn(c); t != nil && t.receipt != nil {
		t.receipt.History.Incomplete = true
	}
}
