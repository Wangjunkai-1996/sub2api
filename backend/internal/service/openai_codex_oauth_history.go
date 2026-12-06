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
	codexHistoryDigest
	Calls      map[string]bool `json:"calls,omitempty"`
	Items      map[string]bool `json:"items,omitempty"`
	Incomplete bool            `json:"incomplete,omitempty"`
	Overflow   bool            `json:"overflow,omitempty"`
}

// The ingress and the upstream can use different representations of the same
// history (for example store=false reasoning IDs). Keep their proofs separate.
type codexHistoryDigest struct {
	Count  int    `json:"count"`
	Digest string `json:"digest"`
}

func (p *codexHistoryDigest) append(item json.RawMessage) error {
	digest, err := codexExtendDigest(p.Digest, item)
	if err != nil {
		return err
	}
	p.Count++
	p.Digest = digest
	return nil
}

func (p codexHistoryDigest) matches(items []json.RawMessage) bool {
	if p.Count <= 0 || p.Count > len(items) {
		return false
	}
	var candidate codexHistoryDigest
	for _, item := range items[:p.Count] {
		if candidate.append(item) != nil {
			return false
		}
	}
	return candidate.Digest == p.Digest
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

// A pending call can be consumed on the next turn. Prefer it over an item
// reference when the shared receipt budget is full. Untracked IDs never
// authorize a lookup, and full replay can reconstruct same-batch pairs.
func (p *codexPrefix) remember(id string, call bool) bool {
	if id == "" {
		return false
	}
	dst := &p.Items
	if call {
		dst = &p.Calls
	}
	key := codexDigest(id)
	if (*dst)[key] {
		return true
	}
	if len(p.Calls)+len(p.Items) >= maxCodexDependencyIDs {
		p.Overflow = true
		if !call || len(p.Items) == 0 {
			return false
		}
		for item := range p.Items {
			delete(p.Items, item)
			break
		}
	}
	if *dst == nil {
		*dst = make(map[string]bool)
	}
	(*dst)[key] = true
	return true
}
func (p *codexPrefix) appendItems(items []json.RawMessage, live bool) error {
	return p.recordItems(items, live, false)
}

// Legacy local shell calls can identify the call by item ID when call_id is null.
func codexReplayCallID(typ string, item gjson.Result) string {
	call := item.Get("call_id")
	if typ == "local_shell_call" && call.Type == gjson.Null {
		return item.Get("id").Str
	}
	return call.String()
}

func (p *codexPrefix) recordItems(items []json.RawMessage, live, projectOutput bool) error {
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
			call = codexReplayCallID(typ, v)
			if !p.remember(call, true) && call != "" {
				overflowCalls[call] = true
			}
		}
		if typ != "item_reference" {
			p.remember(id, false)
		}
		// OAuth store=false replays reasoning by encrypted content. The
		// client proof still binds the original ID, as does Items above.
		if projectOutput && typ == "reasoning" {
			var reasoning map[string]any
			if err := decodeOpenAIJSONUseNumber(item, &reasoning); err != nil {
				return err
			}
			replay := codexReasoningReplayItem(reasoning)
			var err error
			item, err = json.Marshal(replay)
			if err != nil {
				return err
			}
		}
		if err := p.append(item); err != nil {
			return err
		}
	}
	return nil
}
func codexMatchesPrefix(items []json.RawMessage, p codexPrefix) bool {
	return !p.Incomplete && p.matches(items)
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
	clientBody, _, err := normalizeOpenAIWSCodexStringInput(t.inputBody)
	if err != nil {
		return nil, err
	}
	clientItems, _, err := openAIWSExtractNormalizedInputSequence(clientBody)
	if err != nil {
		return nil, err
	}
	rec.ClientHistory = &codexHistoryDigest{}
	if target != nil {
		wireFull := codexMatchesPrefix(items, target.History)
		full := wireFull // Receipts issued before client-side proofs use the wire contract.
		wirePrefixCount := target.History.Count
		if target.ClientHistory != nil {
			full = !target.History.Incomplete && target.ClientHistory.matches(clientItems)

		}
		shorten := full && wireFull && !t.recordedToolCalls && target.Options == rec.Options
		if shorten && live && target.History.Overflow {
			// A full client replay can carry pairs that were too numerous to
			// retain. Use the delta while its dependencies are still provable.
			proof := codexClonePrefix(target.History)
			shorten = proof.appendItems(items[wirePrefixCount:], true) == nil
		}
		switch {
		case live && (shorten || (t.previous != "" && !full)):
			if shorten {
				items = items[wirePrefixCount:]
				body, err = sjson.SetBytes(body, "input", items)
			}
			rec.History = codexClonePrefix(target.History)
			if target.ClientHistory != nil {
				*rec.ClientHistory = *target.ClientHistory
				if full {
					clientItems = clientItems[target.ClientHistory.Count:]
				}
			} else if !full {
				// A legacy delta cannot prove an unseen client prefix.
				rec.ClientHistory = nil
			}
			rec.Parent = codexDigest(id)
			if err == nil {
				body, err = sjson.SetBytes(body, "previous_response_id", id)
			}
		case t.previous != "" && !full:
			return nil, rejectCodexContinuation(ctx, errCodexExpired, "parent_replay_prefix_mismatch")
		case t.previous != "":
			rec.Parent = codexDigest(id)
			body, err = sjson.DeleteBytes(body, "previous_response_id")
		}
	}
	if err != nil {
		return nil, err
	}
	// A transport transform cannot introduce a parent that was never authorized.
	if wireParent := gjson.GetBytes(body, "previous_response_id").String(); wireParent != "" && (target == nil || wireParent != id || !live) {
		return nil, errCodexHidden
	}
	usingLiveParent := live && gjson.GetBytes(body, "previous_response_id").String() != ""
	if !usingLiveParent && t.inputDependency != "" {
		return nil, rejectCodexContinuation(ctx, errCodexExpired, "cold_input_dependency")
	}
	if err = rec.History.appendItems(items, usingLiveParent); err != nil {
		if err == errCodexExpired {
			return nil, rejectCodexContinuation(ctx, errCodexExpired, "unresolved_wire_item")
		}
		return nil, err
	}
	if rec.ClientHistory != nil {
		for _, item := range clientItems {
			if err := rec.ClientHistory.append(item); err != nil {
				return nil, err
			}
		}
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
	egress := codexEgressForAccount(account)
	rec.Egress = &egress
	t.stampTurnState(&rec)
	rec.History = codexClonePrefix(rec.History)
	if err := rec.History.recordItems(output, true, rec.ClientHistory != nil); err != nil {
		return err
	}
	if rec.ClientHistory != nil {
		history := *rec.ClientHistory
		reverseNames := codexToolNameReverseFromContext(c)
		for _, item := range output {
			if len(reverseNames) > 0 && gjson.GetBytes(item, "type").Str == "function_call" {
				if original, ok := reverseNames[gjson.GetBytes(item, "name").Str]; ok {
					var err error
					item, err = sjson.SetBytes(item, "name", original)
					if err != nil {
						return err
					}
				}
			}
			if err := history.append(item); err != nil {
				return err
			}
		}
		rec.ClientHistory = &history
	}
	t.inputBody = nil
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
		routeCtx, cancel := context.WithTimeout(ctx, openAIWSStateStoreRedisTimeout)
		defer cancel()
		s.bindOpenAIResponseRouting(routeCtx, c, account, id, egress.Pool, connID)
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
