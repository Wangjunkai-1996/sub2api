package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/tidwall/gjson"
	"go.uber.org/zap"
)

type codexStateCache interface {
	ReadCodexState(context.Context, string) (string, error)
	CommitCodexState(context.Context, string, string, string, string, string, time.Duration) error
	CodexHTTPFallback(context.Context, string, bool, time.Duration) (bool, error)
}

type CodexSessionError struct {
	Status        int
	Code, Message string
}

func (e *CodexSessionError) Error() string { return e.Message }

var (
	errCodexState   = &CodexSessionError{http.StatusServiceUnavailable, "session_state_unavailable", "Conversation session state is temporarily unavailable"}
	errCodexHidden  = &CodexSessionError{http.StatusBadRequest, "invalid_request_error", "previous_response_id is not available for this user"}
	errCodexExpired = &CodexSessionError{http.StatusConflict, "conversation_session_expired", OpenAIConversationSessionExpiredClientMessage}
)

// Keep the public continuation error stable and record only the rejecting branch.
func rejectCodexContinuation(ctx context.Context, cause *CodexSessionError, reason string) error {
	logger.FromContext(ctx).Info("openai.codex_oauth.continuation_rejected",
		zap.String("code", cause.Code), zap.String("reason", reason))
	return cause
}

// Both fields come from the account actually admitted for the completed turn.
// A non-nil empty value represents ordinary account-only routing. Older receipts
// lack this field and use the original durable routing markers.
type codexReceiptEgress struct {
	Pool   string `json:"pool,omitempty"`
	Legacy string `json:"legacy,omitempty"`
}

func codexEgressForAccount(a *Account) codexReceiptEgress {
	if a.SelectedEgress != nil {
		return codexReceiptEgress{Pool: a.SelectedEgress.BindingID}
	}
	if a.LegacyEgressAdmission != nil {
		return codexReceiptEgress{Legacy: a.LegacyEgressAdmission.BindingID}
	}
	return codexReceiptEgress{}
}

type codexReceipt struct {
	Egress         *codexReceiptEgress `json:"egress,omitempty"`
	AccountType    string              `json:"account_type,omitempty"`
	TurnStateProof string              `json:"turn_state_proof,omitempty"`
	Owner          string              `json:"owner"`
	Session        string              `json:"session,omitempty"`
	Parent         string              `json:"parent,omitempty"`
	Account        int64               `json:"account"`
	Route          string              `json:"route"`
	Transport      string              `json:"transport"`
	Options        string              `json:"options"`
	History        codexPrefix         `json:"history"`
	ClientHistory  *codexHistoryDigest `json:"client_history,omitempty"`
}

// Only the authenticated downstream socket can see its anonymous receipt.
type codexClientSocket struct {
	nonce        string
	head         atomic.Pointer[codexSocketReceipt]
	httpFallback atomic.Bool
}

type codexSocketReceipt struct {
	id      string
	receipt *codexReceipt
	expires time.Time
}

func (s *codexClientSocket) lookup(id string) (*codexReceipt, bool) {
	if s == nil || id == "" {
		return nil, false
	}
	head := s.head.Load()
	if head == nil || head.id != id || !time.Now().Before(head.expires) {
		return nil, false
	}
	return head.receipt, true
}
func (s *codexClientSocket) publish(id string, receipt *codexReceipt, ttl time.Duration) {
	s.head.Store(&codexSocketReceipt{id: id, receipt: receipt, expires: time.Now().Add(ttl)})
}

type codexTurn struct {
	apiKeyParent                                           *codexReceipt
	ownershipOnly                                          bool
	inputBody                                              []byte
	turnID, observedRoute, observedState, acceptedEcho     string
	group                                                  int64
	owner                                                  string
	direct, registered, isolate                            bool
	unresolvedInput, legacySocketParent, recordedToolCalls bool
	session, scope, previous, head                         string
	socket                                                 *codexClientSocket
	physical                                               *openAIWSConn
	parent                                                 *codexReceipt
	receipt                                                *codexReceipt
	httpFallback                                           bool
}

func (t *codexTurn) signedSharedRelay() bool {
	return t != nil && t.registered && t.owner != ""
}

const codexTurnKey = "openai_codex_oauth_turn"

func currentCodexTurn(c *gin.Context) *codexTurn {
	if c == nil {
		return nil
	}
	raw, _ := c.Get(codexTurnKey)
	t, _ := raw.(*codexTurn)
	return t
}

func codexDigest(fields ...string) string {
	data, _ := json.Marshal(fields)
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func (t *codexTurn) nodeKey(id string) string {
	return "response:" + codexDigest(strconv.FormatInt(t.group, 10), id)
}
func (s *OpenAIGatewayService) codexState() codexStateCache {
	if s == nil {
		return nil
	}
	store, _ := s.cache.(codexStateCache)
	return store
}
func (s *OpenAIGatewayService) codexPrincipal(ctx context.Context, key *APIKey, userID, group int64) (owner string, direct, registered bool) {
	if s == nil || s.cfg == nil || key == nil || key.ID <= 0 || userID <= 0 {
		return "", false, false
	}
	cfg := s.cfg.Gateway.NewAPIAttribution
	uid, _ := ctx.Value(ctxkey.NewAPIUserID).(int64)
	origin, _ := ctx.Value(ctxkey.NewAPIOrigin).(string)
	groupKey := strconv.FormatInt(group, 10)
	sharedUser := false
	for _, relay := range cfg.SharedRelays {
		sharedUser = sharedUser || relay.UserID == userID
		if !slices.Contains(relay.APIKeyIDs, key.ID) {
			continue
		}
		if relay.UserID == userID && uid > 0 && relay.Origin == origin {
			return codexDigest("relay", groupKey, relay.Namespace, strconv.FormatInt(uid, 10)), false, true
		}
		return "", false, true
	}
	// Legacy relay keys can use legacy account paths, but cannot claim direct ownership.
	if sharedUser || uid > 0 || origin != "" {
		return "", false, false
	}
	if slices.Contains(cfg.DirectGroupIDs, group) {
		return codexDigest("direct", groupKey, strconv.FormatInt(userID, 10)), true, false
	}
	return "", false, false
}

func (s *OpenAIGatewayService) readCodexReceipt(ctx context.Context, t *codexTurn, id string) (*codexReceipt, error) {
	if id == "" {
		return nil, nil
	}
	if local, ok := t.socket.lookup(id); t.owner == "" && ok {
		return local, nil
	}
	store := s.codexState()
	if store == nil {
		return nil, errCodexState
	}
	raw, err := store.ReadCodexState(ctx, t.nodeKey(id))
	if err != nil {
		return nil, errCodexState
	}
	if raw == "" {
		return nil, nil
	}
	var node codexReceipt
	if json.Unmarshal([]byte(raw), &node) != nil || node.Owner == "" || node.Account <= 0 {
		return nil, errCodexState
	}
	if t.owner == "" || node.Owner != t.owner {
		return nil, rejectCodexContinuation(ctx, errCodexHidden, "receipt_owner_mismatch")
	}
	return &node, nil
}

// BeginCodexOAuthTurn resolves the caller before any account or physical socket is
// selected. Legacy responses with no new receipt retain their old account-type gates.
func (s *OpenAIGatewayService) BeginCodexOAuthTurn(ctx context.Context, c *gin.Context, key *APIKey, userID int64, body []byte, inboundWS bool) error {
	return s.beginCodexOAuthTurn(ctx, c, key, userID, body, inboundWS, false)
}

// BeginSharedResponsesOwnership applies the same receipt checks to alternate
// Responses paths, while their existing transport policy remains in effect.
func (s *OpenAIGatewayService) BeginSharedResponsesOwnership(ctx context.Context, c *gin.Context, key *APIKey, userID int64, body []byte) error {
	return s.beginCodexOAuthTurn(ctx, c, key, userID, body, false, true)
}

func (s *OpenAIGatewayService) beginCodexOAuthTurn(ctx context.Context, c *gin.Context, key *APIKey, userID int64, body []byte, inboundWS, ownershipOnly bool) error {
	if c == nil || key == nil {
		return errCodexHidden
	}
	t := &codexTurn{inputBody: body}
	if key.GroupID != nil {
		t.group = *key.GroupID
	}
	t.owner, t.direct, t.registered = s.codexPrincipal(ctx, key, userID, t.group)
	if ownershipOnly && !t.registered {
		return nil
	}
	t.ownershipOnly = ownershipOnly
	t.turnID = codexLogicalTurnID(c, body, inboundWS && currentCodexTurn(c) != nil)
	nonce := uuid.NewString()
	if inboundWS {
		if old := currentCodexTurn(c); old != nil {
			t.socket = old.socket
		}
		if t.socket == nil {
			t.socket = &codexClientSocket{nonce: nonce}
		}
		nonce = t.socket.nonce
	}
	// No caller-supplied cache key or content hash can enter an ownership boundary.
	thread := resolveOpenAIWSClientThreadID(c, body)
	hint := thread
	if hint == "" {
		hint = explicitOpenAIHeaderSessionID(c)
	}
	lane := resolveOpenAIWSExecutionLane(c, body)
	if t.owner != "" && hint != "" {
		t.session = codexDigest(t.owner, hint, lane)
	}
	t.scope = t.session
	if t.scope == "" {
		t.scope = codexDigest("private", nonce, lane)
	}
	t.previous = strings.TrimSpace(gjson.GetBytes(body, "previous_response_id").String())
	t.unresolvedInput = codexInputNeedsPriorState(body)
	// OAuth wire normalization later strips this field. Remember the presence
	// of a tool observation so implicit shortening still sees the raw input.
	input := parseRawJSONView(body).Get("input")
	if input.IsArray() {
		input.ForEach(func(_, item gjson.Result) bool {
			t.recordedToolCalls = codexHasRecordedToolCalls(item.Get(codexInternalItemMetadata))
			return !t.recordedToolCalls
		})
	}
	c.Set(codexTurnKey, t)
	if t.previous == "" {
		return nil
	}
	local, known := t.socket.lookup(t.previous)
	if known && local == nil {
		t.legacySocketParent = true
		return nil
	}
	if t.owner == "" && t.registered && !known {
		return rejectCodexContinuation(ctx, errCodexHidden, "relay_parent_unverified")
	}
	// Production always supplies the Redis adapter. Older isolated callers with
	// no Codex setting or registered relay retain legacy-only authorization.
	if s.codexState() == nil && !t.registered && !CodexOAuthUpstreamEnabled(ctx) {
		return nil
	}
	node, err := s.readCodexReceipt(ctx, t, t.previous)
	if err != nil {
		return err
	}
	if node == nil {
		if t.registered {
			return rejectCodexContinuation(ctx, errCodexHidden, "missing_parent_receipt")
		}
		return nil
	}
	switch node.AccountType {
	case AccountTypeAPIKey:
		t.apiKeyParent = node
		return nil
	case "", AccountTypeOAuth: // Original OAuth receipts omitted the account type.
		t.parent = node
	default:
		return rejectCodexContinuation(ctx, errCodexHidden, "unsupported_parent_receipt")
	}
	if !CodexOAuthUpstreamEnabled(ctx) {
		if CodexOAuthUpstreamSettingUnavailable(ctx) {
			return errCodexState
		}
		return errCodexExpired
	}
	if t.session == "" && node.Session != "" {
		t.session = node.Session
		t.scope = node.Session
	}
	return nil
}

// Shared API-key continuations keep the provider's raw routing ID. The
// signed user's receipt authorizes only the API-key account that issued it.
func OpenAIResponseParentAuthorized(c *gin.Context) bool {
	t := currentCodexTurn(c)
	return t != nil && (t.parent != nil || t.apiKeyParent != nil)
}

func CodexOAuthParentAuthorized(c *gin.Context) bool {
	t := currentCodexTurn(c)
	return t != nil && t.parent != nil
}
func codexOAuthSessionScope(c *gin.Context, fallback string) string {
	if t := currentCodexTurn(c); t != nil {
		return t.scope
	}
	return fallback
}

// Unrecognized parents never gain access through a legacy sticky account lookup.
func (s *OpenAIGatewayService) CheckCodexOAuthSelected(ctx context.Context, c *gin.Context, account *Account) error {
	t := currentCodexTurn(c)
	if t == nil || account == nil {
		return nil
	}
	if t.apiKeyParent != nil && (!account.IsOpenAIApiKey() || account.ID != t.apiKeyParent.Account) {
		return errCodexExpired
	}
	parent := t.parent
	if t.apiKeyParent != nil {
		parent = t.apiKeyParent
	}
	if parent != nil && parent.Egress != nil && *parent.Egress != codexEgressForAccount(account) {
		return rejectCodexContinuation(ctx, errCodexExpired, "parent_egress_changed")
	}
	if t.ownershipOnly {
		return nil
	}
	eligible := account.IsOpenAIOAuth() && s.CodexOAuthUpstreamEligible(ctx, account)
	t.isolate = account.IsOpenAIOAuth() && (eligible || t.registered || !t.direct)
	if account.IsOpenAIOAuth() && !t.direct && !t.legacySocketParent && t.parent == nil && (t.previous != "" || t.unresolvedInput) {
		reason := "unowned_input_dependency"
		if t.previous != "" {
			reason = "missing_parent_receipt"
		}
		return rejectCodexContinuation(ctx, errCodexHidden, reason)
	}
	if t.legacySocketParent && eligible {
		return errCodexExpired
	}
	if t.parent != nil && (!eligible || t.parent.Account != account.ID) {
		return rejectCodexContinuation(ctx, errCodexExpired, "parent_account_ineligible")
	}
	if t.previous != "" && t.parent == nil && eligible {
		return rejectCodexContinuation(ctx, errCodexHidden, "missing_parent_receipt")
	}
	return nil
}
func (s *OpenAIGatewayService) codexOAuthHTTPFallback(ctx context.Context, c *gin.Context, _ *Account) (bool, error) {
	t := currentCodexTurn(c)
	if t == nil {
		return false, nil
	}
	if t.httpFallback || (t.socket != nil && t.owner == "" && t.socket.httpFallback.Load()) {
		return true, nil
	}
	if t.owner == "" || t.session == "" {
		return false, nil
	}
	store := s.codexState()
	if store == nil {
		return false, errCodexState
	}
	ok, err := store.CodexHTTPFallback(ctx, "fallback:"+t.session, false, s.openAIWSSessionStickyTTL())
	if err != nil {
		if ctx.Err() != nil && errors.Is(err, ctx.Err()) {
			return false, ctx.Err()
		}
		return false, errCodexState
	}
	return ok, nil
}
func (s *OpenAIGatewayService) markCodexOAuthHTTPFallback(ctx context.Context, c *gin.Context, _ *Account) error {
	t := currentCodexTurn(c)
	if t == nil {
		return errCodexState
	}
	if t.owner != "" && t.session != "" {
		store := s.codexState()
		if store == nil {
			return errCodexState
		}
		if _, err := store.CodexHTTPFallback(ctx, "fallback:"+t.session, true, s.openAIWSSessionStickyTTL()); err != nil {
			return errCodexState
		}
	}
	t.httpFallback = true
	if t.socket != nil && t.owner == "" {
		t.socket.httpFallback.Store(true)
	}
	return nil
}

// CodexSessionErrorDetails lets both ingress protocols retain the same public error.
func CodexSessionErrorDetails(err error) (int, string, string, bool) {
	var stateErr *CodexSessionError
	if !errors.As(err, &stateErr) {
		return 0, "", "", false
	}
	return stateErr.Status, stateErr.Code, stateErr.Message, true
}

// Use the ownership-scoped session only for the OAuth state paths (or for a
// registered relay during preselection). Other protocol handlers retain their
// existing account-affinity keys.
func codexScopedSession(c *gin.Context) string {
	if t := currentCodexTurn(c); t != nil && !t.ownershipOnly && (t.registered || t.isolate) {
		return t.scope
	}
	return ""
}

func codexIdentityAPIKeyID(c *gin.Context) int64 {
	t := currentCodexTurn(c)
	if t == nil || !t.isolate {
		return getAPIKeyIDFromContext(c)
	}
	principal := t.owner
	if principal == "" {
		principal = t.scope
	}
	// Existing upstream namespace derivation takes an int64. Use 60 digest
	// bits for its cache namespace; authorization always uses the full digest.
	id, _ := strconv.ParseInt(principal[:15], 16, 64)
	return -id - 1
}

// Baseline OAuth sockets can prove only a response completed on this very socket.
// Do not mint a durable owner from a legacy account or a client-supplied ID.
func (s *OpenAIGatewayService) TrackLegacyCodexSocketCompletion(c *gin.Context, account *Account, result *OpenAIForwardResult, err error) {
	t := currentCodexTurn(c)
	if t == nil || t.socket == nil || !t.isolate || t.receipt != nil || account == nil || !account.IsOpenAIOAuth() || err != nil || result == nil || (result.UpstreamTerminalEvent != "response.completed" && result.UpstreamTerminalEvent != "response.done") || result.ResponseID == "" || len(result.ResponseID) > 512 {
		return
	}
	t.socket.publish(result.ResponseID, nil, s.openAIWSResponseStickyTTL())
}

func codexInputNeedsPriorState(body []byte) bool {
	input := parseRawJSONView(body).Get("input")
	if !input.IsArray() {
		return false
	}
	calls := map[string]bool{}
	unresolved := false
	input.ForEach(func(_, item gjson.Result) bool {
		typ, id := item.Get("type").String(), item.Get("call_id").String()
		switch {
		case typ == "item_reference":
			unresolved = true
		case isCodexToolCallOutputItemType(typ) && !isCodexStandaloneToolOutput(typ, item):
			if id == "" || !calls[id] {
				unresolved = true
			}
			delete(calls, id)
		case isCodexToolCallContextItemType(typ):
			if id != "" {
				calls[id] = true
			}
		}
		return !unresolved
	})
	return unresolved
}

func (t *codexTurn) routingID(id string) string {
	principal := t.owner
	if principal == "" && t.socket != nil {
		principal = t.socket.nonce
	}
	return "codex-route:" + codexDigest(principal, id)
}

// A legacy process sees neither an owner nor a raw account/egress binding for a
// new parent. New processes derive this lookup key only after checking ownership.
func CodexOAuthRoutingParent(c *gin.Context, id string) string {
	if parent, ok := verifiedCodexRoutingParent(c, id); ok {
		return parent.id
	}
	return id
}

type codexRoutingParentKey struct{}

type codexRoutingParent struct {
	id      string
	account int64
	group   int64
	apiKey  bool
	egress  *codexReceiptEgress
}

func verifiedCodexRoutingParent(c *gin.Context, id string) (codexRoutingParent, bool) {
	t := currentCodexTurn(c)
	if t == nil || id == "" || t.previous != id {
		return codexRoutingParent{}, false
	}
	if t.parent != nil {
		return codexRoutingParent{id: t.routingID(id), account: t.parent.Account, group: t.group, egress: t.parent.Egress}, true
	}
	if t.apiKeyParent != nil {
		return codexRoutingParent{id: id, account: t.apiKeyParent.Account, group: t.group, egress: t.apiKeyParent.Egress, apiKey: true}, true
	}
	return codexRoutingParent{}, false
}

// receiptRoute supplies the account and egress recorded together by the
// existing receipt CAS. Sticky caches may be absent on a different replica.
func receiptRoute(ctx context.Context, groupID int64, id string) (codexRoutingParent, bool) {
	if ctx == nil {
		return codexRoutingParent{}, false
	}
	p, ok := ctx.Value(codexRoutingParentKey{}).(codexRoutingParent)
	return p, ok && p.id == id && p.group == groupID && p.egress != nil
}

// CodexOAuthSelectionParent carries the verified receipt to account selection.
// The raw response ID by itself conveys no authority to use the OAuth route.
func CodexOAuthSelectionParent(ctx context.Context, c *gin.Context, id string) (context.Context, string) {
	if parent, ok := verifiedCodexRoutingParent(c, id); ok {
		return context.WithValue(ctx, codexRoutingParentKey{}, parent), parent.id
	}
	return ctx, id
}
