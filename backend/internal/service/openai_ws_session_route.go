package service

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/tidwall/gjson"
)

// A missing owner is not evidence that a previous business request completed.
// Only a confirmed Responses turn can authorize a move to another account.
const OpenAIWSRouteOwnerTTL = 20 * time.Second

var ErrOpenAIWSReconnectRejected = errors.New("websocket reconnect not admitted")

type OpenAIWSSessionRouteKeys struct {
	Account, Route, Revision, OwnerWindow string
}

type OpenAIWSSessionRoute struct {
	AccountID, RouteID int64
	Revision, Owner    string
}

func (r OpenAIWSSessionRoute) bindingID() string {
	if r.AccountID <= 0 || r.RouteID <= 0 {
		return ""
	}
	return StableAccountEgressBindingID(r.AccountID, r.RouteID)
}

func (r OpenAIWSSessionRoute) stateless() bool {
	return strings.HasPrefix(r.Revision, "responses/"+r.bindingID()+"/")
}

func (r OpenAIWSSessionRoute) confirmed() bool {
	binding := r.bindingID()
	return binding != "" && (strings.HasPrefix(r.Revision, "native/"+binding+"/") ||
		r.stateless())
}

// Keep a binding restriction across HTTP, native writes, late commits
// and duplicate stops. A nonce remains unique even when its policy changes.
func (r OpenAIWSSessionRoute) pinnedHistory() bool {
	return strings.Contains(r.Revision, "/v2:true:") || strings.Contains(r.Revision, "/pinned-")
}

func (r OpenAIWSSessionRoute) managedHistory() bool {
	return r.pinnedHistory() || strings.Contains(r.Revision, "/v2:") || strings.Contains(r.Revision, "~v2:")
}

// A client can replay the original transcript long after changing from
// HTTP to WS. Carry one immutable prefix proof, never a chain of receipts.
// It only authorizes the original cleanup. It cannot authorize migration.
func (r OpenAIWSSessionRoute) cleanupReceipt() string {
	version, _, _ := strings.Cut(r.Revision, "/tools/")
	if _, receipt, ok := strings.Cut(version, "~"); ok {
		receipt, _, _ = strings.Cut(receipt, "/")
		return receipt
	}
	if !r.stateless() {
		return ""
	}
	payload := version[strings.LastIndexByte(version, '/')+1:]
	parts := strings.SplitN(payload, ":", 6)
	if len(parts) == 6 && parts[0] == "v2" && (parts[2] != "0" || parts[4] != "0") {
		return payload
	}
	return ""
}

func (r OpenAIWSSessionRoute) nonce(pinned bool, kind string) string {
	id := kind + uuid.NewString()
	if pinned || r.pinnedHistory() {
		id = "pinned-" + id
	}
	if receipt := r.cleanupReceipt(); receipt != "" {
		id += "~" + receipt
	}
	return id
}

type OpenAIWSSessionRouteCache interface {
	OpenAIWSSessionPreemptionCache
	ReadOpenAIWSSessionRoute(context.Context, int64, OpenAIWSSessionRouteKeys) (OpenAIWSSessionRoute, error)
	CompareAndSwapOpenAIWSSessionRoute(context.Context, int64, OpenAIWSSessionRouteKeys, OpenAIWSSessionRoute, OpenAIWSSessionRoute, time.Duration) (bool, error)
}

func openAIWSRouteKeys(hash string) OpenAIWSSessionRouteKeys {
	return OpenAIWSSessionRouteKeys{
		Account:  openAIWSEgressCacheKey(openAIWSSessionEgressAccountCachePrefix, hash),
		Route:    openAIWSEgressCacheKey(openAIWSSessionEgressRouteCachePrefix, hash),
		Revision: openAIWSEgressCacheKey("openai:session:egress-version:", hash),
	}
}

// Bridge and legacy writers share the numeric keys but cannot certify a
// native completion. Keep invalidation conditional on the observed version.
func (s *defaultOpenAIWSStateStore) updateSharedSessionRoute(ctx context.Context, group int64, hash, target string, owner int64, ttl time.Duration) error {
	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	keys := openAIWSRouteKeys(hash)
	cur, err := s.routes.ReadOpenAIWSSessionRoute(cacheCtx, group, keys)
	if err != nil || (owner > 0 && cur.AccountID != owner) {
		return err
	}
	// Legacy affinity changes cannot invalidate a managed receipt, even
	// when the numeric target happens to match.
	if cur.managedHistory() || cur.pendingTurn() {
		return ErrOpenAIWSReconnectRejected
	}
	var next OpenAIWSSessionRoute
	if target != "" {
		if cur.Revision != "" && !strings.HasPrefix(cur.Revision, "legacy/") && cur.bindingID() != target {
			return ErrOpenAIWSReconnectRejected
		}
		a, r, ok := parseStableAccountEgressBindingID(target)
		if !ok {
			return ErrOpenAIWSReconnectRejected
		}
		next = OpenAIWSSessionRoute{AccountID: a, RouteID: r, Revision: "legacy/" + uuid.NewString()}
	}
	ok, err := s.routes.CompareAndSwapOpenAIWSSessionRoute(cacheCtx, group, keys, cur, next, ttl)
	if err == nil && !ok {
		return ErrOpenAIWSReconnectRejected
	}
	return err
}

type openAIWSRouteGuard struct {
	store     *defaultOpenAIWSStateStore
	key       openAIWSSessionPreemptKey
	keys      OpenAIWSSessionRouteKeys
	current   OpenAIWSSessionRoute
	target    string
	ttl       time.Duration
	migrating bool
	compat    bool
}

func (g *openAIWSRouteGuard) swap(ctx context.Context, next OpenAIWSSessionRoute) error {
	if ctx.Err() != nil || isOpenAIWSSessionPreempted(ctx) {
		return ErrOpenAIWSReconnectRejected
	}
	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	ok, err := g.store.routes.CompareAndSwapOpenAIWSSessionRoute(cacheCtx, g.key.groupID, g.keys, g.current, next, g.ttl)
	if err != nil {
		return err
	}
	if !ok {
		return ErrOpenAIWSReconnectRejected
	}
	g.current = next
	return nil
}

// The live target matters even before the first success. If B is moving
// away from A, neither an A reconnect nor a competing B may evict it.
func (g *openAIWSRouteGuard) claim(ctx context.Context, mode string) error {
	prefix := mode + "/"
	if g.target != "" {
		prefix += g.target + "/"
	}
	next := g.current
	if next.Owner != "" && (g.target == "" || g.migrating || !strings.HasPrefix(next.Owner, prefix)) {
		return ErrOpenAIWSReconnectRejected
	}
	if next.managedHistory() && (mode != "responses" && (mode != "native" || g.compat) ||
		next.pinnedHistory() && g.migrating) {
		return ErrOpenAIWSReconnectRejected
	}
	if mode == "strict" && next.confirmed() {
		next.Revision = "legacy/" + uuid.NewString()
	}
	next.Owner = prefix + uuid.NewString()
	return g.swap(ctx, next)
}

// Recheck ownership immediately before each write. A lost reply leaves the
// confirmed account usable, but no longer eligible for a cross-account move.
func (g *openAIWSRouteGuard) beforeWrite(ctx context.Context, warmup bool, turnID string) error {
	next := g.current
	if !warmup {
		// Without a prior success, record only the attempted target. Do not
		// publish the legacy account/route pair until the business reply.
		if next.AccountID == 0 {
			next.RouteID = 0
		}
		r := openAIWSReconnectFromContext(ctx)
		kind := ""
		if (r == nil || !r.legacyDispatch) && strings.HasPrefix(next.Owner, "responses/") && turnID != "" && !g.compat {
			kind = "http-"
			// AccountID and RouteID retain the last confirmed origin. Preserve
			// that fact only for a write to the very same native binding. Never
			// carry the old socket or reusable tool proof into an uncertain turn.
			if g.target != "" && next.bindingID() == g.target && (strings.HasPrefix(next.Revision, "native/"+g.target+"/") || next.dispatchMarker().nativeOrigin) {
				kind = "http-native-"
			}
		}
		pinned := r != nil && r.key == g.key && r.history.pinnedOnly && (r.post != nil || !r.legacyDispatch || r.observed.hasResponsesState())
		nonce := next.nonce(pinned, kind)
		next.Revision = "unconfirmed/" + g.target + "/" + nonce
		if turnID != "" && !g.compat {
			next.Revision += "/turn/" + openAIWSRouteTurnDigest(turnID)
		}
	}
	return g.swap(ctx, next)
}

func (g *openAIWSRouteGuard) localHints() (string, string) {
	if g.migrating || (!g.current.confirmed() && !strings.HasPrefix(g.current.Revision, "compat/"+g.target+"/")) {
		return "", ""
	}
	s := g.store
	key := openAIWSSessionTurnStateKey(g.key.groupID, g.key.sessionHash)
	s.sessionToConnMu.RLock()
	socket := s.sessionToConn[key]
	s.sessionToConnMu.RUnlock()
	s.sessionToTurnStateMu.RLock()
	turn := s.sessionToTurnState[key]
	s.sessionToTurnStateMu.RUnlock()
	now := time.Now()
	if socket.revision != g.current.Revision || !now.Before(socket.expiresAt) {
		return "", ""
	}
	if turn.revision != g.current.Revision || !now.Before(turn.expiresAt) {
		return socket.connID, ""
	}
	return socket.connID, turn.turnState
}

// A clean terminal with the entire duplicate command withheld leaves the
// previous account confirmed. Rotate its revision to discard stale socket hints.
func (g *openAIWSRouteGuard) retainPrevious(ctx context.Context, stoppedBatch string) error {
	if g.compat {
		return ErrOpenAIWSReconnectRejected
	}
	next := g.current
	next.Revision = "native/" + next.bindingID() + "/" + next.nonce(false, "")
	if stoppedBatch != "" {
		next.Revision += "/tools/stopped/" + stoppedBatch
	}
	return g.swap(ctx, next)
}

// A bridged response has no native socket or reusable native tool proof.
func (g *openAIWSRouteGuard) completeBridge(ctx context.Context) error {
	next := g.current
	next.AccountID, next.RouteID, _ = parseStableAccountEgressBindingID(g.target)
	next.Revision = "bridge/" + g.target + "/" + uuid.NewString()
	if err := g.swap(ctx, next); err != nil {
		return err
	}
	g.migrating = false
	return nil
}

// An outstanding turn is a write barrier even on older slots which did
// not identify the transport. Interrupted turns have their own admission.
func (r OpenAIWSSessionRoute) pendingTurn() bool {
	return strings.HasPrefix(r.Revision, "unconfirmed/") && strings.Contains(r.Revision, "/turn/")
}

func (r OpenAIWSSessionRoute) legacyVersion() (string, bool) {
	binding := r.bindingID()
	if binding != "" {
		for _, prefix := range []string{"legacy/", "bridge/" + binding + "/", "compat/" + binding + "/"} {
			if id, ok := strings.CutPrefix(r.Revision, prefix); ok {
				return id, true
			}
		}
	}
	return "", false
}

func (r OpenAIWSSessionRoute) idleLegacyBinding() bool {
	id, ok := r.legacyVersion()
	return ok && r.Owner == "" && len(id) == 36 && uuid.Validate(id) == nil
}

// A single parser for an outstanding write, shared by active-owner checks,
// late tool handoff and recovery after release. Legacy UUIDs require an
// active HTTP owner and cannot attribute a leftover marker to HTTP.
type openAIWSDispatchMarker struct {
	target, nonce, turn string
	http, nativeOrigin  bool
}

func (r OpenAIWSSessionRoute) dispatchMarker() (m openAIWSDispatchMarker) {
	if !strings.HasPrefix(r.Revision, "unconfirmed/") {
		return m
	}
	p := strings.Split(r.Revision, "/")
	if len(p) != 5 || p[3] != "turn" || len(p[4]) != 64 {
		return m
	}
	if _, err := hex.DecodeString(p[4]); err != nil {
		return m
	}
	id, _, _ := strings.Cut(strings.TrimPrefix(p[2], "pinned-"), "~")
	id, http := strings.CutPrefix(id, "http-")
	origin := false
	if http {
		id, origin = strings.CutPrefix(id, "native-")
	}
	if len(id) != 36 || uuid.Validate(id) != nil {
		return m
	}
	if p[1] == "" {
		if p[2] != id && p[2] != "http-"+id {
			return m
		}
	} else if _, _, ok := parseStableAccountEgressBindingID(p[1]); !ok || (origin && p[1] != r.bindingID()) {
		return m
	}
	return openAIWSDispatchMarker{target: p[1], nonce: id, turn: p[4], http: http, nativeOrigin: origin}
}

// beforeWrite assigns a fresh nonce to every business write. Retain that
// nonce only for its confirmed tool batch. The full revision still changes
// atomically. Old writers using an unrelated completion UUID cannot match.
func (r OpenAIWSSessionRoute) nativeWriteNonce(turnDigest string) string {
	parts := strings.Split(r.Revision, "/")
	if len(parts) != 5 || parts[0] != "unconfirmed" || r.bindingID() == "" || parts[1] != r.bindingID() ||
		parts[3] != "turn" || parts[4] != turnDigest ||
		!strings.HasPrefix(r.Owner, "native/"+r.bindingID()+"/") {
		return ""
	}
	// A late-join proof only verifies the current tool batch. A separate
	// protected prefix requires ordinary admission after the writer exits.
	nonce := strings.TrimPrefix(parts[2], "pinned-")
	if len(nonce) != 36 || uuid.Validate(nonce) != nil {
		return ""
	}
	return parts[2]
}

// An HTTP terminal can reach the client before the handler finishes.
// Preserve the per-dispatch nonce only in the matching tool receipt. Never
// use the owner itself as a nonce: one handler may attempt several writes.
func (r OpenAIWSSessionRoute) httpToolWrite(turnDigest string) (target, nonce string) {
	target, nonce = r.httpDispatch(turnDigest)
	if target == "" {
		// An unbound write cannot certify tool delivery or migration.
		return "", ""
	}
	return target, nonce
}

// Ordinary API-key writes use the same owner and nonce but do not have
// an OAuth egress binding. They prove only that a dispatch is in flight.
// An empty nonce always means that the marker could not be verified.
func (r OpenAIWSSessionRoute) httpDispatch(turnDigest string) (target, nonce string) {
	owner, ok := strings.CutPrefix(r.Owner, "responses/")
	m := r.dispatchMarker()
	if !ok || len(owner) != 36 || uuid.Validate(owner) != nil || m.nonce == "" || m.turn != turnDigest {
		return "", ""
	}
	return m.target, m.nonce
}

// Both transports publish through the same owner-checked commit. A
// stateless response has a verified input digest and no reusable socket.
func (g *openAIWSRouteGuard) commit(ctx context.Context, toolBatch, inputDigest string) error {
	next := g.current
	next.AccountID, next.RouteID, _ = parseStableAccountEgressBindingID(g.target)
	// A legacy writer may have reused the same numeric route during rollout.
	// Keep local hints, but never certify that history for another account.
	if g.compat {
		next.Revision = "compat/" + g.target + "/" + uuid.NewString()
	} else if inputDigest != "" {
		turn, _, _ := strings.Cut(toolBatch, "/")
		target, nonce := g.current.httpToolWrite(turn)
		if nonce == "" || target != g.target {
			nonce = uuid.NewString()
		}
		next.Revision = "responses/" + g.target + "/" + nonce + "/" + inputDigest
	} else {
		next.Revision = "native/" + g.target + "/" + next.nonce(false, "")
	}
	if !g.compat && toolBatch != "" {
		digest, _, _ := strings.Cut(toolBatch, "/")
		if nonce := g.current.nativeWriteNonce(digest); nonce != "" && !g.migrating && g.current.bindingID() == g.target {
			next.Revision = "native/" + g.target + "/" + nonce
		}
		next.Revision += "/tools/" + toolBatch
	}
	if err := g.swap(ctx, next); err != nil {
		return err
	}
	g.migrating = false
	return nil
}

func (g *openAIWSRouteGuard) complete(ctx context.Context, conn, state, toolBatch string) error {
	if err := g.commit(ctx, toolBatch, ""); err != nil {
		return err
	}
	next := g.current
	s := g.store
	s.maybeCleanup()
	key := openAIWSSessionTurnStateKey(g.key.groupID, g.key.sessionHash)
	expiry := time.Now().Add(g.ttl)
	s.sessionToConnMu.Lock()
	ensureBindingCapacity(s.sessionToConn, key, openAIWSStateStoreMaxEntriesPerMap)
	s.sessionToConn[key] = openAIWSSessionConnBinding{connID: conn, revision: next.Revision, expiresAt: expiry}
	s.sessionToConnMu.Unlock()
	s.sessionToTurnStateMu.Lock()
	ensureBindingCapacity(s.sessionToTurnState, key, openAIWSStateStoreMaxEntriesPerMap)
	s.sessionToTurnState[key] = openAIWSTurnStateBinding{accountID: next.AccountID, turnState: state, revision: next.Revision, expiresAt: expiry}
	s.sessionToTurnStateMu.Unlock()
	return nil
}

// Unversioned stores and clients without a thread keep the existing strict fence.
func (s *OpenAIGatewayService) nativeReconnectStore(account *Account, group, apiKey int64, thread string) *defaultOpenAIWSStateStore {
	if s == nil || s.cfg == nil || group <= 0 || apiKey <= 0 || thread == "" ||
		account.Platform != PlatformOpenAI {
		return nil
	}
	store, ok := s.getOpenAIWSStateStore().(*defaultOpenAIWSStateStore)
	if !ok || store.routes == nil {
		return nil
	}
	return store
}

func (s *OpenAIGatewayService) readNativeWSRoute(ctx context.Context, store *defaultOpenAIWSStateStore, key openAIWSSessionPreemptKey, target string) (*openAIWSRouteGuard, error) {
	keys := key.routeKeys()
	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	cur, err := store.routes.ReadOpenAIWSSessionRoute(cacheCtx, key.groupID, keys)
	if err != nil {
		return nil, err
	}
	if cur.bindingID() == "" && cur.Revision != "" && !strings.HasPrefix(cur.Revision, "unconfirmed/"+target+"/") {
		return nil, ErrOpenAIWSReconnectRejected
	}
	compat := s.cfg != nil && !s.cfg.Gateway.OpenAIWS.NativeReconnectEnabled
	migrating := cur.bindingID() != "" && cur.bindingID() != target
	if compat && migrating {
		return nil, ErrOpenAIWSReconnectRejected
	}
	return &openAIWSRouteGuard{
		store: store, key: key, keys: keys, target: target, current: cur, ttl: s.openAIWSSessionStickyTTL(),
		migrating: migrating, compat: compat,
	}, nil
}

// Only a full transcript replays the old prefix. A parent delta has
// no such prefix and is handled by the existing socket affinity checks.
func (g *openAIWSRouteGuard) cleanReplay(payload *[]byte, raw []byte) bool {
	receipt := g.current.cleanupReceipt()
	if receipt == "" || gjson.GetBytes(raw, "generate").Type == gjson.False || independentResponsesQuestion(raw) {
		return true
	}
	var h responsesHistory
	if !h.match(g.key.sessionHash, raw, receipt, -1) {
		return gjson.GetBytes(raw, "previous_response_id").Str != "" &&
			!gjson.GetBytes(raw, `input.#(type=="reasoning")`).Exists()
	}
	if parseRawJSONView(raw).Get("input").Raw != parseRawJSONView(*payload).Get("input").Raw {
		return false
	}
	*payload = h.body(*payload, false)
	return *payload != nil
}
