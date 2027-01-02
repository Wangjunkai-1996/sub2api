package service

import (
	"context"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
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

func (g *openAIWSRouteGuard) claim(ctx context.Context) error {
	next := g.current
	if next.Owner != "" {
		return ErrOpenAIWSReconnectRejected
	}
	next.Owner = "responses/" + uuid.NewString()
	return g.swap(ctx, next)
}

// Recheck ownership immediately before each write. A lost reply leaves the
// confirmed account usable, but no longer eligible for a cross-account move.
func (g *openAIWSRouteGuard) beforeWrite(ctx context.Context, turnID string) error {
	next := g.current
	// Without a prior success, record only the attempted target. Do not
	// publish the legacy account/route pair until the business reply.
	if next.AccountID == 0 {
		next.RouteID = 0
	}
	r := openAIHTTPRoute(ctx)
	kind := ""
	if (r == nil || !r.legacyDispatch) && strings.HasPrefix(next.Owner, "responses/") && turnID != "" {
		kind = "http-"
		// AccountID and RouteID retain the last confirmed origin. Preserve
		// that fact only for a write to the very same native binding. Never
		// carry the old socket or reusable tool proof into an uncertain turn.
		if g.target != "" && next.bindingID() == g.target && (strings.HasPrefix(next.Revision, "native/"+g.target+"/") || next.dispatchMarker().nativeOrigin) {
			kind = "http-native-"
		}
	}
	pinned := r != nil && r.key == g.key && r.history.pinnedOnly
	nonce := next.nonce(pinned, kind)
	next.Revision = "unconfirmed/" + g.target + "/" + nonce
	if turnID != "" {
		next.Revision += "/turn/" + openAIWSRouteTurnDigest(turnID)
	}
	return g.swap(ctx, next)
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

// A
// stateless response has a verified input digest and no reusable socket.
func (g *openAIWSRouteGuard) commit(ctx context.Context, toolBatch, inputDigest string) error {
	next := g.current
	next.AccountID, next.RouteID, _ = parseStableAccountEgressBindingID(g.target)
	if inputDigest != "" {
		turn, _, _ := strings.Cut(toolBatch, "/")
		target, nonce := g.current.httpToolWrite(turn)
		if nonce == "" || target != g.target {
			nonce = uuid.NewString()
		}
		next.Revision = "responses/" + g.target + "/" + nonce + "/" + inputDigest
	} else {
		next.Revision = "native/" + g.target + "/" + next.nonce(false, "")
	}
	if toolBatch != "" {
		next.Revision += "/tools/" + toolBatch
	}
	if err := g.swap(ctx, next); err != nil {
		return err
	}
	g.migrating = false
	return nil
}
