package service

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/google/uuid"
)

// A missing owner is not evidence that a previous business request completed.
// Only a native success revision allows a future move to another account.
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

func (r OpenAIWSSessionRoute) confirmed() bool {
	return r.bindingID() != "" && strings.HasPrefix(r.Revision, "native/"+r.bindingID()+"/")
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
	prefix := mode + "/" + g.target + "/"
	next := g.current
	if next.Owner != "" && (g.migrating || !strings.HasPrefix(next.Owner, prefix)) {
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
		next.Revision = "unconfirmed/" + g.target + "/" + uuid.NewString()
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
	next.Revision = "native/" + next.bindingID() + "/" + uuid.NewString()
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

// beforeWrite assigns a fresh nonce to every business write. Retain that
// nonce only for its confirmed tool batch. The full revision still changes
// atomically. Old writers using an unrelated completion UUID cannot match.
func (r OpenAIWSSessionRoute) nativeWriteNonce(turnDigest string) string {
	parts := strings.Split(r.Revision, "/")
	if len(parts) != 5 || parts[0] != "unconfirmed" || r.bindingID() == "" || parts[1] != r.bindingID() ||
		parts[3] != "turn" || parts[4] != turnDigest || len(parts[2]) != 36 || uuid.Validate(parts[2]) != nil ||
		!strings.HasPrefix(r.Owner, "native/"+r.bindingID()+"/") {
		return ""
	}
	return parts[2]
}

func (g *openAIWSRouteGuard) complete(ctx context.Context, conn, state, toolBatch string) error {
	next := g.current
	next.AccountID, next.RouteID, _ = parseStableAccountEgressBindingID(g.target)
	// A legacy writer may have reused the same numeric route during rollout.
	// Keep local hints, but never certify that history for another account.
	if g.compat {
		next.Revision = "compat/" + g.target + "/" + uuid.NewString()
	} else {
		next.Revision = "native/" + g.target + "/" + uuid.NewString()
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
	keys := openAIWSRouteKeys(key.sessionHash)
	keys.OwnerWindow = openAIWSSessionPreemptCacheHash(key.apiKeyID, key.sessionHash)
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
