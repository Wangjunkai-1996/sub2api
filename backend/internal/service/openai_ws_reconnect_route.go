package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

const openAIWSReconnectWait = 2 * time.Second

type openAIWSReconnectRouteKey struct{}

// Keep the observed revision until proxy admission. A scheduler preference
// (including a shared parent session) is never a completion certificate.
type openAIWSReconnectRoute struct {
	key         openAIWSSessionPreemptKey
	store       *defaultOpenAIWSStateStore
	observed    OpenAIWSSessionRoute
	pin         OpenAIWSSessionRoute
	sessionOnly bool
	canMove     bool
	freshTurn   bool
}

func openAIWSReconnectFromContext(ctx context.Context) *openAIWSReconnectRoute {
	if ctx == nil {
		return nil
	}
	route, _ := ctx.Value(openAIWSReconnectRouteKey{}).(*openAIWSReconnectRoute)
	return route
}

func pinnedOpenAIWSReconnect(ctx context.Context) *openAIWSReconnectRoute {
	route := openAIWSReconnectFromContext(ctx)
	if route == nil || route.pin.AccountID == 0 || RequiredAccountEgressBindingFromContext(ctx) != route.pin.bindingID() {
		return nil
	}
	return route
}

func (s *defaultOpenAIWSStateStore) readReconnectRoute(ctx context.Context, key openAIWSSessionPreemptKey) (OpenAIWSSessionRoute, error) {
	keys := openAIWSRouteKeys(key.sessionHash)
	keys.OwnerWindow = openAIWSSessionPreemptCacheHash(key.apiKeyID, key.sessionHash)
	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	return s.routes.ReadOpenAIWSSessionRoute(cacheCtx, key.groupID, keys)
}

func openAIWSRouteTurnDigest(id string) string {
	digest := sha256.Sum256([]byte(id))
	return hex.EncodeToString(digest[:])
}

// An interrupted generation must not lock a thread until route expiry.
// A distinct task with independent input may open a clean socket on the
// exact attempted binding. No migration, old socket or turn state is safe.
func (r *openAIWSReconnectRoute) admitFreshTurn(c *gin.Context, frame []byte, thread string) bool {
	cur := r.observed
	if cur.Owner != "" || !openAIWSReconnectThreadMatches(c, frame, thread) ||
		gjson.GetBytes(frame, "generate").Type == gjson.False || gjson.GetBytes(frame, "store").Type != gjson.False {
		return false
	}
	turn := openAIWSReconnectTurnID(frame)
	parts := strings.Split(cur.Revision, "/")
	if turn == "" || len(parts) != 5 || parts[2] == "" || parts[3] != "turn" ||
		len(parts[4]) != 2*sha256.Size || openAIWSRouteTurnDigest(turn) == parts[4] {
		return false
	}
	if _, err := hex.DecodeString(parts[4]); err != nil {
		return false
	}
	account, route, ok := parseStableAccountEgressBindingID(parts[1])
	if !ok || (cur.bindingID() != "" && cur.bindingID() != parts[1]) || !openAIWSIndependentFrame(frame, "", "") {
		return false
	}
	r.pin = OpenAIWSSessionRoute{AccountID: account, RouteID: route}
	r.freshTurn = true
	return true
}

// WithOpenAIWSReconnectRoute runs only on an original WS admission without a
// response ID. It does not use content hashes or the handler's fallback seed.
func (s *OpenAIGatewayService) WithOpenAIWSReconnectRoute(ctx context.Context, c *gin.Context, frame []byte) (context.Context, error) {
	if s == nil || s.cfg == nil || !s.cfg.Gateway.OpenAIWS.NativeReconnectEnabled ||
		gjson.GetBytes(frame, "previous_response_id").String() != "" {
		return ctx, nil
	}
	apiKey := getAPIKeyIDFromContext(c)
	scope, thread := resolveOpenAIWSExecutionScope(c, frame, apiKey)
	key, ok := newOpenAIWSSessionPreemptKey(getOpenAIGroupIDFromContext(c), apiKey, scope)
	if !ok || (thread == "" && explicitOpenAIHeaderSessionID(c) == "") {
		return ctx, nil
	}
	store, ok := s.getOpenAIWSStateStore().(*defaultOpenAIWSStateStore)
	if !ok || store.routes == nil {
		return ctx, nil
	}
	current, err := store.readReconnectRoute(ctx, key)
	if err != nil {
		return ctx, err
	}
	route := &openAIWSReconnectRoute{key: key, store: store, observed: current, pin: current, sessionOnly: thread == ""}
	if current == (OpenAIWSSessionRoute{}) {
		// Old shared relay keys can only suggest a network path. Do not
		// import another user's socket, turn state, revision or owner.
		if base, _ := openAIWSBaseExecutionScope(c, frame, apiKey); base != scope {
			oldKey := key
			oldKey.sessionHash = base
			old, err := store.readReconnectRoute(ctx, oldKey)
			if err != nil {
				return ctx, err
			}
			if old.Owner != "" || strings.HasPrefix(old.Revision, "unconfirmed/") {
				return ctx, ErrOpenAIWSReconnectRejected
			}
			route.pin = OpenAIWSSessionRoute{AccountID: old.AccountID, RouteID: old.RouteID}
		}
	}
	if (route.pin.RouteID != 0 && route.pin.bindingID() == "") ||
		(strings.HasPrefix(current.Revision, "unconfirmed/") && !route.admitFreshTurn(c, frame, thread)) {
		logOpenAIWSModeInfo("ingress_ws_reconnect outcome=unconfirmed")
		return ctx, ErrOpenAIWSReconnectRejected
	}
	if current.Owner != "" {
		// An occupied route is never eligible for migration. Only a known
		// idle reader on this process can be asked to leave its slot.
		if !current.confirmed() || !openAIWSReconnectThreadMatches(c, frame, thread) {
			return ctx, ErrOpenAIWSReconnectRejected
		}
		if _, idle := store.idleReaders.Load(openAIWSIdleReader{key, current}); !idle {
			return ctx, ErrOpenAIWSReconnectRejected
		}
	} else if current.confirmed() && openAIWSReconnectThreadMatches(c, frame, thread) {
		_, batch, _ := strings.Cut(current.Revision, "/tools/")
		route.canMove = openAIWSIndependentFrame(frame, "", batch)
	}
	return context.WithValue(ctx, openAIWSReconnectRouteKey{}, route), nil
}

// Only publish the reader after the terminal event, usage callback and route
// commit. The next inbound frame and a reconnect compete for a single entry.
// A reader that lost this race must never start another turn.
type openAIWSIdleReader struct {
	key   openAIWSSessionPreemptKey
	route OpenAIWSSessionRoute
}

func (g *openAIWSRouteGuard) readNext(ctx context.Context, read func(context.Context) ([]byte, error)) ([]byte, error) {
	if g == nil || !g.current.confirmed() || g.current.Owner == "" || g.migrating {
		return read(ctx)
	}
	entry := openAIWSIdleReader{g.key, g.current}
	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	g.store.idleReaders.Store(entry, cancel)
	msg, err := read(readCtx)
	if _, ours := g.store.idleReaders.LoadAndDelete(entry); !ours {
		return nil, errOpenAIWSSessionPreempted
	}
	return msg, err
}

func (r *openAIWSReconnectRoute) releaseIdleReader() error {
	if r.observed.Owner == "" {
		return nil
	}
	cancel, ok := r.store.idleReaders.LoadAndDelete(openAIWSIdleReader{r.key, r.observed})
	if !ok {
		return ErrOpenAIWSReconnectRejected
	}
	cancel.(context.CancelFunc)()
	return nil
}

func (r *openAIWSReconnectRoute) matches(key openAIWSSessionPreemptKey, cur OpenAIWSSessionRoute, target string) bool {
	if r.key != key {
		return false
	}
	expected := r.observed
	if cur.Owner == "" {
		expected.Owner = "" // idle reader exited during admission
	}
	if cur != expected {
		return false
	}
	if r.pin.bindingID() == "" || r.pin.bindingID() == target {
		return true
	}
	id, _, ok := parseStableAccountEgressBindingID(target)
	return ok && r.canMove && id != r.pin.AccountID
}

// Run through the normal sticky account checks on both scheduler variants.
// All egress acquisitions, including queue polls, must require the same route.
func (s *OpenAIGatewayService) selectOpenAIWSReconnect(ctx context.Context, route *openAIWSReconnectRoute, req OpenAIAccountScheduleRequest) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
	decision := OpenAIAccountScheduleDecision{Layer: openAIAccountScheduleLayerSessionSticky}
	if s.checkChannelPricingRestriction(ctx, req.GroupID, req.RequestedModel) {
		return nil, decision, ErrOpenAIWSReconnectRejected
	}
	req.StickyAccountID = route.pin.AccountID
	req.SessionHash = route.key.sessionHash
	req.DisableStickyEscape = true
	req.PreserveStickyBinding = true
	req.RequirePrivacySet = s.openAIGroupRequiresPrivacySet(ctx, req.GroupID)
	scheduler := defaultOpenAIAccountScheduler{service: s}
	selected, _, err := scheduler.selectBySessionHash(ctx, req)
	if err != nil {
		return nil, decision, err
	}
	if selected == nil || !selected.Acquired || selected.Account == nil ||
		selected.Account.ID != route.pin.AccountID || selected.Account.SelectedEgress == nil ||
		selected.Account.SelectedEgress.BindingID != route.pin.bindingID() ||
		s.isOpenAIProxyStreamQuarantined(ctx, selected.Account) {
		if selected != nil && selected.ReleaseFunc != nil {
			selected.ReleaseFunc()
		}
		return nil, decision, ErrAccountEgressNoRoute
	}
	decision.StickySessionHit = true
	decision.SelectedAccountID = selected.Account.ID
	decision.SelectedAccountType = selected.Account.Type
	return markPreserveStickyBinding(markStickySessionHit(selected, true), true), decision, nil
}

func (r *openAIWSReconnectRoute) canFallback(ctx context.Context, err error) bool {
	return r.canMove && ctx.Err() == nil &&
		(errors.Is(err, ErrAccountEgressNoRoute) || errors.Is(err, ErrAccountEgressCapacityFull))
}

// Migration is supported only by native OAuth context pools. Skip
// incompatible alternate candidates before choosing a transport.
func (s *OpenAIGatewayService) openAIWSReconnectTransportAllowed(ctx context.Context, account *Account) bool {
	r := openAIWSReconnectFromContext(ctx)
	if r == nil || r.pin.AccountID == 0 || account.ID == r.pin.AccountID {
		return true
	}
	return r.canMove && accountSupportsEgressPoolRuntime(account) && account.EgressMode == EgressModePool &&
		(!s.cfg.Gateway.OpenAIWS.ModeRouterV2Enabled || account.ResolveOpenAIResponsesWebSocketV2Mode(s.cfg.Gateway.OpenAIWS.IngressModeDefault) == OpenAIWSIngressModeCtxPool)
}

// A session-only prewarm owns no business history. If the actual thread
// arrives later, never replace a live owner or carry an old response handle.
func (s *OpenAIGatewayService) claimOpenAIWSWarmThread(ctx context.Context, c *gin.Context, warm *openAIWSRouteGuard, scope, thread string, first, next []byte, warmID string) (*openAIWSRouteGuard, error) {
	if warmID == "" || gjson.GetBytes(first, "generate").Type != gjson.False ||
		!openAIWSIndependentFrame(first, "", "") || !openAIWSReconnectThreadMatches(c, next, thread) ||
		gjson.GetBytes(next, "generate").Type == gjson.False {
		return nil, ErrOpenAIWSReconnectRejected
	}
	if prev := gjson.GetBytes(next, "previous_response_id").String(); prev != "" && prev != warmID {
		return nil, ErrOpenAIWSReconnectRejected
	}
	key := warm.key
	key.sessionHash = scope
	guard, err := s.readNativeWSRoute(ctx, warm.store, key, warm.target)
	if err != nil || guard.current.Owner != "" || guard.migrating || strings.HasPrefix(guard.current.Revision, "unconfirmed/") {
		return nil, ErrOpenAIWSReconnectRejected
	}
	if guard.current.bindingID() != "" {
		_, batch, _ := strings.Cut(guard.current.Revision, "/tools/")
		if !openAIWSIndependentFrame(next, warmID, batch) {
			return nil, ErrOpenAIWSReconnectRejected
		}
	}
	if err := guard.claim(ctx, "native"); err != nil {
		return nil, err
	}
	return guard, nil
}
