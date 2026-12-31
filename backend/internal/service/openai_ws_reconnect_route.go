package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/kkaiattribution"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

const openAIWSReconnectWait = 2 * time.Second

// The old turn remains unresolved. Only the new, distinct create was
// refused before selection, so its caller may retry over HTTP.
var ErrOpenAIWSFreshTurnNotSent = fmt.Errorf("%w: new turn not sent", ErrOpenAIWSReconnectRejected)

type openAIWSReconnectRouteKey struct{}
type openAIWSBridgeSelectionKey struct{}

// Keep the observed revision until proxy admission. A scheduler preference
// (including a shared parent session) is never a completion certificate.
type openAIWSReconnectRoute struct {
	attempt         string
	key             openAIWSSessionPreemptKey
	store           *defaultOpenAIWSStateStore
	observed        OpenAIWSSessionRoute
	pin             OpenAIWSSessionRoute
	sessionOnly     bool
	portable        bool
	bridgeCandidate bool
	released        atomic.Bool
	alternate       atomic.Bool
	freshTurn       bool
	lateBatch       bool
	inlineHistory   bool
	freshBlock      string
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

// Check identity independently of whether the input is portable to a
// native socket. A previous HTTP tool result is often not portable.
func (cur OpenAIWSSessionRoute) distinctTurnBinding(c *gin.Context, frame []byte, thread string) (OpenAIWSSessionRoute, bool) {
	if cur.Owner != "" || !openAIWSReconnectThreadMatches(c, frame, thread) ||
		gjson.GetBytes(frame, "generate").Type == gjson.False || gjson.GetBytes(frame, "store").Type != gjson.False {
		return OpenAIWSSessionRoute{}, false
	}
	turn := openAIWSReconnectTurnID(frame)
	parts := strings.Split(cur.Revision, "/")
	if turn == "" || len(parts) != 5 || parts[0] != "unconfirmed" || parts[2] == "" ||
		(parts[3] != "turn" && parts[3] != "interrupted") ||
		len(parts[4]) != 2*sha256.Size || openAIWSRouteTurnDigest(turn) == parts[4] {
		return OpenAIWSSessionRoute{}, false
	}
	if _, err := hex.DecodeString(parts[4]); err != nil {
		return OpenAIWSSessionRoute{}, false
	}
	account, route, ok := parseStableAccountEgressBindingID(parts[1])
	if !ok || (cur.bindingID() != "" && cur.bindingID() != parts[1]) ||
		(cur.bindingID() == "" && (cur.AccountID != 0 || cur.RouteID != 0)) {
		return OpenAIWSSessionRoute{}, false
	}
	return OpenAIWSSessionRoute{AccountID: account, RouteID: route}, true
}

// A distinct task with independent input may open a clean socket on the
// exact attempted binding. No migration, old socket or turn state is safe.
func (r *openAIWSReconnectRoute) admitFreshTurn(c *gin.Context, frame []byte, thread string) bool {
	pin, ok := r.observed.distinctTurnBinding(c, frame, thread)
	if !ok {
		return false
	}
	stopped := strings.Contains(r.observed.Revision, "/interrupted/")
	check := openAIWSHistoryCheck{afterStop: stopped, pinned: !stopped && r.observed.bindingID() == pin.bindingID()}
	if reason := check.rejection(frame, "", ""); reason != "" {
		r.freshBlock = reason
		return false
	}
	r.inlineHistory = check.inline
	r.pin = pin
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
	attempt := kkaiattribution.WSAttemptTag(c.GetString(kkaiattribution.WSInterruptHeader), 1)
	current, err := store.readReconnectRoute(ctx, key)
	if err != nil {
		logOpenAIWSModeInfo("ingress_ws_reconnect outcome=store_unavailable attempt=%s", attempt)
		return ctx, err
	}
	route := &openAIWSReconnectRoute{attempt: attempt, key: key, store: store, observed: current, pin: current, sessionOnly: thread == ""}
	if current == (OpenAIWSSessionRoute{}) {
		// Old shared relay keys can only suggest a network path. Do not
		// import another user's socket, turn state, revision or owner.
		if base, _ := openAIWSBaseExecutionScope(c, frame, apiKey); base != scope {
			oldKey := key
			oldKey.sessionHash = base
			old, err := store.readReconnectRoute(ctx, oldKey)
			if err != nil {
				logOpenAIWSModeInfo("ingress_ws_reconnect outcome=legacy_read_failed attempt=%s", attempt)
				return ctx, err
			}
			if old.Owner != "" || strings.HasPrefix(old.Revision, "unconfirmed/") {
				logOpenAIWSModeInfo("ingress_ws_reconnect outcome=legacy_conflict attempt=%s", attempt)
				return ctx, ErrOpenAIWSReconnectRejected
			}
			route.pin = OpenAIWSSessionRoute{AccountID: old.AccountID, RouteID: old.RouteID}
		}
	}
	// A different, self-contained turn can arrive while a failed socket is
	// unwinding. Preview eligibility only. Never evict the old owner or use
	// the preview for routing: admission below requires the exact readback.
	if strings.HasPrefix(current.Revision, "unconfirmed/") && strings.HasPrefix(current.Owner, "native/") {
		preview := current
		preview.Owner = ""
		if pin, ok := preview.distinctTurnBinding(c, frame, thread); ok && strings.HasPrefix(current.Owner, "native/"+pin.bindingID()+"/") {
			released := route.waitForRelease(ctx)
			if released == nil {
				logOpenAIWSModeInfo("ingress_ws_reconnect outcome=fresh_turn_unavailable attempt=%s %s", attempt, wsObservedRoute(current, frame))
				return ctx, ErrOpenAIWSReconnectRejected
			}
			current = *released
			route.observed = current
		} else if committed := route.awaitToolCommit(ctx, c, frame, thread); committed != nil {
			current, route.observed, route.pin = *committed, *committed, *committed
			route.lateBatch = true
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=late_tool_commit attempt=%s", route.attempt)
		}
	}
	if (route.pin.RouteID != 0 && route.pin.bindingID() == "") ||
		(strings.HasPrefix(current.Revision, "unconfirmed/") && !route.admitFreshTurn(c, frame, thread)) {
		if _, distinct := current.distinctTurnBinding(c, frame, thread); distinct && ctx.Err() == nil {
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=fresh_turn_not_sent attempt=%s %s input_reason=%s", route.attempt, wsObservedRoute(current, frame), route.freshBlock)
			return ctx, ErrOpenAIWSFreshTurnNotSent
		}
		logOpenAIWSModeInfo("ingress_ws_reconnect outcome=unconfirmed attempt=%s %s", route.attempt, wsObservedRoute(current, frame))
		return ctx, ErrOpenAIWSReconnectRejected
	}
	// A rolling restart can leave a reader on the original binding for a
	// few milliseconds. Only accept exactly what a new admission would see
	// after release. Never cancel the reader or promote a legacy revision.
	if current.Owner != "" && current.canAwaitPinnedRelease(c, frame, thread) {
		released := route.waitForRelease(ctx)
		if released == nil {
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=pinned_release_conflict attempt=%s", route.attempt)
			return ctx, ErrOpenAIWSReconnectRejected
		}
		current, route.observed, route.pin = *released, *released, *released
		logOpenAIWSModeInfo("ingress_ws_reconnect outcome=pinned_released attempt=%s", route.attempt)
	}
	if route.lateBatch {
		// The matching commit authorizes only the next step on this binding.
		return context.WithValue(ctx, openAIWSReconnectRouteKey{}, route), nil
	}
	verified := current.confirmed() && openAIWSReconnectThreadMatches(c, frame, thread)
	if verified {
		_, batch, _ := strings.Cut(current.Revision, "/tools/")
		route.portable = openAIWSIndependentFrame(frame, "", batch)
		route.bridgeCandidate = route.portable && batch == "" && s.openAIWSHTTPBridgeEnabled() &&
			s.cfg.Gateway.OpenAIWS.ModeRouterV2Enabled && s.httpUpstream != nil && openAIWSBridgeResumeInput(frame)
		if !route.portable {
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=%s attempt=%s", openAIWSReconnectBlockReason(frame, batch), route.attempt)
		}
	} else if route.pin.bindingID() != "" {
		outcome := "unverified_history"
		if route.inlineHistory {
			outcome = "fresh_turn_inline"
		} else if route.freshTurn && route.released.Load() {
			outcome = "fresh_turn_released"
		} else if route.freshTurn {
			outcome = "fresh_turn"
		}
		logOpenAIWSModeInfo("ingress_ws_reconnect outcome=%s attempt=%s", outcome, route.attempt)
	}
	if current.Owner != "" {
		if !verified || !strings.HasPrefix(current.Owner, "native/"+current.bindingID()+"/") {
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=owner_conflict attempt=%s %s", route.attempt, wsObservedRoute(current, frame))
			return ctx, ErrOpenAIWSReconnectRejected
		}
		if _, idle := store.idleReaders.Load(openAIWSIdleReader{key, current}); !idle {
			// A different slot may already be draining the old socket.
			// Never cancel that owner, or accept a different revision.
			// An inline tool proof may already be committed while its owner
			// is still exiting. It can never grant cross-account eligibility.
			_, batch, _ := strings.Cut(current.Revision, "/tools/")
			if !route.portable && strings.Contains(batch, "/inline/") && gjson.GetBytes(frame, "store").Type == gjson.False &&
				gjson.GetBytes(frame, "generate").Type != gjson.False && openAIWSPinnedToolFrame(frame, batch) {
				route.lateBatch = true
			}
			if (!route.portable && !route.lateBatch) || route.waitForRelease(ctx) == nil {
				logOpenAIWSModeInfo("ingress_ws_reconnect outcome=owner_unavailable attempt=%s %s", route.attempt, wsObservedRoute(current, frame))
				return ctx, ErrOpenAIWSReconnectRejected
			}
			if route.lateBatch {
				logOpenAIWSModeInfo("ingress_ws_reconnect outcome=inline_owner_released attempt=%s", route.attempt)
			}
		}
	}
	return context.WithValue(ctx, openAIWSReconnectRouteKey{}, route), nil
}

func (cur OpenAIWSSessionRoute) canAwaitPinnedRelease(c *gin.Context, frame []byte, thread string) bool {
	binding := cur.bindingID()
	if binding == "" || thread == "" || cur.confirmed() {
		return false
	}
	kind, version, ok := strings.Cut(cur.Revision, "/")
	if !ok || version == "" {
		return false
	}
	switch kind {
	case "legacy":
	case "bridge", "compat":
		var target string
		target, version, ok = strings.Cut(version, "/")
		if !ok || target != binding {
			return false
		}
	default:
		return false
	}
	if version == "" || strings.Contains(version, "/") {
		return false
	}
	// Only native and managed bridge owners fence each business write.
	// A strict/legacy writer can release without publishing a new revision.
	parts := strings.Split(cur.Owner, "/")
	if len(parts) != 3 || (parts[0] != "native" && parts[0] != "bridge") || parts[1] != binding || parts[2] == "" {
		return false
	}
	return openAIWSReconnectThreadMatches(c, frame, thread) && gjson.GetBytes(frame, "store").Type == gjson.False &&
		gjson.GetBytes(frame, "generate").Type != gjson.False && openAIWSIndependentFrame(frame, "", "")
}

// Keep these categories independent of user text, IDs and tool names.
func openAIWSReconnectBlockReason(frame []byte, batch string) string {
	reason := "incomplete_or_unsupported"
	if batch != "" {
		reason = "unverified_tool_batch"
	}
	root := parseRawJSONView(frame)
	root.Get("input").ForEach(func(index, item gjson.Result) bool {
		switch item.Get("type").Str {
		case "reasoning", "compaction", "item_reference", "input_file":
			reason = "private_or_referenced"
			return false
		case "additional_tools":
			if index.Int() != 0 || !openAIWSInlineDeclaration(item, root.Get("tools")) {
				reason = "invalid_declaration"
				return false
			}
		}
		return true
	})
	return reason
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

func (r *openAIWSReconnectRoute) needsCleanSocket() bool {
	return r != nil && (r.freshTurn || r.lateBatch)
}

// A fast tool can return before its matching terminal is committed. Join
// only that exact write and only for a full, attested next tool step. An
// empty owner, a different completion or an old request is insufficient.
func (r *openAIWSReconnectRoute) awaitToolCommit(ctx context.Context, c *gin.Context, frame []byte, thread string) *OpenAIWSSessionRoute {
	turn := openAIWSReconnectTurnID(frame)
	if turn == "" || !openAIWSReconnectThreadMatches(c, frame, thread) ||
		gjson.GetBytes(frame, "store").Type != gjson.False || gjson.GetBytes(frame, "generate").Type == gjson.False {
		return nil
	}
	nonce := r.observed.nativeWriteNonce(openAIWSRouteTurnDigest(turn))
	if nonce == "" {
		return nil
	}
	input := parseRawJSONView(frame).Get("input")
	if !input.IsArray() {
		return nil
	}
	kind := ""
	input.ForEach(func(_, item gjson.Result) bool { kind = item.Get("type").Str; return true })
	if kind != "function_call_output" && kind != "custom_tool_call_output" {
		return nil
	}
	prefix := "native/" + r.observed.bindingID() + "/" + nonce + "/tools/"
	committed := r.waitForOwnerExit(ctx, prefix)
	if committed == nil {
		return nil
	}
	batch := strings.TrimPrefix(committed.Revision, prefix)
	if !openAIWSPinnedToolFrame(frame, batch) || ctx.Err() != nil {
		return nil
	}
	return committed
}

// Cancellation only stops a local reader. Wait for the owner to actually
// leave the shared store; neither a timeout nor a cache miss proves release.
func (r *openAIWSReconnectRoute) waitForRelease(ctx context.Context) *OpenAIWSSessionRoute {
	released := r.waitForOwnerExit(ctx, "")
	if released != nil {
		r.released.Store(true)
	}
	return released
}

func (r *openAIWSReconnectRoute) waitForOwnerExit(ctx context.Context, toolPrefix string) *OpenAIWSSessionRoute {
	ctx, cancel := context.WithTimeout(ctx, 400*time.Millisecond)
	defer cancel()
	expected := r.observed
	expected.Owner = ""
	var seenCommit string
	for delay := 10 * time.Millisecond; ctx.Err() == nil; delay = min(delay*2, 80*time.Millisecond) {
		cur, err := r.store.readReconnectRoute(ctx, r.key)
		if err != nil || ctx.Err() != nil {
			return nil
		}
		if toolPrefix != "" && strings.HasPrefix(cur.Revision, toolPrefix) {
			if cur.bindingID() != expected.bindingID() || (cur.Owner != "" && cur.Owner != r.observed.Owner) ||
				(seenCommit != "" && cur.Revision != seenCommit) {
				return nil
			}
			seenCommit = cur.Revision
			if cur.Owner == "" {
				return &cur
			}
		} else if seenCommit != "" || cur != r.observed || cur.Owner == "" {
			if toolPrefix == "" && cur == expected {
				return &cur
			}
			return nil
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
	}
	return nil
}

func (r *openAIWSReconnectRoute) canMove() bool {
	return r.portable && (r.observed.Owner == "" || r.released.Load())
}

func (r *openAIWSReconnectRoute) matches(key openAIWSSessionPreemptKey, cur OpenAIWSSessionRoute, target string) bool {
	if r.key != key {
		return false
	}
	expected := r.observed
	if cur.Owner == "" || r.released.Load() {
		expected.Owner = "" // idle reader exited during admission
	}
	if cur != expected {
		return false
	}
	if r.pin.bindingID() == "" || r.pin.bindingID() == target {
		return true
	}
	id, _, ok := parseStableAccountEgressBindingID(target)
	return ok && r.canMove() && id != r.pin.AccountID
}

// Run through the normal sticky account checks on both scheduler variants.
// All egress acquisitions, including queue polls, must require the same route.
func (s *OpenAIGatewayService) selectOpenAIWSReconnect(ctx context.Context, route *openAIWSReconnectRoute, req OpenAIAccountScheduleRequest) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
	decision := OpenAIAccountScheduleDecision{Layer: openAIAccountScheduleLayerSessionSticky}
	if s.checkChannelPricingRestriction(ctx, req.GroupID, req.RequestedModel) {
		logOpenAIWSModeInfo("ingress_ws_reconnect outcome=channel_restricted attempt=%s", route.attempt)
		return nil, decision, ErrOpenAIWSReconnectRejected
	}
	// A disabled account can exit sticky selection before slot acquisition.
	// Win the idle read first even in that case, then require durable release.
	if route.portable && route.observed.Owner != "" && !route.released.Load() {
		if ctx.Err() != nil || route.releaseIdleReader() != nil || route.waitForRelease(ctx) == nil {
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=handoff_conflict attempt=%s", route.attempt)
			return nil, decision, ErrOpenAIWSReconnectRejected
		}
		logOpenAIWSModeInfo("ingress_ws_reconnect outcome=idle_released attempt=%s", route.attempt)
	}
	req.StickyAccountID = route.pin.AccountID
	req.SessionHash = route.key.sessionHash
	req.DisableStickyEscape = true
	req.PreserveStickyBinding = true
	req.RequirePrivacySet = s.openAIGroupRequiresPrivacySet(ctx, req.GroupID)
	scheduler := defaultOpenAIAccountScheduler{service: s}
	selected, _, err := scheduler.selectBySessionHash(ctx, req)
	if err != nil {
		switch {
		case errors.Is(err, ErrAccountEgressCapacityFull):
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=capacity_full attempt=%s", route.attempt)
		case errors.Is(err, ErrAccountEgressNoRoute):
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=egress_unavailable attempt=%s", route.attempt)
		default:
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=selection_error attempt=%s", route.attempt)
		}
		return nil, decision, err
	}
	if selected == nil || !selected.Acquired || selected.Account == nil ||
		selected.Account.ID != route.pin.AccountID || selected.Account.SelectedEgress == nil ||
		selected.Account.SelectedEgress.BindingID != route.pin.bindingID() ||
		s.isOpenAIProxyStreamQuarantined(ctx, selected.Account) {
		if selected != nil && selected.ReleaseFunc != nil {
			selected.ReleaseFunc()
		}
		if selected == nil || selected.Account == nil {
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=original_unavailable attempt=%s", route.attempt)
		} else {
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=binding_unavailable attempt=%s", route.attempt)
		}
		return nil, decision, ErrAccountEgressNoRoute
	}
	decision.StickySessionHit = true
	decision.SelectedAccountID = selected.Account.ID
	decision.SelectedAccountType = selected.Account.Type
	return markPreserveStickyBinding(markStickySessionHit(selected, true), true), decision, nil
}

func (r *openAIWSReconnectRoute) canFallback(ctx context.Context, err error) bool {
	// A confirmed cooldown makes the pinned account unavailable, but a
	// failed recovery-state lookup must not authorize a move.
	_, cooling := err.(*OpenAI429CooldownError)
	return r.canMove() && ctx.Err() == nil &&
		(cooling || errors.Is(err, ErrAccountEgressNoRoute) || errors.Is(err, ErrAccountEgressCapacityFull))
}

// The bridge can resume a full new question, never an empty prewarm or a
// tool continuation. Native WS owns command replay protection across moves.
func openAIWSBridgeResumeInput(raw []byte) bool {
	if gjson.GetBytes(raw, "generate").Type == gjson.False || openAIWSReconnectTurnID(raw) == "" ||
		!ResponsesWSBridgeReplayInputFits(raw, ResponsesWSBridgeHistoryLimit) {
		return false
	}
	ok := true
	parseRawJSONView(raw).Get("input").ForEach(func(_, item gjson.Result) bool {
		switch item.Get("type").Str {
		case "", "message", "additional_tools":
		default:
			ok = false
		}
		return ok
	})
	return ok
}

// Exhaust native candidates before considering explicitly configured
// HTTP bridges. Never turn a disabled, passthrough or API-key route into one.
func (s *OpenAIGatewayService) openAIWSReconnectTransportAllowed(ctx context.Context, account *Account) bool {
	r := openAIWSReconnectFromContext(ctx)
	if r == nil || r.pin.AccountID == 0 || account.ID == r.pin.AccountID {
		return true
	}
	if !r.canMove() || !accountSupportsEgressPoolRuntime(account) || account.EgressMode != EgressModePool {
		return false
	}
	mode := account.ResolveOpenAIResponsesWebSocketV2Mode(s.cfg.Gateway.OpenAIWS.IngressModeDefault)
	if ctx.Value(openAIWSBridgeSelectionKey{}) == true {
		return r.bridgeCandidate && mode == OpenAIWSIngressModeHTTPBridge
	}
	return !s.cfg.Gateway.OpenAIWS.ModeRouterV2Enabled || mode == OpenAIWSIngressModeCtxPool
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
