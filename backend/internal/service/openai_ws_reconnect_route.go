package service

import (
	"bytes"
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
	"github.com/tidwall/sjson"
)

const openAIWSReconnectWait = 2 * time.Second

// An overlapping submission is invalid while this same HTTP dispatch
// is still active. This never certifies anything about its eventual result.
var ErrResponsesTurnActive = fmt.Errorf("active HTTP turn: %w", ErrOpenAIWSReconnectRejected)

// The dispatch is no longer active and its remote outcome is unknown.
// Never allow an automatic resubmission of the same turn.
var ErrResponsesTurnUncertain = fmt.Errorf("unconfirmed HTTP delivery: %w", ErrOpenAIWSReconnectRejected)

// The old turn remains unresolved. Only the new, distinct create was
// refused before selection, so its caller may retry over HTTP.
var ErrOpenAIWSFreshTurnNotSent = fmt.Errorf("%w: new turn not sent", ErrOpenAIWSReconnectRejected)

type openAIWSReconnectRouteKey struct{}
type openAIWSBridgeSelectionKey struct{}

// Keep the observed revision until proxy admission. A scheduler preference
// (including a shared parent session) is never a completion certificate.
type openAIWSReconnectRoute struct {
	attempt          string
	key              openAIWSSessionPreemptKey
	store            *defaultOpenAIWSStateStore
	observed         OpenAIWSSessionRoute
	pin              OpenAIWSSessionRoute
	sessionOnly      bool
	legacyReceipts   bool
	legacyDispatch   bool
	httpAffinityOnly bool
	portable         bool
	post             *openAIHTTPExecution
	history          responsesHistory
	bridgeCandidate  bool
	released         atomic.Bool
	alternate        atomic.Int64 // selected WS candidate, negative during selection
	freshTurn        bool
	pinnedBatch      string
	checkedFrame     [sha256.Size]byte
	inlineHistory    bool
	freshBlock       string
}

// The proxy re-reads the version and owner before claim. Reuse a history
// decision only for the identical client frame under that same version.
func (r *openAIWSReconnectRoute) admitted(ctx context.Context, frame []byte) context.Context {
	// A bound tool receipt may be selected only after the stream completes.
	// Compute the same projection that a v2 reader will use, including on
	// the very first POST, before appending any delivered commentary.
	if r.post != nil && r.post.inputDigest.count > 0 && (r.httpAffinityOnly || r.history.publicDigest || r.history.pinnedOnly || r.history.publicClean > 0) {
		projected := historyInputDigest(r.key.sessionHash, frame, -1, true)
		if projected != r.post.inputDigest {
			r.history.publicDigest = true
		}
		r.post.inputDigest = projected
		if r.history.publicThrough > 0 || r.history.publicClean > 0 {
			r.post.replayInput = frame
		}
	}
	if r.post == nil && (r.portable || r.pinnedBatch != "") {
		r.checkedFrame = sha256.Sum256(bytes.TrimSpace(frame))
	}
	return context.WithValue(ctx, openAIWSReconnectRouteKey{}, r)
}

func (r *openAIWSReconnectRoute) checked(raw []byte) bool {
	return r != nil && (r.portable || r.pinnedBatch != "") && r.checkedFrame == sha256.Sum256(raw)
}

func openAIWSReconnectFromContext(ctx context.Context) *openAIWSReconnectRoute {
	if ctx == nil {
		return nil
	}
	route, _ := ctx.Value(openAIWSReconnectRouteKey{}).(*openAIWSReconnectRoute)
	return route
}

func openAIHTTPRoute(ctx context.Context) *openAIWSReconnectRoute {
	if r := openAIWSReconnectFromContext(ctx); r != nil && r.post != nil {
		return r
	}
	return nil
}

func pinnedOpenAIWSReconnect(ctx context.Context) *openAIWSReconnectRoute {
	route := openAIWSReconnectFromContext(ctx)
	if route == nil || route.pin.AccountID == 0 || RequiredAccountEgressBindingFromContext(ctx) != route.pin.bindingID() {
		return nil
	}
	return route
}

func (key openAIWSSessionPreemptKey) routeKeys() OpenAIWSSessionRouteKeys {
	keys := openAIWSRouteKeys(key.sessionHash)
	keys.OwnerWindow = openAIWSSessionPreemptCacheHash(key.apiKeyID, key.sessionHash)
	return keys
}

func (s *defaultOpenAIWSStateStore) readReconnectRoute(ctx context.Context, key openAIWSSessionPreemptKey) (OpenAIWSSessionRoute, error) {
	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	return s.routes.ReadOpenAIWSSessionRoute(cacheCtx, key.groupID, key.routeKeys())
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

func (s *OpenAIGatewayService) WithOpenAIWSReconnectRoute(ctx context.Context, c *gin.Context, frame []byte) (context.Context, error) {
	return s.withResponsesRoute(ctx, c, frame, false)
}

// BeginOpenAIHTTPResponses owns the thread for the whole handler loop.
// The caller must defer finish even if selection never reaches Forward.
func (s *OpenAIGatewayService) BeginOpenAIHTTPResponses(ctx context.Context, c *gin.Context, frame []byte) (context.Context, func(), error) {
	if c == nil || c.Request == nil || c.Request.Method != "POST" || c.Request.URL.Path != openAIResponsesEndpoint ||
		gjson.GetBytes(frame, "stream").Type != gjson.True {
		return ctx, func() {}, nil
	}
	ctx, err := s.withResponsesRoute(ctx, c, frame, true)
	r := openAIWSReconnectFromContext(ctx)
	if err != nil || r == nil || r.post == nil {
		return ctx, func() {}, err
	}
	if err := r.releaseIdleOwner(ctx); err != nil {
		return ctx, nil, err
	}
	g := r.post
	// CAS against the admission snapshot with no owner. A new writer
	// or a different revision invalidates the entire admission.
	g.current.Owner = ""
	if err := g.claim(ctx, "responses"); err != nil {
		logOpenAIWSModeInfo("responses_route outcome=claim_conflict")
		return ctx, nil, err
	}
	ctx, finish, _ := s.trackOpenAIWSOwner(ctx, r.key, g.current.Owner, true, nil)
	return ctx, finish, nil
}

func verifiedResponsesClient(c *gin.Context, frame []byte, turn string) bool {
	user, token, origin := openAIWSRelayIdentity(c)
	return user > 0 && token > 0 && origin != "" && turn != "" && gjson.GetBytes(frame, "generate").Type != gjson.False
}

// A turn's transport determines its wire capabilities, never the
// portability of an already delivered tool batch.
func (s *OpenAIGatewayService) withResponsesRoute(ctx context.Context, c *gin.Context, frame []byte, post bool) (context.Context, error) {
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
	turn := openAIWSReconnectTurnID(frame)
	stateless := turn != "" && gjson.GetBytes(frame, "store").Type == gjson.False && gjson.GetBytes(frame, "input").IsArray()
	if post {
		// A POST has its own handshake. Header-only metadata can identify
		// the writer, but cannot certify a transferable tool history.
		if !gjson.GetBytes(frame, "client_metadata."+openAIWSTurnMetadataHeader).Exists() {
			turn = openAIResponsesTurnID(gjson.Parse(c.GetHeader(openAIWSTurnMetadataHeader)), gjson.GetBytes(frame, "client_metadata.turn_id"))
		}
		if !verifiedResponsesClient(c, frame, turn) || !openAIWSReconnectThreadMatches(c, frame, thread) {
			return ctx, nil
		}
	}
	attempt := kkaiattribution.WSAttemptTag(c.GetString(kkaiattribution.WSInterruptHeader), 1)
	current, err := store.readReconnectRoute(ctx, key)
	if err != nil {
		logOpenAIWSModeInfo("ingress_ws_reconnect outcome=store_unavailable attempt=%s", attempt)
		return ctx, err
	}
	route := &openAIWSReconnectRoute{attempt: attempt, key: key, store: store, observed: current, pin: current, sessionOnly: thread == ""}
	// During the reader rollout the previous fleet cannot interpret a
	// Responses receipt. Keep legacy producers on their old wire format.
	// An owner or receipt from the next fleet always needs the new guard,
	// including after a rollback to this reader.
	route.legacyDispatch = s.cfg.Gateway.OpenAIWS.NativeRouteManaged
	route.legacyReceipts = route.legacyDispatch &&
		!current.stateless() && !current.managedHistory() && !strings.HasPrefix(current.Owner, "responses/") && !current.pendingTurn()
	if post && route.legacyReceipts {
		return ctx, nil
	}
	// A full HTTP transcript with no attested predecessor is ordinary
	// affinity, not evidence of a WS handoff. Preserve execution ownership
	// and the original target. Only start a new recovery chain at an
	// independent question, or continue an existing binding or tool proof.
	if post && stateless && (current == (OpenAIWSSessionRoute{}) ||
		(current.stateless() && !current.managedHistory() && !strings.Contains(current.Revision, "/tools/"))) {
		route.httpAffinityOnly = !independentResponsesQuestion(frame)
	}
	lateHTTP := false
	var noteIndex int
	if post {
		if stateless && (strings.HasPrefix(current.Owner, "responses/") || current.stateless() && strings.Contains(current.Revision, "/tools/")) {
			toolTail := endsInToolResult(frame)
			if !toolTail {
				noteIndex = responsesToolNote(frame)
			}
			if strings.HasPrefix(current.Owner, "responses/") {
				if toolTail || noteIndex > 0 {
					if completed := route.awaitHTTPToolCommit(ctx, turn); completed != nil {
						current, route.observed, route.pin = *completed, *completed, *completed
						lateHTTP = true
					}
				} else if route.activeHTTPWrite(ctx, turn) {
					logOpenAIWSModeInfo("responses_route outcome=active_turn_rejected")
					return ctx, ErrResponsesTurnActive
				}
			}
		}
		route.post = &openAIHTTPExecution{
			openAIWSRouteGuard: openAIWSRouteGuard{store: store, key: key, keys: key.routeKeys(), current: current, ttl: s.openAIWSSessionStickyTTL()},
			turnID:             turn, replaySafe: openAIResetReplaySafeTools(frame),
		}
		if stateless {
			route.post.inputDigest = responsesInputDigest(scope, frame, -1)
		}
		if current != (OpenAIWSSessionRoute{}) && !current.confirmed() {
			return route.admitUnconfirmedHTTP(ctx, frame, stateless)
		}
	}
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
			if !post {
				route.pin = OpenAIWSSessionRoute{AccountID: old.AccountID, RouteID: old.RouteID}
			}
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
			_, route.pinnedBatch, _ = strings.Cut(current.Revision, "/tools/")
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
	if route.pinnedBatch != "" {
		// A late native commit authorizes this binding only. It carries
		// no proof of any earlier encrypted prefix.
		route.history.pinnedOnly = true
		return route.admitted(ctx, frame), nil
	}
	verified := current.confirmed() && (post || openAIWSReconnectThreadMatches(c, frame, thread))
	version, batch, _ := strings.Cut(current.Revision, "/tools/")
	if batch != "" && (post || current.stateless()) && (!verified || !stateless || !verifiedResponsesClient(c, frame, turn)) {
		logOpenAIWSModeInfo("ingress_ws_reconnect outcome=batch_metadata_rejected post=%t receipt=%t", post, current.stateless())
		return ctx, ErrOpenAIWSReconnectRejected
	}
	if verified {
		proofFrame := frame
		toolNote := noteIndex > 0 && current.stateless() && batch != "" && !strings.HasPrefix(batch, "stopped/")
		if toolNote {
			// Validate the complete preceding tool batch. Only the proof copy
			// omits the new note. The dispatched body and next receipt include it.
			proofFrame, err = sjson.DeleteBytes(frame, fmt.Sprintf("input.%d", noteIndex))
			if err != nil || !endsInToolResult(proofFrame) {
				return ctx, ErrOpenAIWSReconnectRejected
			}
		}
		if err := route.checkHistory(proofFrame, version, batch); err != nil {
			// A completed, self-contained task can follow an older HTTP receipt.
			// Neither its changed transcript nor an old tool batch is migration
			// evidence. Never take this path on a handoff or an active owner.
			if post && stateless && !lateHTTP && !toolNote && current.Owner == "" &&
				current.stateless() && current.pinnedHistory() && current.cleanupReceipt() == "" &&
				route.post.inputDigest.count > 0 && closedHTTPTask(frame, turn, batch) {
				route.httpAffinityOnly, route.portable = true, false
				route.history, route.pinnedBatch = responsesHistory{}, ""
				logOpenAIWSModeInfo("responses_route outcome=closed_task_bound previous_tools=%t", batch != "")
				return route.admitted(ctx, frame), nil
			}
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=history_rejected post=%t receipt=%t tools=%t pinned=%t tool_tail=%t cleanup=%t", post, current.stateless(), batch != "", current.pinnedHistory(), endsInToolResult(frame), current.cleanupReceipt() != "")
			return ctx, err
		}
		if lateHTTP || toolNote {
			// Apply this restriction after the receipt has restored its own
			// history flags. Neither case grants cross-account permission.
			route.pinnedBatch, route.portable = batch, false
			route.history.pinnedOnly, route.post.verifiedPinned = true, true
			route.history.onMove = 0
			if toolNote {
				logOpenAIWSModeInfo("responses_route outcome=tool_note_verified")
			}
			if lateHTTP {
				logOpenAIWSModeInfo("responses_route outcome=late_http_tool_verified")
			}
		}
		route.bridgeCandidate = !post && route.portable && batch == "" && s.openAIWSHTTPBridgeEnabled() &&
			s.cfg.Gateway.OpenAIWS.ModeRouterV2Enabled && s.httpUpstream != nil && openAIWSBridgeResumeInput(frame)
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
			if !route.portable && strings.Contains(batch, "/inline/") && gjson.GetBytes(frame, "store").Type == gjson.False &&
				gjson.GetBytes(frame, "generate").Type != gjson.False && openAIWSPinnedToolFrame(frame, batch) {
				route.pinnedBatch = batch
			}
			if (!route.portable && route.pinnedBatch == "") || route.waitForRelease(ctx) == nil {
				logOpenAIWSModeInfo("ingress_ws_reconnect outcome=owner_unavailable attempt=%s %s", route.attempt, wsObservedRoute(current, frame))
				return ctx, ErrOpenAIWSReconnectRejected
			}
			if route.pinnedBatch != "" {
				logOpenAIWSModeInfo("ingress_ws_reconnect outcome=inline_owner_released attempt=%s", route.attempt)
			}
		}
	}
	return route.admitted(ctx, frame), nil
}

// Keep target affinity separate from execution evidence. A preference alone
// can restrict an account but cannot certify its delivery or authorize a move.
func (r *openAIWSReconnectRoute) admitUnconfirmedHTTP(ctx context.Context, frame []byte, stateless bool) (context.Context, error) {
	cur := r.observed
	marker := cur.dispatchMarker()
	same := strings.HasSuffix(cur.Revision, "/turn/"+openAIWSRouteTurnDigest(r.post.turnID))
	if cur.Owner != "" || same {
		// A well-formed marker for this turn proves an attempt, not its
		// transport or outcome. Do not infer permission to resend it.
		if cur.Owner == "" && marker.nonce != "" {
			logOpenAIWSModeInfo("responses_route outcome=previous_delivery_unknown")
			return ctx, ErrResponsesTurnUncertain
		}
		logOpenAIWSModeInfo("responses_route outcome=unresolved_write active=%t http=%t same_turn=%t tool_tail=%t stateless=%t", cur.Owner != "", strings.HasPrefix(cur.Owner, "responses/"), same, endsInToolResult(frame), stateless)
		return ctx, ErrOpenAIWSReconnectRejected
	}
	check := openAIWSHistoryCheck{initial: true}
	valid := check.rejection(frame, "", "") == ""
	independent := independentResponsesQuestion(frame) && valid
	// A distinct complete transcript may continue on a known origin. Do
	// not inherit a previous tool, an unverified cleanup or an old socket.
	origin := cur.idleLegacyBinding() || (marker.nativeOrigin && cur.cleanupReceipt() == "")
	if stateless && valid && !independent && origin {
		r.httpAffinityOnly = true
		return r.admitted(ctx, frame), nil
	}
	if (marker.http && !independent) || (cur.bindingID() != "" && (!valid || check.stripHistory || check.publicDecorated || (cur.managedHistory() && !independent))) {
		logOpenAIWSModeInfo("responses_route outcome=unconfirmed_history")
		return ctx, ErrOpenAIWSReconnectRejected
	}
	r.pin = OpenAIWSSessionRoute{}
	if !valid {
		r.post.inputDigest = responsesInputProof{}
	}
	return r.admitted(ctx, frame), nil
}

// Verify the history once, before selection. A private batch can prove
// continuity on its original binding, never permission to move.
func (r *openAIWSReconnectRoute) checkHistory(frame []byte, version, batch string) error {
	stateless := r.observed.stateless()
	if !stateless {
		if receipt := r.observed.cleanupReceipt(); receipt != "" &&
			!r.history.match(r.key.sessionHash, frame, receipt, -1) && (batch != "" || !independentResponsesQuestion(frame)) {
			return ErrOpenAIWSReconnectRejected
		}
	}
	r.history.pinnedOnly = r.history.pinnedOnly || r.observed.pinnedHistory()
	boundLabels := stateless && r.post != nil && batch != "" && !strings.HasPrefix(batch, "stopped/")
	check := openAIWSHistoryCheck{initial: (r.post != nil && batch == "") || (stateless && batch != ""), boundLabels: boundLabels}
	reason := check.rejection(frame, "", batch)
	r.portable = reason == ""
	prefix := check.prefixItems
	if r.portable && check.stripHistory {
		r.history.onMove = int(gjson.GetBytes(frame, "input.#").Int())
	}
	if !r.portable {
		if batch == "" || (!stateless && r.post == nil) {
			if stateless && r.observed.managedHistory() && !r.history.match(r.key.sessionHash, frame, version, -1) {
				return ErrOpenAIWSReconnectRejected
			}
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=%s attempt=%s", reason, r.attempt)
			return nil
		}
		// Only HTTP receipts can authenticate earlier non-WS transitions.
		// A failed match still follows the normal stricter path below.
		var local openAIWSHistoryCheck
		var attested bool
		if boundLabels && (reason == "invalid_history_item" || reason == "invalid_item_id") {
			local, attested = checkDeliveredHTTPBatch(frame, batch)
		}
		if attested {
			check, prefix = local, local.deliveredPrefix
		} else if strings.Contains(batch, "/inline/") {
			if !check.pinnedTools(frame, batch) {
				logOpenAIWSModeInfo("ingress_ws_reconnect outcome=inline_batch_rejected reason=%s invalid=%s", reason, check.invalid)
				return ErrOpenAIWSReconnectRejected
			}
			prefix = check.prefixItems - 1
		} else {
			// A native receipt authenticates the last batch only. Permit
			// older private history strictly within a closed previous task,
			// never as evidence for migration.
			native := !stateless && r.post != nil && reason == "private_reasoning" &&
				strings.HasPrefix(version, "native/"+r.pin.bindingID()+"/") && !strings.HasPrefix(batch, "stopped/")
			check = openAIWSHistoryCheck{pinned: true, strictEarlier: native, boundLabels: boundLabels}
			if !stateless && !native {
				return ErrOpenAIWSReconnectRejected
			}
			why := check.rejection(frame, "", batch)
			if why != "" || !check.inline || (native && check.prefixItems <= 0) {
				logOpenAIWSModeInfo("ingress_ws_reconnect outcome=tool_batch_rejected reason=%s pinned_reason=%s inline=%t tool_tail=%t", reason, why, check.inline, endsInToolResult(frame))
				return ErrOpenAIWSReconnectRejected
			}
			prefix = check.prefixItems
		}
		r.pinnedBatch = batch
	}
	if stateless {
		if batch == "" {
			if !r.history.match(r.key.sessionHash, frame, version, -1) && strings.Contains(version, "/v2:") {
				// A new question with no history has no dependency on a
				// completed turn. Never forward an unverified old prefix.
				if !independentResponsesQuestion(frame) {
					return ErrOpenAIWSReconnectRejected
				}
			}
		} else if !r.history.matchToolPrefix(r.key.sessionHash, frame, version, prefix) {
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=prefix_rejected")
			return ErrOpenAIWSReconnectRejected
		}
	}
	if check.deliveredPrefix > 0 {
		logOpenAIWSModeInfo("responses_route outcome=attested_prefix_verified")
	}
	if check.usedBoundLabel {
		// The validation copy removed direct IDs. The original prefix,
		// including its IDs, has now been verified against the receipt.
		r.pinnedBatch = batch
		logOpenAIWSModeInfo("responses_route outcome=bound_labels_verified")
	}
	r.history.publicDigest = check.publicThrough > 0
	if check.publicDecorated || (check.publicThrough > 0 && r.observed.managedHistory()) {
		if r.post != nil && (r.post.inputDigest.count <= 0 || !gjson.GetBytes(frame, "client_metadata."+openAIWSTurnMetadataHeader).Exists()) {
			return ErrOpenAIWSReconnectRejected
		}
		r.history.publicThrough = check.publicThrough
	}
	if batch == "" && independentResponsesQuestion(frame) {
		r.history.pinnedOnly = false
	}
	r.history.pinnedOnly = r.history.pinnedOnly || r.pinnedBatch != ""
	if r.post != nil && r.history.pinnedOnly && r.post.inputDigest.count > 0 {
		// Set only after normal admission, including strict prefix verification.
		r.post.verifiedPinned = true
	}
	if r.history.pinnedOnly || (r.post == nil && check.publicDecorated) {
		// The newly recognized shape may move only over guarded HTTP.
		// The original WS binding can still accept the unmodified frame.
		r.portable = false
		r.pinnedBatch = batch
		r.history.onMove = 0
	}
	return nil
}

// ResponsesHistoryManaged lets the handler leave the original input intact
// when the verified route already owns cross-account reconstruction.
func ResponsesHistoryManaged(ctx context.Context) bool {
	r := openAIHTTPRoute(ctx)
	return r != nil && (r.history.boundary(true) != 0 || r.history.pinnedOnly || r.history.publicThrough > 0 || r.history.publicClean > 0)
}

func (r *openAIWSReconnectRoute) attemptBody(account *Account, body []byte) []byte {
	target := ""
	if account.IsOpenAIOAuth() && account.SelectedEgress != nil {
		target = account.SelectedEgress.BindingID
		if id, _, ok := parseStableAccountEgressBindingID(target); !ok || id != account.ID || !r.allowsTarget(target) {
			return nil
		}
	} else if r.pin.AccountID != 0 && (!r.canMove() || r.pin.AccountID == account.ID) {
		return nil
	}
	if target == "" && (r.history.pinnedOnly || r.history.publicThrough > 0 || r.history.publicClean > 0) {
		return nil
	}
	r.post.target = target
	r.post.migrating = r.pin.bindingID() != "" && target != r.pin.bindingID()
	return r.history.body(body, r.post.migrating)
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
	return r != nil && (r.freshTurn || r.pinnedBatch != "" || (r.portable && r.observed.stateless()))
}

func endsInToolResult(frame []byte) bool {
	input := parseRawJSONView(frame).Get("input")
	if !input.IsArray() {
		return false
	}
	kind := ""
	input.ForEach(func(_, item gjson.Result) bool { kind = item.Get("type").Str; return true })
	return kind == "function_call_output" || kind == "custom_tool_call_output"
}

// A turn can carry a single new plaintext instruction after tool outputs.
// This is only a candidate for a pinned HTTP continuation. It conveys no
// authority to skip the batch, input digest, turn or binding checks.
func responsesToolNote(frame []byte) int {
	input := parseRawJSONView(frame).Get("input")
	var prev, last gjson.Result
	var index int
	input.ForEach(func(i, item gjson.Result) bool {
		prev, last, index = last, item, int(i.Int())
		return true
	})
	if kind := prev.Get("type").Str; kind != "function_call_output" && kind != "custom_tool_call_output" {
		return 0
	}
	role := last.Get("role").Str
	if (role != "user" && role != "developer") || !openAIWSOnlyFields(last, "type", "role", "content") || hasDuplicateJSONObjectKeys(last) {
		return 0
	}
	if kind := last.Get("type"); kind.Exists() && kind.Str != "message" {
		return 0
	}
	text := last.Get("content")
	if text.IsArray() && text.Get("#").Int() == 1 {
		part := text.Get("0")
		if !openAIWSOnlyFields(part, "type", "text") || hasDuplicateJSONObjectKeys(part) || part.Get("type").Str != "input_text" {
			return 0
		}
		text = part.Get("text")
	}
	if text.Type != gjson.String || strings.TrimSpace(text.Str) == "" {
		return 0
	}
	return index
}

// Confirm a persistent overlap before asking the client to stop automatic
// retries. The writer may still be draining after a disconnect. Never take
// its lease, replay its output or assume these are identical requests.
func (r *openAIWSReconnectRoute) activeHTTPWrite(ctx context.Context, turn string) bool {
	if _, nonce := r.observed.httpDispatch(openAIWSRouteTurnDigest(turn)); nonce == "" {
		return false
	}
	select {
	case <-ctx.Done():
		return false
	case <-time.After(100 * time.Millisecond):
	}
	now, err := r.store.readReconnectRoute(ctx, r.key)
	return err == nil && ctx.Err() == nil && now == r.observed
}

// Only join the same HTTP dispatch or its already committed receipt.
// An owner disappearing without a matching commit grants no permission.
// The caller must revalidate the entire input and CAS the released version.
func (r *openAIWSReconnectRoute) awaitHTTPToolCommit(ctx context.Context, turn string) *OpenAIWSSessionRoute {
	digest := openAIWSRouteTurnDigest(turn)
	var completed *OpenAIWSSessionRoute
	if r.observed.stateless() && r.observed.confirmed() {
		if !strings.Contains(r.observed.Revision, "/tools/"+digest+"/") {
			return nil
		}
		completed = r.waitForOwnerExit(ctx, "", "")
	} else {
		target, nonce := r.observed.httpToolWrite(digest)
		if nonce == "" {
			return nil
		}
		completed = r.waitForOwnerExit(ctx, "responses/"+target+"/"+nonce+"/", target)
	}
	if completed == nil || ctx.Err() != nil || !completed.stateless() || !completed.confirmed() ||
		!strings.Contains(completed.Revision, "/tools/"+digest+"/") {
		return nil
	}
	return completed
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
	if !endsInToolResult(frame) {
		return nil
	}
	prefix := "native/" + r.observed.bindingID() + "/" + nonce + "/tools/"
	committed := r.waitForOwnerExit(ctx, prefix, r.observed.bindingID())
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
	released := r.waitForOwnerExit(ctx, "", "")
	if released != nil {
		r.released.Store(true)
	}
	return released
}

func (r *openAIWSReconnectRoute) waitForOwnerExit(ctx context.Context, toolPrefix, commitBinding string) *OpenAIWSSessionRoute {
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
			if cur.bindingID() != commitBinding || (cur.Owner != "" && cur.Owner != r.observed.Owner) ||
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
	return r.portable && !r.history.pinnedOnly && (r.observed.Owner == "" || r.released.Load())
}

func (r *openAIWSReconnectRoute) matches(key openAIWSSessionPreemptKey, cur OpenAIWSSessionRoute, target string) bool {
	if r.key != key {
		return false
	}
	expected := r.observed
	if cur.Owner == "" || r.released.Load() {
		expected.Owner = "" // idle reader exited during admission
	}
	return cur == expected && r.allowsTarget(target)
}

func (r *openAIWSReconnectRoute) allowsTarget(target string) bool {
	if r.pin.bindingID() == "" || r.pin.bindingID() == target {
		return true
	}
	id, _, ok := parseStableAccountEgressBindingID(target)
	return ok && r.canMove() && id != r.pin.AccountID
}

// HTTP claims before selection, including a verified same-binding continuation.
// Native sockets that must stay pinned release during slot acquisition.
func (r *openAIWSReconnectRoute) releaseIdleOwner(ctx context.Context) error {
	if (r.post != nil || r.portable) && r.observed.Owner != "" && !r.released.Load() {
		if ctx.Err() != nil || r.releaseIdleReader() != nil || r.waitForRelease(ctx) == nil {
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=handoff_conflict attempt=%s", r.attempt)
			return ErrOpenAIWSReconnectRejected
		}
		logOpenAIWSModeInfo("ingress_ws_reconnect outcome=idle_released attempt=%s", r.attempt)
	}
	return nil
}

// Run through the normal sticky account checks on both scheduler variants.
// All egress acquisitions, including queue polls, must require the same route.
func (s *OpenAIGatewayService) selectBoundResponsesAccount(ctx context.Context, route *openAIWSReconnectRoute, req OpenAIAccountScheduleRequest) (*AccountSelectionResult, OpenAIAccountScheduleDecision, error) {
	decision := OpenAIAccountScheduleDecision{Layer: openAIAccountScheduleLayerSessionSticky}
	if s.checkChannelPricingRestriction(ctx, req.GroupID, req.RequestedModel) {
		logOpenAIWSModeInfo("ingress_ws_reconnect outcome=channel_restricted attempt=%s", route.attempt)
		return nil, decision, ErrOpenAIWSReconnectRejected
	}
	if err := route.releaseIdleOwner(ctx); err != nil {
		return nil, decision, err
	}
	req.StickyAccountID = route.pin.AccountID
	req.SessionHash = route.key.sessionHash
	req.DisableStickyEscape = true
	req.PreserveStickyBinding = true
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
		return nil, decision, s.boundResponsesFailure(ctx, route, err)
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
			return nil, decision, s.boundResponsesFailure(ctx, route, ErrAccountEgressNoRoute)
		} else {
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=binding_unavailable attempt=%s", route.attempt)
		}
		// Never infer a cooldown from a mismatched lease or account.
		if selected.Account.ID == route.pin.AccountID && selected.Account.SelectedEgress != nil &&
			selected.Account.SelectedEgress.BindingID == route.pin.bindingID() {
			return nil, decision, s.boundResponsesFailure(ctx, route, ErrAccountEgressNoRoute)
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
	if !isBoundResponsesCandidate(ctx, account) {
		return false
	}
	r := openAIWSReconnectFromContext(ctx)
	if r == nil || r.pin.AccountID == 0 || account.ID == r.pin.AccountID {
		return true
	}
	if !r.canMove() {
		return false
	}
	if r.post != nil {
		return true
	}
	if !accountSupportsEgressPoolRuntime(account) || account.EgressMode != EgressModePool {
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
