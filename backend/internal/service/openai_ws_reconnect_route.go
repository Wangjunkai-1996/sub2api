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

// These refusals apply to this admission only. Neither is proof that an
// earlier generation stopped, nor permission to resubmit it on another lane.
var ErrResponsesRouteRead = fmt.Errorf("route read failed: %w", ErrOpenAIWSReconnectRejected)
var ErrResponsesOwnerUnresolved = fmt.Errorf("previous connection not released: %w", ErrOpenAIWSReconnectRejected)
var ErrResponsesInvalidHistory = fmt.Errorf("invalid inline history: %w", ErrOpenAIWSReconnectRejected)

func invalidHistoryLabel(reason string) bool {
	return reason == "invalid_item_id" || reason == "duplicate_item_id"
}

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
	preserveInput    bool
	freshBlock       string
	freshDetail      string
	resumeInput      []byte // verified through the last tool result, excluding follow-up instructions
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
		if r.post.replayInput == nil && (r.history.publicThrough > 0 || r.history.publicClean > 0) {
			r.post.replayInput = frame
		}
	}
	if r.needsFrameProof() {
		r.checkedFrame = sha256.Sum256(bytes.TrimSpace(frame))
	}
	return context.WithValue(ctx, openAIWSReconnectRouteKey{}, r)
}

func (r *openAIWSReconnectRoute) needsFrameProof() bool {
	return r != nil && r.post == nil && (r.portable || r.pinnedBatch != "" || r.preserveInput)
}

func (r *openAIWSReconnectRoute) checked(raw []byte) bool {
	return r.needsFrameProof() && r.checkedFrame == sha256.Sum256(raw)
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

// Only a confirmed original binding can accept extra inline item labels.
// No initial-question exemption: the old transcript must contain an answer
// and end with a distinct user request, never an unverified tool result.
func newWSOriginCheck(pinned bool) openAIWSHistoryCheck {
	return openAIWSHistoryCheck{pinned: pinned, boundLabels: pinned, originalTask: pinned}
}

func (check *openAIWSHistoryCheck) keepOriginInput() bool {
	return check.inline || check.usedBoundLabel || check.publicDecorated
}

// A distinct task with independent input may open a clean socket on the
// exact attempted binding. No migration, old socket or turn state is safe.
func (r *openAIWSReconnectRoute) admitFreshTurn(c *gin.Context, frame []byte, thread string) bool {
	pin, ok := r.observed.distinctTurnBinding(c, frame, thread)
	if !ok {
		return false
	}
	stopped := strings.Contains(r.observed.Revision, "/interrupted/")
	pinned := !stopped && r.observed.bindingID() == pin.bindingID()
	check := newWSOriginCheck(pinned)
	check.afterStop = stopped
	if reason := check.rejection(frame, "", ""); reason != "" {
		r.freshBlock, r.freshDetail = reason, check.itemDetail
		return false
	}
	r.preserveInput = check.keepOriginInput()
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
	if len(s.responsesEgress) != 0 {
		ctx = context.WithValue(ctx, responsesEgressKey{}, &responsesPlan{routes: s.responsesEgress})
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

func (cur OpenAIWSSessionRoute) hasResponsesState() bool {
	return cur.stateless() || cur.managedHistory() || strings.HasPrefix(cur.Owner, "responses/") || cur.pendingTurn()
}

func (cur OpenAIWSSessionRoute) unreleasedLegacyOwner() bool {
	_, legacy := cur.legacyVersion()
	return cur.Owner != "" && legacy
}

// Keep the original frame and its classification together. A shortened
// proof may only be used to check the pending calls, never as the request.
type responsesRequest struct {
	frame               []byte
	thread, turn        string
	stateless, lateHTTP bool
	tail                responsesToolTail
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
	route.legacyDispatch = s.cfg.Gateway.OpenAIWS.NativeRouteManaged

	// An unrelated POST has no claim on an old WS receipt. A full history
	// carrying a pending batch, however, remains subject to that receipt
	// even when the client assigned a different turn ID.
	nativeBatch := current.confirmed() && !current.stateless() && strings.Contains(current.Revision, "/tools/")
	req := responsesRequest{frame: frame, thread: thread, turn: turn, stateless: stateless}
	if stateless && (strings.HasPrefix(current.Owner, "responses/") || strings.Contains(current.Revision, "/tools/") || current.pendingTurn()) {
		req.tail = inspectResponsesTail(frame)
	}
	if post {
		if route.legacyDispatch && !current.hasResponsesState() {
			if stateless && current.unreleasedLegacyOwner() {
				return ctx, ErrResponsesOwnerUnresolved
			}
			if !nativeBatch || independentResponsesQuestion(frame) {
				return ctx, nil
			}
			if !stateless {
				return ctx, ErrResponsesInvalidHistory
			}
		}
		if stateless && (current == (OpenAIWSSessionRoute{}) || (current.stateless() && !current.managedHistory() && !strings.Contains(current.Revision, "/tools/"))) {
			route.httpAffinityOnly = !independentResponsesQuestion(frame)
		}
		if stateless && strings.HasPrefix(current.Owner, "responses/") {
			if req.tail.results {
				if committed := route.awaitHTTPToolCommit(ctx, turn); committed != nil {
					current, route.observed, route.pin = *committed, *committed, *committed
					req.lateHTTP = true
				}
			} else if route.activeHTTPWrite(ctx, turn) {
				return ctx, ErrResponsesTurnActive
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
			return route.admitUnconfirmedHTTP(ctx, c, req)
		}
	}
	return s.admitResponsesHistory(ctx, c, route, req)
}

// Admission uses a single snapshot across both transports. A later
// ownership change invalidates it at claim, before any upstream write.
func (s *OpenAIGatewayService) admitResponsesHistory(ctx context.Context, c *gin.Context, route *openAIWSReconnectRoute, req responsesRequest) (context.Context, error) {
	frame, thread := req.frame, req.thread
	current, post := route.observed, route.post != nil
	key, store, attempt := route.key, route.store, route.attempt
	if current == (OpenAIWSSessionRoute{}) {
		// Old shared relay keys can only suggest a network path. Do not
		// import another user's socket, turn state, revision or owner.
		if base, _ := openAIWSBaseExecutionScope(c, frame, key.apiKeyID); base != key.sessionHash {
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
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=fresh_turn_not_sent attempt=%s %s input_reason=%s%s", route.attempt, wsObservedRoute(current, frame), route.freshBlock, route.freshDetail)
			if invalidHistoryLabel(route.freshBlock) && !endsInToolResult(frame) {
				return ctx, ErrResponsesInvalidHistory
			}
			return ctx, ErrOpenAIWSFreshTurnNotSent
		}
		logOpenAIWSModeInfo("ingress_ws_reconnect outcome=unconfirmed attempt=%s %s", route.attempt, wsObservedRoute(current, frame))
		return ctx, ErrOpenAIWSReconnectRejected
	}
	// A rolling restart can leave a reader on the original binding for a
	// few milliseconds. Only accept exactly what a new admission would see
	// after release. Never cancel the reader or promote a legacy revision.
	if current.Owner != "" && route.canAwaitPinnedRelease(c, frame, thread) {
		released, waitErr := route.waitForOwnerExit(ctx, "", "", time.Second)
		if waitErr != nil {
			return ctx, waitErr
		}
		if released == nil {
			return ctx, ErrResponsesOwnerUnresolved
		}
		route.released.Store(true)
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
	if batch != "" && (post || current.stateless()) && (!verified || !req.stateless || !verifiedResponsesClient(c, frame, req.turn)) {
		logOpenAIWSModeInfo("ingress_ws_reconnect outcome=batch_metadata_rejected post=%t receipt=%t", post, current.stateless())
		return ctx, ErrOpenAIWSReconnectRejected
	}
	if verified {
		if err := route.verifyCommittedHistory(req, version, batch); err != nil {
			return ctx, err
		}
		route.bridgeCandidate = !post && route.portable && batch == "" && s.openAIWSHTTPBridgeEnabled() &&
			s.cfg.Gateway.OpenAIWS.ModeRouterV2Enabled && s.httpUpstream != nil && openAIWSBridgeResumeInput(frame)
	} else if route.pin.bindingID() != "" {
		outcome := "unverified_history"
		if route.preserveInput {
			outcome = "origin_input"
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
			if current.unreleasedLegacyOwner() && req.stateless {
				return ctx, ErrResponsesOwnerUnresolved
			}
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

// A closed task can only grant affinity. Do not discard a still valid
// HTTP receipt, a cleanup boundary, or an active owner's claim.
func (r *openAIWSReconnectRoute) closedOriginTask(req responsesRequest, version, batch string) bool {
	cur := r.observed
	if r.post == nil || r.post.inputDigest.count == 0 || !req.stateless || req.lateHTTP || req.tail.results || cur.Owner != "" || cur.cleanupReceipt() != "" {
		return false
	}
	if cur.stateless() {
		if !cur.pinnedHistory() || batch == "" && new(responsesHistory).match(r.key.sessionHash, req.frame, version, -1) {
			return false
		}
	} else if batch == "" {
		return false
	}
	return closedHTTPTask(req.frame, req.turn, batch)
}

// Both transports use the same proof. Ignore an appended instruction only
// for matching the delivered calls. Send and commit the entire client frame.
func (r *openAIWSReconnectRoute) verifyCommittedHistory(req responsesRequest, version, batch string) error {
	frame, turn, tail := req.frame, req.turn, req.tail
	cur := r.observed
	note := tail.proof != nil && batch != "" && !strings.HasPrefix(batch, "stopped/")
	proof, expected := frame, batch
	if note {
		if !req.stateless || cur.Owner != "" {
			return ErrOpenAIWSReconnectRejected
		}
		prior, calls, ok := strings.Cut(batch, "/")
		if !ok || len(prior) != 64 {
			return ErrResponsesInvalidHistory
		}
		if _, err := hex.DecodeString(prior); err != nil {
			return ErrResponsesInvalidHistory
		}
		// Only a new user instruction can reopen a completed delivery.
		// Match every command, inline digest and result on its origin. A
		// result alone must still match the original turn exactly.
		if prior != openAIWSRouteTurnDigest(turn) {
			if !tail.user {
				return ErrResponsesInvalidHistory
			}
			expected = openAIWSRouteTurnDigest(turn) + "/" + calls
		}
		proof = tail.proof
	}
	if r.closedOriginTask(req, version, batch) {
		r.httpAffinityOnly = true
		return nil
	}
	if err := r.checkHistory(proof, version, expected, tail); err != nil {
		logOpenAIWSModeInfo("ingress_ws_reconnect outcome=history_rejected post=%t receipt=%t tools=%t", r.post != nil, cur.stateless(), batch != "")
		if batch != "" && cur.Owner == "" && (note || (!cur.stateless() && r.post != nil)) {
			return ErrResponsesInvalidHistory
		}
		return err
	}
	if req.lateHTTP || note {
		r.pinnedBatch, r.portable = batch, false
		r.history.pinnedOnly, r.history.onMove = true, 0
	}
	if note {
		r.resumeInput = proof
	}
	if r.post != nil {
		if batch != "" && tail.results {
			r.post.replayInput = proof
		}
		r.post.verifiedPinned = r.history.pinnedOnly && r.post.inputDigest.count > 0
	}
	return nil
}

// Keep target affinity separate from execution evidence. A preference alone
// can restrict an account but cannot certify its delivery or authorize a move.
func (r *openAIWSReconnectRoute) admitUnconfirmedHTTP(ctx context.Context, c *gin.Context, req responsesRequest) (context.Context, error) {
	frame, thread, stateless := req.frame, req.thread, req.stateless
	cur := r.observed
	marker := cur.dispatchMarker()
	same := strings.HasSuffix(cur.Revision, "/turn/"+openAIWSRouteTurnDigest(r.post.turnID))
	if cur.Owner != "" || same {
		// A well-formed marker for this turn proves an attempt, not its
		// transport or outcome. Do not infer permission to resend it.
		if cur.Owner == "" && marker.nonce != "" {
			logOpenAIWSModeInfo("responses_route outcome=previous_delivery_unknown attempt=%s same_turn=%t", r.attempt, same)
			return ctx, ErrResponsesTurnUncertain
		}
		logOpenAIWSModeInfo("responses_route outcome=unresolved_write active=%t http=%t same_turn=%t tool_tail=%t stateless=%t", cur.Owner != "", strings.HasPrefix(cur.Owner, "responses/"), same, endsInToolResult(frame), stateless)
		return ctx, ErrOpenAIWSReconnectRejected
	}
	// A legacy marker doesn't attest the transport. Only a different,
	// fully closed task on the exact previous binding can preserve input.
	if stateless && marker.nonce != "" && !marker.http && !cur.managedHistory() && cur.bindingID() != "" {
		preview := openAIWSReconnectRoute{observed: cur}
		if preview.admitFreshTurn(c, frame, thread) && preview.preserveInput {
			r.httpAffinityOnly, r.history.pinnedOnly = true, true
			r.post.verifiedPinned = r.post.inputDigest.count > 0
			return r.admitted(ctx, frame), nil
		}
	}
	check := openAIWSHistoryCheck{initial: true}
	reason := check.rejection(frame, "", "")
	if invalidHistoryLabel(reason) && cur.bindingID() != "" {
		logOpenAIWSModeInfo("responses_route outcome=invalid_history attempt=%s input_reason=%s%s", r.attempt, reason, check.itemDetail)
		return ctx, ErrResponsesInvalidHistory
	}
	valid := reason == ""
	independent := independentResponsesQuestion(frame) && valid
	// A distinct complete transcript may continue on a known origin. Do
	// not inherit a previous tool, an unverified cleanup or an old socket.
	origin := cur.idleLegacyBinding() || (marker.nativeOrigin && cur.cleanupReceipt() == "")
	if stateless && valid && !independent && origin {
		r.httpAffinityOnly = true
		return r.admitted(ctx, frame), nil
	}
	if (marker.http && !independent) || (cur.bindingID() != "" && (!valid || check.stripHistory || check.publicDecorated || (cur.managedHistory() && !independent))) {
		logOpenAIWSModeInfo("responses_route outcome=unconfirmed_history attempt=%s tool_tail=%t input_reason=%s%s", r.attempt, req.tail.results, reason, check.itemDetail)
		// A follow-up carrying unresolved results still depends on the
		// previous write, even if the client gave it another turn ID.
		if stateless && marker.nonce != "" && !valid && req.tail.results {
			return ctx, ErrResponsesTurnUncertain
		}
		return ctx, ErrOpenAIWSReconnectRejected
	}
	r.pin = OpenAIWSSessionRoute{}
	if !valid {
		r.post.inputDigest = responsesInputProof{}
	}
	return r.admitted(ctx, frame), nil
}

// A single admission path serves both transports. A native receipt proves
// the batch only. An HTTP receipt also certifies the prefix, verified below.
func (r *openAIWSReconnectRoute) checkHistory(frame []byte, version, batch string, tail responsesToolTail) error {
	stateless := r.observed.stateless()
	note := tail.proof != nil
	if receipt := r.observed.cleanupReceipt(); !stateless && receipt != "" &&
		!r.history.match(r.key.sessionHash, frame, receipt, -1) && (batch != "" || !independentResponsesQuestion(frame)) {
		return ErrOpenAIWSReconnectRejected
	}
	r.history.pinnedOnly = r.history.pinnedOnly || r.observed.pinnedHistory()
	tool := batch != "" && !strings.HasPrefix(batch, "stopped/")
	bound := stateless && r.post != nil && tool
	check := openAIWSHistoryCheck{initial: r.post != nil && batch == "" || stateless && batch != "", boundLabels: bound,
		publicTools: !stateless && r.post != nil && tool && !note}
	reason := check.rejection(frame, "", batch)
	r.portable = reason == ""
	prefix := check.prefixItems
	if r.portable && check.stripHistory {
		r.history.onMove = int(gjson.GetBytes(frame, "input.#").Int())
	}
	if reason != "" {
		if batch == "" || (!stateless && r.post == nil && !note) {
			if stateless && r.observed.managedHistory() && !r.history.match(r.key.sessionHash, frame, version, -1) {
				return ErrOpenAIWSReconnectRejected
			}
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=%s attempt=%s%s", reason, r.attempt, check.itemDetail)
			return nil
		}
		if !tool {
			return ErrOpenAIWSReconnectRejected
		}
		check = newWSOriginCheck(true)
		check.originalTask = !stateless
		check.boundLabels = !stateless || bound
		inline := strings.Contains(batch, "/inline/")
		check.strictEarlier = !stateless && !inline
		if bound && (reason == "invalid_history_item" || reason == "invalid_item_id") {
			check.deliveredPrefix = tail.boundary
			if inline {
				check.deliveredPrefix--
			}
			if check.deliveredPrefix <= 0 {
				return ErrOpenAIWSReconnectRejected
			}
		}
		if inline {
			if !check.pinnedTools(frame, batch) {
				return ErrOpenAIWSReconnectRejected
			}
		} else if why := check.rejection(frame, "", batch); why != "" || (!check.keepOriginInput() && check.deliveredPrefix == 0) {
			return ErrOpenAIWSReconnectRejected
		}
		prefix = check.prefixItems
		if inline {
			prefix--
		}
		if prefix <= 0 || check.deliveredPrefix != 0 && prefix != check.deliveredPrefix {
			return ErrOpenAIWSReconnectRejected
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
	if check.usedBoundLabel {
		r.pinnedBatch = batch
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

func (r *openAIWSReconnectRoute) canAwaitPinnedRelease(c *gin.Context, frame []byte, thread string) bool {
	cur := r.observed
	binding := cur.bindingID()
	id, legacy := cur.legacyVersion()
	if thread == "" || !legacy || id == "" || strings.Contains(id, "/") || cur.Owner == "" {
		return false
	}
	// Only native and managed bridge owners fence each business write.
	// A strict/legacy writer can release without publishing a new revision.
	parts := strings.Split(cur.Owner, "/")
	if len(parts) != 3 || (parts[0] != "native" && parts[0] != "bridge") || parts[1] != binding || parts[2] == "" {
		return false
	}
	if !openAIWSReconnectThreadMatches(c, frame, thread) || gjson.GetBytes(frame, "store").Type != gjson.False ||
		gjson.GetBytes(frame, "generate").Type == gjson.False {
		return false
	}
	// The writer must release exactly this revision. A stale slot, a
	// changed target or a different owner can never qualify by timing out.
	check := newWSOriginCheck(openAIWSReconnectTurnID(frame) != "")
	if check.rejection(frame, "", "") != "" {
		return false
	}
	r.preserveInput = check.keepOriginInput()
	return true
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
	return r != nil && (r.freshTurn || r.preserveInput || r.pinnedBatch != "" || (r.portable && r.observed.stateless()))
}

// Split off user instructions only for proof and replay checks. Never
// truncate the dispatched input. A single same-turn developer note is
// also valid. A mixture of roles or re-used note IDs is ambiguous.
type responsesToolTail struct {
	results, user bool
	proof         []byte
	boundary      int
}

func inspectResponsesTail(frame []byte) responsesToolTail {
	input := parseRawJSONView(frame).Get("input")
	items := input.Array()
	end := len(items)
	notes := make(map[string]bool)
	for end > 0 && !isResponsesToolResult(items[end-1]) {
		x := items[end-1]
		role, id := x.Get("role").Str, x.Get("id").Str
		if !responsesPlainNote(x) || notes[id] || (role != "user" && (role != "developer" || end != len(items))) {
			return responsesToolTail{}
		}
		if id != "" {
			notes[id] = true
		}
		end--
	}
	if end == 0 {
		return responsesToolTail{}
	}
	t := responsesToolTail{results: true}
	first := end
	for first > 0 && isResponsesToolResult(items[first-1]) {
		first--
	}
	if outputs := end - first; outputs <= 16 && first > outputs {
		t.boundary = first - outputs
	}
	if end < len(items) {
		t.user = items[end].Get("role").Str == "user"
		if end+1 < len(items) && items[len(items)-1].Get("role").Str != "user" {
			return responsesToolTail{}
		}
		prefix := make([]string, 0, end)
		for _, x := range items[:end] {
			if notes[x.Get("id").Str] {
				return responsesToolTail{}
			}
			prefix = append(prefix, x.Raw)
		}
		t.proof = replaceOpenAIRawInput(frame, input, prefix)
	}
	return t
}

func responsesPlainNote(item gjson.Result) bool {
	if !openAIWSOnlyFields(item, "type", "id", "role", "content") || hasDuplicateJSONObjectKeys(item) ||
		(item.Get("type").Exists() && item.Get("type").Str != "message") ||
		(item.Get("id").Exists() && responsesItemLabel(item) != portableLabel) {
		return false
	}
	text := item.Get("content")
	if text.IsArray() && text.Get("#").Int() == 1 {
		part := text.Get("0")
		if !openAIWSOnlyFields(part, "type", "text") || hasDuplicateJSONObjectKeys(part) || part.Get("type").Str != "input_text" {
			return false
		}
		text = part.Get("text")
	}
	return text.Type == gjson.String && strings.TrimSpace(text.Str) != ""
}

func isResponsesToolResult(item gjson.Result) bool {
	kind := item.Get("type").Str
	return kind == "function_call_output" || kind == "custom_tool_call_output"
}

func endsInToolResult(frame []byte) bool {
	var last gjson.Result
	parseRawJSONView(frame).Get("input").ForEach(func(_, item gjson.Result) bool { last = item; return true })
	return isResponsesToolResult(last)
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
		completed, _ = r.waitForOwnerExit(ctx, "", "", 400*time.Millisecond)
	} else {
		target, nonce := r.observed.httpToolWrite(digest)
		if nonce == "" {
			return nil
		}
		completed, _ = r.waitForOwnerExit(ctx, "responses/"+target+"/"+nonce+"/", target, 400*time.Millisecond)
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
	committed, _ := r.waitForOwnerExit(ctx, prefix, r.observed.bindingID(), 400*time.Millisecond)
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
	released, _ := r.waitForOwnerExit(ctx, "", "", 400*time.Millisecond)
	if released != nil {
		r.released.Store(true)
	}
	return released
}

func (r *openAIWSReconnectRoute) waitForOwnerExit(parent context.Context, toolPrefix, commitBinding string, limit time.Duration) (*OpenAIWSSessionRoute, error) {
	ctx, cancel := context.WithTimeout(parent, limit)
	defer cancel()
	expected := r.observed
	expected.Owner = ""
	var seenCommit string
	for delay := 10 * time.Millisecond; ctx.Err() == nil; delay = min(delay*2, 80*time.Millisecond) {
		cur, err := r.store.readReconnectRoute(ctx, r.key)
		if parent.Err() != nil {
			return nil, fmt.Errorf("%w: %w", ErrOpenAIWSReconnectRejected, parent.Err())
		}
		if err != nil {
			return nil, fmt.Errorf("%w: %w", ErrResponsesRouteRead, err)
		}
		if ctx.Err() != nil {
			return nil, nil
		}
		if toolPrefix != "" && strings.HasPrefix(cur.Revision, toolPrefix) {
			if cur.bindingID() != commitBinding || (cur.Owner != "" && cur.Owner != r.observed.Owner) ||
				(seenCommit != "" && cur.Revision != seenCommit) {
				return nil, ErrOpenAIWSReconnectRejected
			}
			seenCommit = cur.Revision
			if cur.Owner == "" {
				return &cur, nil
			}
		} else if seenCommit != "" || cur != r.observed || cur.Owner == "" {
			if toolPrefix == "" && cur == expected {
				return &cur, nil
			}
			return nil, ErrOpenAIWSReconnectRejected
		}
		select {
		case <-ctx.Done():
			return nil, nil
		case <-time.After(delay):
		}
	}
	return nil, nil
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
	same := selected != nil && selected.Account != nil && selected.Account.ID == route.pin.AccountID &&
		selected.Account.SelectedEgress != nil && selected.Account.SelectedEgress.BindingID == route.pin.bindingID()
	if !same || !selected.Acquired || s.isOpenAIProxyStreamQuarantined(ctx, selected.Account) {
		if selected != nil && selected.ReleaseFunc != nil {
			selected.ReleaseFunc()
		}
		if selected == nil || selected.Account == nil {
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=original_unavailable attempt=%s", route.attempt)
		} else {
			logOpenAIWSModeInfo("ingress_ws_reconnect outcome=binding_unavailable attempt=%s", route.attempt)
			if !same {
				return nil, decision, ErrAccountEgressNoRoute
			}
		}
		return nil, decision, s.boundResponsesFailure(ctx, route, ErrAccountEgressNoRoute)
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
