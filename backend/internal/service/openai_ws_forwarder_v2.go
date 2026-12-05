package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/util/responseheaders"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

func (s *OpenAIGatewayService) forwardOpenAIWSV2(
	ctx context.Context,
	c *gin.Context,
	account *Account,
	reqBody map[string]any,
	clientPromptCacheKey string,
	executionScope string,
	token string,
	decision OpenAIWSProtocolDecision,
	isCodexCLI bool,
	reqStream bool,
	imageIntent bool,
	originalModel string,
	mappedModel string,
	startTime time.Time,
	attempt int,
	lastFailureReason string,
	agentTaskRecoveryTried *bool,
) (result *OpenAIForwardResult, returnErr error) {
	if s == nil || account == nil {
		return nil, wrapOpenAIWSFallback("invalid_state", errors.New("service or account is nil"))
	}
	codexTurn := decision.Reason == codexOAuthTransportReason
	native := GetOpenAIClientTransport(c) == OpenAIClientTransportWS
	generate, hasGenerate := reqBody["generate"].(bool)
	explicitPrewarm := codexTurn && native && hasGenerate && !generate
	confirmedPrewarm := false
	sharedRelay := currentCodexTurn(c).signedSharedRelay()
	businessSent := false
	resolved := false
	var partialResult func() *OpenAIForwardResult
	defer func() {
		if codexTurn && businessSent && !resolved && returnErr != nil {
			if result == nil && partialResult != nil {
				result = partialResult()
			}
			returnErr = fmt.Errorf("%w: %v", ErrCodexUpstreamExecutionUncertain, returnErr)
		}
	}()
	clientLifecycleCtx := ctx
	ctx = ContextWithSelectedAccountEgress(ctx, account)
	ctx, releaseProbe := openAI429ProbeContext(ctx, account)
	defer releaseProbe()
	if account.SelectedEgress != nil && account.SelectedEgress.Lease != nil {
		releaseUse, useErr := account.SelectedEgress.Lease.AcquireUse()
		if useErr != nil {
			return nil, wrapOpenAIWSFallback("egress_lease", useErr)
		}
		defer releaseUse()
	}
	responseModelObserver := &upstreamResponseModelObserver{}

	wsURL, err := s.buildOpenAIResponsesWSURL(account)
	if err != nil {
		return nil, wrapOpenAIWSFallback("build_ws_url", err)
	}
	wsHost := "-"
	wsPath := "-"
	if parsed, parseErr := url.Parse(wsURL); parseErr == nil && parsed != nil {
		if h := strings.TrimSpace(parsed.Host); h != "" {
			wsHost = normalizeOpenAIWSLogValue(h)
		}
		if p := strings.TrimSpace(parsed.Path); p != "" {
			wsPath = normalizeOpenAIWSLogValue(p)
		}
	}
	logOpenAIWSModeDebug(
		"dial_target account_id=%d account_type=%s ws_host=%s ws_path=%s",
		account.ID,
		account.Type,
		wsHost,
		wsPath,
	)

	payload := s.buildOpenAIWSCreatePayload(reqBody, account)
	payloadAttempt := attempt
	if codexTurn {
		payloadAttempt = 1
	}
	payloadStrategy, removedKeys := applyOpenAIWSRetryPayloadStrategy(payload, payloadAttempt)
	turnState := ""
	turnMetadata := ""
	if c != nil && c.Request != nil {
		turnState = strings.TrimSpace(c.GetHeader(openAIWSTurnStateHeader))
		turnMetadata = strings.TrimSpace(c.GetHeader(openAIWSTurnMetadataHeader))
	}
	if codexTurn {
		turnState = s.authorizedCodexEcho(ctx, c, account)
		if t := currentCodexTurn(c); t != nil {
			t.acceptedEcho = turnState
			// Forward receives the current create body. Its frame-local metadata
			// has already been projected through the account identity policy.
			if t.socket != nil {
				turnMetadata = ""
				if meta, ok := payload["client_metadata"].(map[string]any); ok {
					turnMetadata, _ = meta[openAIWSTurnMetadataHeader].(string)
				}
			}
		}
	}
	setOpenAIWSTurnMetadata(payload, turnMetadata)
	applyStagedCodexFingerprintClientMetadata(c, account, payload)
	previousResponseID := openAIWSPayloadString(payload, "previous_response_id")
	previousResponseIDKind := ClassifyOpenAIPreviousResponseIDKind(previousResponseID)
	promptCacheKey := strings.TrimSpace(clientPromptCacheKey)
	if promptCacheKey == "" {
		// Fingerprint convergence may inject a default key when the client did
		// not send one; retain that fallback without replacing an explicit raw key.
		promptCacheKey = openAIWSPayloadString(payload, "prompt_cache_key")
	}
	_, hasTools := payload["tools"]
	debugEnabled := !codexTurn && isOpenAIWSModeDebugEnabled()
	payloadBytes := -1
	resolvePayloadBytes := func() int {
		if payloadBytes >= 0 {
			return payloadBytes
		}
		payloadBytes = len(payloadAsJSONBytes(payload))
		return payloadBytes
	}
	streamValue := "-"
	if raw, ok := payload["stream"]; ok {
		streamValue = normalizeOpenAIWSLogValue(strings.TrimSpace(fmt.Sprintf("%v", raw)))
	}
	payloadEventType := openAIWSPayloadString(payload, "type")
	if payloadEventType == "" {
		payloadEventType = "response.create"
	}
	if !codexTurn && s.shouldEmitOpenAIWSPayloadSchema(attempt) {
		logOpenAIWSModeInfo(
			"[debug] payload_schema account_id=%d attempt=%d event=%s payload_keys=%s payload_bytes=%d payload_key_sizes=%s input_summary=%s stream=%s payload_strategy=%s removed_keys=%s has_previous_response_id=%v has_prompt_cache_key=%v has_tools=%v",
			account.ID,
			attempt,
			payloadEventType,
			normalizeOpenAIWSLogValue(strings.Join(sortedKeys(payload), ",")),
			resolvePayloadBytes(),
			normalizeOpenAIWSLogValue(summarizeOpenAIWSPayloadKeySizes(payload, openAIWSPayloadKeySizeTopN)),
			normalizeOpenAIWSLogValue(summarizeOpenAIWSInput(payload["input"])),
			streamValue,
			normalizeOpenAIWSLogValue(payloadStrategy),
			normalizeOpenAIWSLogValue(strings.Join(removedKeys, ",")),
			previousResponseID != "",
			promptCacheKey != "",
			hasTools,
		)
	}

	stateStore := s.getOpenAIWSStateStore()
	groupID := getOpenAIGroupIDFromContext(c)
	sessionHash := s.GenerateSessionHash(c, nil)
	if sessionHash == "" {
		var legacySessionHash string
		sessionHash, legacySessionHash = openAIWSSessionHashesFromID(promptCacheKey)
		attachOpenAILegacySessionHashToGin(c, legacySessionHash)
	}
	// 与 WS 接入路径共用执行作用域：codex 多智能体共用 session-id，turn state 与
	// store=false 的连接绑定必须按线程隔离，同一线程在两条路径之间也才能共享状态。
	// 作用域由 Forward 从改写前的原始请求算出后传入，reqBody 此时已带账号 namespace。
	if executionScope = strings.TrimSpace(executionScope); executionScope != "" {
		sessionHash = executionScope
	}
	if codexTurn {
		sessionHash = codexOAuthSessionScope(c, executionScope)
	}
	if !codexTurn && turnState == "" && stateStore != nil && sessionHash != "" {
		if savedTurnState, ok := stateStore.GetSessionTurnState(groupID, sessionHash); ok {
			turnState = savedTurnState
		}
	}
	preferredConnID := ""
	if stateStore != nil && previousResponseID != "" {
		if connID, ok := stateStore.GetResponseConn(CodexOAuthRoutingParent(c, previousResponseID)); ok {
			preferredConnID = connID
		}
	}
	storeDisabled := s.isOpenAIWSStoreDisabledInRequest(reqBody, account)
	if stateStore != nil && storeDisabled && previousResponseID == "" && sessionHash != "" {
		if connID, ok := stateStore.GetSessionConn(groupID, sessionHash); ok {
			preferredConnID = connID
		}
	}
	storeDisabledConnMode := s.openAIWSStoreDisabledConnMode()
	forceNewConnByPolicy := shouldForceNewConnOnStoreDisabled(storeDisabledConnMode, lastFailureReason)
	forceNewConn := forceNewConnByPolicy && storeDisabled && previousResponseID == "" && sessionHash != "" && preferredConnID == ""
	if codexTurn {
		forceNewConn = preferredConnID == ""
	}
	wsHeaders, sessionResolution, buildHdrErr := s.buildOpenAIWSHeaders(
		ctx,
		c,
		account,
		token,
		decision,
		isCodexCLI,
		turnState,
		turnMetadata,
		promptCacheKey,
		openAIWSPayloadString(payload, "model"),
		openAIWSPayloadString(payload, "service_tier"),
	)
	if buildHdrErr != nil {
		return nil, fmt.Errorf("build ws headers: %w", buildHdrErr)
	}
	if !codexTurn {
		logOpenAIWSModeDebug(
			"acquire_start account_id=%d account_type=%s transport=%s preferred_conn_id=%s has_previous_response_id=%v session_hash=%s has_turn_state=%v turn_state_len=%d has_turn_metadata=%v turn_metadata_len=%d store_disabled=%v store_disabled_conn_mode=%s retry_last_reason=%s force_new_conn=%v header_user_agent=%s header_openai_beta=%s header_originator=%s header_accept_language=%s header_session_id=%s header_conversation_id=%s session_id_source=%s conversation_id_source=%s has_prompt_cache_key=%v has_chatgpt_account_id=%v has_authorization=%v has_session_id=%v has_conversation_id=%v proxy_enabled=%v",
			account.ID,
			account.Type,
			normalizeOpenAIWSLogValue(string(decision.Transport)),
			truncateOpenAIWSLogValue(preferredConnID, openAIWSIDValueMaxLen),
			previousResponseID != "",
			truncateOpenAIWSLogValue(sessionHash, 12),
			turnState != "",
			len(turnState),
			turnMetadata != "",
			len(turnMetadata),
			storeDisabled,
			normalizeOpenAIWSLogValue(storeDisabledConnMode),
			truncateOpenAIWSLogValue(lastFailureReason, openAIWSLogValueMaxLen),
			forceNewConn,
			openAIWSHeaderValueForLog(wsHeaders, "user-agent"),
			openAIWSHeaderValueForLog(wsHeaders, "openai-beta"),
			openAIWSHeaderValueForLog(wsHeaders, "originator"),
			openAIWSHeaderValueForLog(wsHeaders, "accept-language"),
			openAIWSHeaderValueForLog(wsHeaders, "session_id"),
			openAIWSHeaderValueForLog(wsHeaders, "conversation_id"),
			normalizeOpenAIWSLogValue(sessionResolution.SessionSource),
			normalizeOpenAIWSLogValue(sessionResolution.ConversationSource),
			promptCacheKey != "",
			hasOpenAIWSHeader(wsHeaders, "chatgpt-account-id"),
			hasOpenAIWSHeader(wsHeaders, "authorization"),
			hasOpenAIWSHeader(wsHeaders, "session_id"),
			hasOpenAIWSHeader(wsHeaders, "conversation_id"),
			account.ProxyID != nil && account.Proxy != nil,
		)
	}

	acquireCtx, acquireCancel := context.WithTimeout(ctx, s.openAIWSAcquireTimeout())
	defer acquireCancel()
	observation := codexObservationFrom(ctx)
	acquireStarted := time.Now()
	if observation != nil {
		observation.transport = OpenAIUpstreamTransportResponsesWebsocketV2
		observation.acquires++
	}

	acquireReq := openAIWSAcquireRequest{
		Account: account,
		WSURL:   wsURL,
		Headers: wsHeaders,
		RequiredBindingID: func() string {
			if account.SelectedEgress == nil {
				return ""
			}
			return strings.TrimSpace(account.SelectedEgress.BindingID)
		}(),
		HeadersFactory: func(factoryCtx context.Context, headers http.Header) (http.Header, error) {
			return s.refreshOpenAIAgentIdentityHeaders(factoryCtx, account, headers)
		},
		PreferredConnID:    preferredConnID,
		ForcePreferredConn: codexTurn && preferredConnID != "",
		ForceNewConn:       forceNewConn,
		ProxyURL: func() string {
			if account.ProxyID != nil && account.Proxy != nil {
				return account.Proxy.URL()
			}
			return ""
		}(),
	}
	lease, err := s.getOpenAIWSConnPool().Acquire(acquireCtx, acquireReq)
	// Stale affinity may move only to a fresh socket. Preparation must still
	// prove independently executable history on any replacement connection.
	if codexTurn && acquireReq.ForcePreferredConn && errors.Is(err, errOpenAIWSPreferredConnUnavailable) && ctx.Err() == nil {
		acquireReq.PreferredConnID = ""
		acquireReq.ForcePreferredConn = false
		acquireReq.ForceNewConn = true
		if observation != nil {
			observation.acquires++
		}
		lease, err = s.getOpenAIWSConnPool().Acquire(acquireCtx, acquireReq)
	}
	if err != nil {
		if observation != nil {
			observation.acquireTime += time.Since(acquireStarted)
		}
		var agentDialErr *openAIWSDialError
		if s.isAgentIdentityAccount(ctx, account) && errors.As(err, &agentDialErr) && isAgentIdentityTaskInvalidWSDialError(agentDialErr) && agentTaskRecoveryTried != nil && !*agentTaskRecoveryTried {
			*agentTaskRecoveryTried = true
			if recoveryErr := s.recoverAgentIdentityTask(ctx, account, account.GetCredential("task_id")); recoveryErr != nil {
				return nil, fmt.Errorf("agent identity task recovery failed: %w", recoveryErr)
			}
			return nil, &agentIdentityTaskRecoveredError{}
		}
		s.handleOpenAIWSDialTransientFailure(ctx, account, mappedModel, err)
		dialStatus, dialClass, dialCloseStatus, dialCloseReason, dialRespServer, dialRespVia, dialRespCFRay, dialRespReqID := summarizeOpenAIWSDialError(err)
		logOpenAIWSModeInfo(
			"acquire_fail account_id=%d account_type=%s transport=%s reason=%s dial_status=%d dial_class=%s dial_close_status=%s dial_close_reason=%s dial_resp_server=%s dial_resp_via=%s dial_resp_cf_ray=%s dial_resp_x_request_id=%s cause=%s preferred_conn_id=%s force_new_conn=%v ws_host=%s ws_path=%s proxy_enabled=%v",
			account.ID,
			account.Type,
			normalizeOpenAIWSLogValue(string(decision.Transport)),
			normalizeOpenAIWSLogValue(classifyOpenAIWSAcquireError(err)),
			dialStatus,
			dialClass,
			dialCloseStatus,
			truncateOpenAIWSLogValue(dialCloseReason, openAIWSHeaderValueMaxLen),
			dialRespServer,
			dialRespVia,
			dialRespCFRay,
			dialRespReqID,
			truncateOpenAIWSLogValue(err.Error(), openAIWSLogValueMaxLen),
			truncateOpenAIWSLogValue(preferredConnID, openAIWSIDValueMaxLen),
			forceNewConn,
			wsHost,
			wsPath,
			account.ProxyID != nil && account.Proxy != nil,
		)
		var dialErr *openAIWSDialError
		if codexTurn && errors.As(err, &dialErr) && dialErr.StatusCode == http.StatusUnauthorized {
			return nil, newOpenAIAccountCredentialFailover(c, account, errors.New("Codex WebSocket credential rejected"))
		}
		if errors.As(err, &dialErr) && dialErr != nil && dialErr.StatusCode == http.StatusTooManyRequests {
			s.persistOpenAIWSRateLimitSignal(ctx, account, dialErr.ResponseHeaders, nil, "rate_limit_exceeded", "rate_limit_error", strings.TrimSpace(err.Error()), mappedModel)
		}
		if codexTurn && errors.As(err, &dialErr) && dialErr.StatusCode == http.StatusTooManyRequests {
			return nil, s.newOpenAIWSRateLimitFailoverError(account, dialErr.ResponseHeaders, nil, "OpenAI rate limit exceeded")
		}
		failure := wrapOpenAIWSFallback(classifyOpenAIWSAcquireError(err), err)
		if codexTurn {
			if _, retryable := classifyOpenAIWSReconnectReason(failure); retryable {
				return nil, &codexOAuthBeforeDispatchError{failure}
			}
		}
		return nil, failure
	}
	// cleanExit 标记正常终端事件退出，此时上游不会再发送帧，连接可安全归还复用。
	// 所有异常路径（读写错误、error 事件等）已在各自分支中提前调用 MarkBroken，
	// 因此 defer 中只需处理正常退出时不 MarkBroken 即可。
	cleanExit := false
	defer func() {
		if !cleanExit {
			lease.MarkBroken()
		}
		lease.Release()
	}()
	connID := strings.TrimSpace(lease.ConnID())
	if observation != nil {
		observation.reused = lease.Reused()
		observation.acquireTime += time.Since(acquireStarted)
	}
	responseHeaders := lease.HandshakeHeaders()
	if codexTurn && lease.Reused() {
		responseHeaders = nil
	}
	if codexTurn && !lease.Reused() && lease.conn != nil {
		s.observeCodexOAuthRateLimitHeaders(ctx, account, lease.HandshakeHeaders(), lease.conn.createdAt())
	}
	logOpenAIWSModeDebug(
		"connected account_id=%d account_type=%s transport=%s conn_id=%s conn_reused=%v conn_idle_ms=%d conn_age_ms=%d upstream_pings=%d conn_pick_ms=%d queue_wait_ms=%d has_previous_response_id=%v",
		account.ID,
		account.Type,
		normalizeOpenAIWSLogValue(string(decision.Transport)),
		connID,
		lease.Reused(),
		lease.IdleBefore().Milliseconds(),
		lease.AgeBefore().Milliseconds(),
		lease.UpstreamPingCount(),
		lease.ConnPickDuration().Milliseconds(),
		lease.QueueWaitDuration().Milliseconds(),
		previousResponseID != "",
	)
	if !codexTurn && previousResponseID != "" {
		logOpenAIWSModeInfo(
			"continuation_probe account_id=%d account_type=%s conn_id=%s previous_response_id=%s previous_response_id_kind=%s preferred_conn_id=%s conn_reused=%v store_disabled=%v session_hash=%s header_session_id=%s header_conversation_id=%s session_id_source=%s conversation_id_source=%s has_turn_state=%v turn_state_len=%d has_prompt_cache_key=%v",
			account.ID,
			account.Type,
			truncateOpenAIWSLogValue(connID, openAIWSIDValueMaxLen),
			truncateOpenAIWSLogValue(previousResponseID, openAIWSIDValueMaxLen),
			normalizeOpenAIWSLogValue(previousResponseIDKind),
			truncateOpenAIWSLogValue(preferredConnID, openAIWSIDValueMaxLen),
			lease.Reused(),
			storeDisabled,
			truncateOpenAIWSLogValue(sessionHash, 12),
			openAIWSHeaderValueForLog(wsHeaders, "session_id"),
			openAIWSHeaderValueForLog(wsHeaders, "conversation_id"),
			normalizeOpenAIWSLogValue(sessionResolution.SessionSource),
			normalizeOpenAIWSLogValue(sessionResolution.ConversationSource),
			turnState != "",
			len(turnState),
			promptCacheKey != "",
		)
	}
	if c != nil {
		SetOpsLatencyMs(c, OpsOpenAIWSConnPickMsKey, lease.ConnPickDuration().Milliseconds())
		SetOpsLatencyMs(c, OpsOpenAIWSQueueWaitMsKey, lease.QueueWaitDuration().Milliseconds())
		c.Set(OpsOpenAIWSConnReusedKey, lease.Reused())
		if connID != "" {
			c.Set(OpsOpenAIWSConnIDKey, connID)
		}
	}

	handshakeTurnState := strings.TrimSpace(lease.HandshakeHeader(openAIWSTurnStateHeader))
	logOpenAIWSModeDebug(
		"handshake account_id=%d conn_id=%s has_turn_state=%v turn_state_len=%d",
		account.ID,
		connID,
		handshakeTurnState != "",
		len(handshakeTurnState),
	)
	if codexTurn && !lease.Reused() {
		handshakeTurnState = singleCodexState(lease.HandshakeHeaders())
		s.observeCodexEcho(ctx, c, account, handshakeTurnState)
	}
	if handshakeTurnState != "" && (!codexTurn || !lease.Reused()) {
		if !codexTurn && stateStore != nil && sessionHash != "" {
			bindOpenAIWSTurnStateForAccount(stateStore, groupID, sessionHash, handshakeTurnState, s.openAIWSSessionStickyTTL(), account.ID)
		}
		if c != nil {
			c.Header(http.CanonicalHeaderKey(openAIWSTurnStateHeader), handshakeTurnState)
		}
	}

	if codexTurn {
		if t := currentCodexTurn(c); t != nil {
			t.physical = lease.conn
		}
		prepared, err := s.prepareCodexOAuthTurn(ctx, c, account, payloadAsJSONBytes(payload), connID)
		if err != nil {
			return nil, err
		}
		payload = nil
		if err := decodeOpenAIJSONUseNumber(prepared, &payload); err != nil {
			return nil, err
		}
		previousResponseID = openAIWSPayloadString(payload, "previous_response_id")
	}
	if !explicitPrewarm {
		var options []*string
		var warmID string
		if codexTurn {
			options = append(options, &warmID)
		}
		if err := s.performOpenAIWSGeneratePrewarm(ctx, lease, decision, payload, previousResponseID, reqBody, account, stateStore, groupID, options...); err != nil {
			if codexTurn {
				if _, retry := classifyOpenAIWSReconnectReason(err); retry {
					return nil, &codexOAuthBeforeDispatchError{err}
				}
			}
			return nil, err
		}
		if warmID != "" && codexOAuthWarmAnchorReusable(payload) {
			payload["previous_response_id"], payload["input"] = warmID, []any{}
		}
		if err := takeOpenAIModelDispatch(ctx, account.ID); err != nil {
			return nil, err
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	firstOutputStartedAt := time.Now()
	businessSent = !explicitPrewarm
	if observation != nil {
		if explicitPrewarm {
			observation.prewarms++
		} else {
			observation.creates++
		}
	}
	if err := lease.WriteJSONWithContextTimeout(ctx, payload, s.openAIWSWriteTimeout()); err != nil {
		if observation != nil {
			observation.wsFailureStage = "write"
		}
		lease.MarkBroken()
		logOpenAIWSModeInfo(
			"write_request_fail account_id=%d conn_id=%s cause=%s payload_bytes=%d",
			account.ID,
			connID,
			truncateOpenAIWSLogValue(err.Error(), openAIWSLogValueMaxLen),
			resolvePayloadBytes(),
		)
		return nil, wrapOpenAIWSFallback("write_request", err)
	}
	if observation != nil && businessSent {
		observation.businessWrites++
	}
	if debugEnabled {
		logOpenAIWSModeDebug(
			"write_request_sent account_id=%d conn_id=%s stream=%v payload_bytes=%d previous_response_id=%s",
			account.ID,
			connID,
			reqStream,
			resolvePayloadBytes(),
			truncateOpenAIWSLogValue(previousResponseID, openAIWSIDValueMaxLen),
		)
	}

	usage := &OpenAIUsage{}
	imageCounter := newOpenAIImageOutputCounter()
	var firstTokenMs *int
	responseID := ""
	responseRoutingBound := false
	bindResponseRouting := func() {
		if codexTurn || responseRoutingBound || strings.TrimSpace(responseID) == "" {
			return
		}
		responseRoutingBound = true
		s.bindOpenAIResponseRouting(ctx, c, account, responseID, lease.BindingID(), lease.ConnID())
	}
	var finalResponse []byte
	wroteDownstream := false
	needModelReplace := originalModel != mappedModel
	var mappedModelBytes []byte
	if needModelReplace && mappedModel != "" {
		mappedModelBytes = []byte(mappedModel)
	}
	bufferedStreamEvents := make([][]byte, 0, 4)
	eventCount := 0
	codexSawPossibleAcceptance := false
	codexAcceptedResponse := false
	var capacityTerminalDeadline time.Time
	tokenEventCount := 0
	terminalEventCount := 0
	bufferedEventCount := 0
	flushedBufferedEventCount := 0
	firstEventType := ""
	lastEventType := ""
	upstreamTerminalEvent := ""
	upstreamTerminalStatusCode := 0
	clientDisconnected := false
	clientDisconnectDrainStartedAt := time.Time{}
	readTimeout := s.openAIWSReadTimeout()
	firstOutputTimeout := time.Duration(0)
	firstOutputDeadline := time.Time{}
	if !imageIntent {
		firstOutputTimeout = s.openAITextFirstOutputTimeout()
		firstOutputDeadline = firstOutputStartedAt.Add(firstOutputTimeout)
	}
	reasoningEffort := ""
	if value := extractOpenAIReasoningEffort(reqBody, mappedModel, originalModel); value != nil {
		reasoningEffort = *value
	}
	firstUsableOutputObserved := false
	upstreamReadCtx := ctx
	drainOnClientCancel := codexTurn && businessSent && !native
	if drainOnClientCancel {
		upstreamReadCtx = withOpenAIWSReadCancellationDrain(ctx)
	}
	upstreamReadDetached := false
	var releaseDetachedRead func()
	defer func() {
		if releaseDetachedRead != nil {
			releaseDetachedRead()
		}
	}()
	clientRequestCanceled := func() bool {
		return clientLifecycleCtx != nil && errors.Is(clientLifecycleCtx.Err(), context.Canceled)
	}
	markClientDisconnected := func(cause string) {
		if clientDisconnected {
			return
		}
		clientDisconnected = true
		if observation != nil {
			observation.wsClientDisconnect = cause
		}
		clientDisconnectDrainStartedAt = time.Now()
		if !upstreamReadDetached {
			detached := context.WithoutCancel(ctx)
			if drainOnClientCancel {
				detached, releaseDetachedRead = codexOAuthDrainContext(ctx, account)
			}
			readCtx, releaseProbe := openAI429ProbeContext(detached, account)
			releaseRead := releaseDetachedRead
			releaseDetachedRead = func() {
				releaseProbe()
				if releaseRead != nil {
					releaseRead()
				}
			}
			upstreamReadCtx = readCtx
			upstreamReadDetached = true
		}
		logOpenAIWSModeInfo(
			"client_disconnected account_id=%d conn_id=%s cause=%s events=%d token_events=%d",
			account.ID,
			connID,
			cause,
			eventCount,
			tokenEventCount,
		)
	}
	markClientRequestCanceled := func() {
		if clientRequestCanceled() {
			markClientDisconnected("request_context_canceled")
		}
	}
	resultWithUsage := func() *OpenAIForwardResult {
		result := &OpenAIForwardResult{
			RequestID:                     responseID,
			ResponseID:                    responseID,
			Usage:                         *usage,
			Model:                         originalModel,
			UpstreamModel:                 mappedModel,
			UpstreamResponseModel:         responseModelObserver.Model(),
			UpstreamResponseModelConflict: responseModelObserver.Conflict(),
			UpstreamResponseServiceTier:   responseModelObserver.ServiceTier(),
			ImageCount:                    imageCounter.Count(),
			ImageOutputSizes:              imageCounter.Sizes(),
			ServiceTier:                   resolvedOpenAIUpstreamServiceTierFromObserver(responseModelObserver, extractOpenAIServiceTier(reqBody)),
			ReasoningEffort:               extractOpenAIReasoningEffort(reqBody, mappedModel, originalModel),
			RequestedReasoningEffort:      CanonicalRequestedReasoningEffortFromReqBody(reqBody, originalModel, mappedModel),
			Stream:                        reqStream,
			OpenAIWSMode:                  true,
			UpstreamTerminalEvent:         upstreamTerminalEvent,
			UpstreamTerminalStatusCode:    upstreamTerminalStatusCode,
			ResponseHeaders:               responseHeaders,
			Duration:                      time.Since(startTime),
			FirstTokenMs:                  firstTokenMs,
			ClientDisconnect:              clientDisconnected,
		}
		if codexTurn {
			result.CodexOAuthTurn = true
			result.CodexPrewarm = confirmedPrewarm
			result.ActualUpstreamTransport = OpenAIUpstreamTransportResponsesWebsocketV2
			result.OpenAIWSMode = native
			if lease.Reused() {
				result.ResponseHeaders = nil
			}
		}
		return result
	}
	partialResult = resultWithUsage
	var output codexOAuthOutput
	defer output.close()
	var preambleBudget ResponsesWSBridgeHistory
	defer func() { preambleBudget.Release(preambleBudget.bytes) }()
	var flusher http.Flusher
	if reqStream {
		if s.responseHeaderFilter != nil {
			responseheaders.WriteFilteredHeaders(c.Writer.Header(), http.Header{}, s.responseHeaderFilter)
		}
		c.Header("Content-Type", "text/event-stream")
		c.Header("Cache-Control", "no-cache")
		c.Header("Connection", "keep-alive")
		c.Header("X-Accel-Buffering", "no")
		f, ok := c.Writer.(http.Flusher)
		if !ok {
			lease.MarkBroken()
			return nil, wrapOpenAIWSFallback("streaming_not_supported", errors.New("streaming not supported"))
		}
		flusher = f
	}

	flushBatchSize := s.openAIWSEventFlushBatchSize()
	flushInterval := s.openAIWSEventFlushInterval()
	pendingFlushEvents := 0
	lastFlushAt := time.Now()
	flushStreamWriter := func(force bool) {
		if clientDisconnected || flusher == nil || pendingFlushEvents <= 0 {
			return
		}
		if !force && flushBatchSize > 1 && pendingFlushEvents < flushBatchSize {
			if flushInterval <= 0 || time.Since(lastFlushAt) < flushInterval {
				return
			}
		}
		flusher.Flush()
		pendingFlushEvents = 0
		lastFlushAt = time.Now()
	}
	emitStreamMessage := func(message []byte, forceFlush bool) {
		if clientDisconnected {
			return
		}
		if stripped, ok := stripOpenAISafetyReviewDetailsForClient(message); ok {
			message = stripped
		}
		bindResponseRouting()
		frame := make([]byte, 0, len(message)+8)
		frame = append(frame, "data: "...)
		frame = append(frame, message...)
		frame = append(frame, '\n', '\n')
		if codexTurn {
			frame = codexOAuthSSEFrame(message)
		}
		_, wErr := c.Writer.Write(frame)
		if wErr == nil {
			wroteDownstream = true
			pendingFlushEvents++
			flushStreamWriter(forceFlush)
			return
		}
		markClientDisconnected("downstream_write_error")
		logger.LegacyPrintf("service.openai_gateway", "[OpenAI WS Mode] client disconnected, continue draining upstream: account=%d", account.ID)
	}
	flushBufferedStreamEvents := func(reason string) {
		if len(bufferedStreamEvents) == 0 {
			return
		}
		flushed := len(bufferedStreamEvents)
		for _, buffered := range bufferedStreamEvents {
			emitStreamMessage(buffered, false)
		}
		if preambleBudget.bytes != 0 {
			clear(bufferedStreamEvents)
			preambleBudget.Release(preambleBudget.bytes)
		}
		bufferedStreamEvents = bufferedStreamEvents[:0]
		flushStreamWriter(true)
		flushedBufferedEventCount += flushed
		if debugEnabled {
			logOpenAIWSModeDebug(
				"buffer_flush account_id=%d conn_id=%s reason=%s flushed=%d total_flushed=%d client_disconnected=%v",
				account.ID,
				connID,
				truncateOpenAIWSLogValue(reason, openAIWSLogValueMaxLen),
				flushed,
				flushedBufferedEventCount,
				clientDisconnected,
			)
		}
	}
	firstOutputExpired := func() (*OpenAIForwardResult, error) {
		if observation != nil {
			observation.wsFailureStage = "first_output_timeout"
		}
		lease.MarkBroken()
		proxyID, proxyName := opsUpstreamWSProxyAttribution(account)
		failoverErr := s.newOpenAIFirstOutputTimeoutError(
			ctx, c, account, proxyID, proxyName, firstOutputStartedAt,
			originalModel, reasoningEffort,
			firstOutputTimeout, "websocket_first_usable_output", responseHeaders,
		)
		if codexTurn && businessSent {
			return resultWithUsage(), failoverErr
		}
		if !wroteDownstream {
			return nil, failoverErr
		}
		if reqStream && !clientDisconnected {
			failure := buildOpenAIResponseFailedSSE(responseID, originalModel, 0,
				[]byte(`{"error":{"code":"first_output_timeout"}}`),
				"Upstream produced no usable output before the deadline")
			if _, err := fmt.Fprint(c.Writer, failure); err != nil {
				markClientDisconnected("downstream_write_error")
			} else {
				flusher.Flush()
			}
		}
		MarkResponseCommitted(c)
		return resultWithUsage(), errors.New("upstream response failed: openai ws first usable output timeout after downstream output")
	}

	// Bound each pre-output read by the fixed attempt deadline. Once the client
	// disconnects, use the normal read timeout as a total drain budget.
	var pendingJSONDocuments [][]byte

readLoop:
	for {
		markClientRequestCanceled()
		waitingForCapacityTerminal := !capacityTerminalDeadline.IsZero()
		if waitingForCapacityTerminal && !time.Now().Before(capacityTerminalDeadline) {
			return resultWithUsage(), ErrCodexUpstreamExecutionUncertain
		}
		if !clientDisconnected && !firstOutputDeadline.IsZero() && !firstUsableOutputObserved && !time.Now().Before(firstOutputDeadline) {
			return firstOutputExpired()
		}
		var message []byte
		var readErr error
		readUsedDetachedContext := upstreamReadDetached
		if len(pendingJSONDocuments) > 0 {
			message = pendingJSONDocuments[0]
			pendingJSONDocuments = pendingJSONDocuments[1:]
		} else {
			currentReadTimeout := readTimeout
			if waitingForCapacityTerminal {
				currentReadTimeout = min(currentReadTimeout, time.Until(capacityTerminalDeadline))
			}
			if !clientDisconnected && !firstOutputDeadline.IsZero() && !firstUsableOutputObserved {
				if remaining := time.Until(firstOutputDeadline); remaining < currentReadTimeout {
					currentReadTimeout = remaining
				}
			}
			if clientDisconnected && !clientDisconnectDrainStartedAt.IsZero() {
				remaining := readTimeout - time.Since(clientDisconnectDrainStartedAt)
				if remaining <= 0 {
					if observation != nil {
						observation.wsFailureStage = "drain_timeout"
					}
					lease.MarkBroken()
					break readLoop
				}
				if remaining < currentReadTimeout {
					currentReadTimeout = remaining
				}
			}
			if waitingForCapacityTerminal && currentReadTimeout <= 0 {
				return resultWithUsage(), ErrCodexUpstreamExecutionUncertain
			}
			message, readErr = lease.ReadMessageWithContextTimeout(upstreamReadCtx, currentReadTimeout)
			if readErr == nil {
				if documents, repaired := splitOpenAIConcatenatedJSONDocuments(message); repaired {
					logOpenAIWSModeInfo(
						"concatenated_json_repaired account_id=%d conn_id=%s documents=%d bytes=%d",
						account.ID,
						truncateOpenAIWSLogValue(connID, openAIWSIDValueMaxLen),
						len(documents),
						len(message),
					)
					message = documents[0]
					pendingJSONDocuments = append(pendingJSONDocuments, documents[1:]...)
				}
			}
		}
		markClientRequestCanceled()
		if upstreamReadDetached && drainOnClientCancel && upstreamReadCtx.Err() != nil {
			readErr = context.Cause(upstreamReadCtx)
			readUsedDetachedContext = true
		}
		if waitingForCapacityTerminal {
			if drainOnClientCancel && clientDisconnected && !readUsedDetachedContext &&
				errors.Is(readErr, context.Canceled) && clientRequestCanceled() {
				continue readLoop
			}
			if readErr != nil || upstreamReadCtx.Err() != nil ||
				!time.Now().Before(capacityTerminalDeadline) || !json.Valid(message) {
				return resultWithUsage(), ErrCodexUpstreamExecutionUncertain
			}
			fields := gjson.GetManyBytes(message, "type", "response.id", "response_id")
			if fields[0].String() != "response.failed" || fields[1].String() != responseID ||
				(fields[2].Exists() && fields[2].String() != responseID) {
				return resultWithUsage(), ErrCodexUpstreamExecutionUncertain
			}
			// Preserve the bare-error billing path unless the terminal confirms usage.
			// In particular, a failed terminal without counters must not incur a
			// fixed per-request charge merely because it followed a capacity error.
			terminalUsage, hasUsage := extractOpenAIUsageFromJSONBytes(message)
			if !hasUsage || !openAIUsageHasTokens(&terminalUsage) {
				return resultWithUsage(), ErrCodexUpstreamExecutionUncertain
			}
		}
		if !clientDisconnected && !firstOutputDeadline.IsZero() && !firstUsableOutputObserved && !time.Now().Before(firstOutputDeadline) {
			return firstOutputExpired()
		}
		if readErr == nil && !json.Valid(message) {
			if observation != nil {
				observation.observeWSFrame("", false)
				observation.wsFailureStage = "invalid_json"
			}
			eventType, _, _ := parseOpenAIWSEventEnvelope(message)
			if eventType == "" {
				eventType = "unknown"
			}
			lease.MarkBroken()
			logOpenAIWSModeInfo(
				"invalid_event_json account_id=%d conn_id=%s event_type=%s bytes=%d wrote_downstream=%v",
				account.ID,
				truncateOpenAIWSLogValue(connID, openAIWSIDValueMaxLen),
				truncateOpenAIWSLogValue(eventType, openAIWSLogValueMaxLen),
				len(message),
				wroteDownstream,
			)
			if !wroteDownstream {
				return nil, wrapOpenAIWSFallback("invalid_event_json", errors.New("upstream websocket returned malformed Responses event JSON"))
			}
			return nil, errors.New("upstream websocket returned malformed Responses event JSON after downstream output")
		}
		if readErr != nil {
			if drainOnClientCancel && clientDisconnected && !readUsedDetachedContext &&
				errors.Is(readErr, context.Canceled) && clientRequestCanceled() {
				continue
			}
			if observation != nil {
				observation.wsFailureStage = "read"
				switch {
				case errors.Is(readErr, context.DeadlineExceeded):
					observation.wsFailureStage = "read_timeout"
				case errors.Is(readErr, context.Canceled):
					observation.wsFailureStage = "read_canceled"
				case errors.Is(readErr, ErrAccountEgressLeaseLost), errors.Is(readErr, ErrAccountEgressLeaseFenced):
					observation.wsFailureStage = "egress_lease"
				}
				if code := coderws.CloseStatus(readErr); code >= 1000 && code < 5000 {
					observation.wsCloseCode = int(code)
				}
			}
			lease.MarkBroken()
			closeStatus, closeReason := summarizeOpenAIWSReadCloseError(readErr)
			logOpenAIWSModeInfo(
				"read_fail account_id=%d conn_id=%s wrote_downstream=%v close_status=%s close_reason=%s cause=%s events=%d token_events=%d terminal_events=%d buffered_pending=%d buffered_flushed=%d first_event=%s last_event=%s",
				account.ID,
				connID,
				wroteDownstream,
				closeStatus,
				closeReason,
				truncateOpenAIWSLogValue(readErr.Error(), openAIWSLogValueMaxLen),
				eventCount,
				tokenEventCount,
				terminalEventCount,
				len(bufferedStreamEvents),
				flushedBufferedEventCount,
				truncateOpenAIWSLogValue(firstEventType, openAIWSLogValueMaxLen),
				truncateOpenAIWSLogValue(lastEventType, openAIWSLogValueMaxLen),
			)
			if clientDisconnected {
				if !readUsedDetachedContext && errors.Is(readErr, context.Canceled) && clientRequestCanceled() {
					continue
				}
				break
			}
			if !wroteDownstream {
				return nil, wrapOpenAIWSFallback(classifyOpenAIWSReadFallbackReason(readErr), readErr)
			}
			setOpsUpstreamError(c, 0, sanitizeUpstreamErrorMessage(readErr.Error()), "")
			return nil, fmt.Errorf("openai ws read event: %w", readErr)
		}
		if normalized, changed := normalizeCompletedImageGenerationStatus(message); changed {
			message = normalized
		}

		eventType, eventResponseID, responseField := parseOpenAIWSEventEnvelope(message)
		if codexTurn {
			switch eventType {
			case "codex.rate_limits":
				s.observeCodexQuotaEvent(ctx, account, message)
				// Unbound account quota updates say nothing about this create.
				if eventResponseID != "" || gjson.GetBytes(message, "response_id").String() != "" {
					codexSawPossibleAcceptance = true
				}
			case "error":
				// Classify the rejection against the frames that preceded it.
			default:
				codexSawPossibleAcceptance = true
			}
			eventResponseID = responseField.Get("id").String()
			if strings.HasPrefix(eventType, "response.") && eventResponseID != "" {
				codexAcceptedResponse = true
			}
		}
		if observation != nil {
			observation.observeWSFrame(eventType, strings.HasPrefix(eventType, "response.") && eventResponseID != "")
		}
		observeOpenAI429RecoveryOutput(ctx, account, message, eventType)
		if eventType == "" {
			continue
		}
		responseModelObserver.ObserveOpenAI(message, eventType)
		eventCount++
		if firstEventType == "" {
			firstEventType = eventType
		}
		lastEventType = eventType
		isUsableOutput := openAIStreamDataStartsVisibleOutput(string(message), eventType)
		if !firstUsableOutputObserved && isUsableOutput {
			firstUsableOutputObserved = true
			if observation != nil {
				observation.firstOutput = time.Since(observation.started)
			}
		}

		if codexTurn && responseID != "" && eventResponseID != "" && responseID != eventResponseID {
			if observation != nil {
				observation.wsFailureStage = "response_id_conflict"
			}
			return resultWithUsage(), ErrCodexUpstreamExecutionUncertain
		}
		if responseID == "" && eventResponseID != "" {
			responseID = eventResponseID
		}

		isTokenEvent := isOpenAIWSTokenEvent(eventType) && isUsableOutput
		if isTokenEvent {
			tokenEventCount++
		}
		isTerminalEvent := isOpenAIWSTerminalEvent(eventType)
		if isTerminalEvent {
			terminalEventCount++
		}
		if firstTokenMs == nil && isTokenEvent {
			ms := int(time.Since(startTime).Milliseconds())
			firstTokenMs = &ms
		}
		if debugEnabled && shouldLogOpenAIWSEvent(eventCount, eventType) {
			logOpenAIWSModeDebug(
				"event_received account_id=%d conn_id=%s idx=%d type=%s bytes=%d token=%v terminal=%v buffered_pending=%d",
				account.ID,
				connID,
				eventCount,
				truncateOpenAIWSLogValue(eventType, openAIWSLogValueMaxLen),
				len(message),
				isTokenEvent,
				isTerminalEvent,
				len(bufferedStreamEvents),
			)
		}

		if codexTurn {
			if openAIWSMessageShouldParseUsage(eventType, message) {
				parseOpenAIWSResponseUsageFromCompletedEvent(message, usage)
			}
			if err := output.observe(message, eventType); err != nil {
				if observation != nil {
					observation.wsFailureStage = "output_history"
				}
				return resultWithUsage(), err
			}
			if isTerminalEvent {
				terminal := openAIWSTerminalTypeWithStatus(message, eventType)
				upstreamTerminalEvent = terminal
				upstreamTerminalStatusCode = openAIWSTerminalHealthStatus(message)
				if terminal == "response.completed" || terminal == "response.done" {
					if responseID == "" || eventResponseID == "" {
						if observation != nil {
							observation.wsFailureStage = "missing_terminal_id"
						}
						return resultWithUsage(), ErrCodexUpstreamExecutionUncertain
					}
					if explicitPrewarm && (firstUsableOutputObserved || len(output.items) > 0 || len(gjson.GetBytes(message, "response.output").Array()) != 0 || usage.OutputTokens != 0) {
						if observation != nil {
							observation.wsFailureStage = "unexpected_prewarm_output"
						}
						return resultWithUsage(), ErrCodexUpstreamExecutionUncertain
					}
					if output.historyIncomplete(message) {
						markCodexOAuthHistoryIncomplete(c)
					}
					if err := s.completeCodexOAuthTurn(upstreamReadCtx, c, account, responseID, connID, output.done); err != nil {
						if observation != nil {
							observation.wsFailureStage = "continuation_receipt"
						}
						// A completed model call is never safe to repeat after a failed receipt write.
						return resultWithUsage(), ErrCodexUpstreamExecutionUncertain
					}
					confirmedPrewarm = explicitPrewarm
				}
				resolved = true
				message = output.restoreTerminal(message)
			}
			message = codexOAuthEventForClient(message, confirmedPrewarm && isTerminalEvent && sharedRelay)
		}

		if !clientDisconnected {
			if needModelReplace && len(mappedModelBytes) > 0 && openAIWSEventMayContainModel(eventType) && bytes.Contains(message, mappedModelBytes) {
				message = replaceOpenAIWSMessageModel(message, mappedModel, originalModel)
			}
			if openAIWSEventMayContainToolCalls(eventType) && openAIWSMessageLikelyContainsToolCalls(message) {
				if corrected, changed := s.toolCorrector.CorrectToolCallsInSSEBytes(message); changed {
					message = corrected
				}
			}
			message = restoreCodexToolNamesFromContext(c, message)
		}
		if !codexTurn && openAIWSMessageShouldParseUsage(eventType, message) {
			parseOpenAIWSResponseUsageFromCompletedEvent(message, usage)
		}
		imageCounter.AddSSEData(message)

		if eventType == "error" || eventType == "response.failed" {
			markOpenAICyberPolicyEvent(c, message, http.StatusOK, usage)
		}

		if eventType == "error" {
			errCodeRaw, errTypeRaw, errMsgRaw := parseOpenAIWSErrorEventFields(message)
			hasTopLevelResponseRef := codexTurn && gjson.GetBytes(message, "response_id").String() != ""
			if observation != nil {
				observation.wsFailureStage = "upstream_error"
				observation.observeWSError(message, errCodeRaw, errTypeRaw, errMsgRaw,
					eventResponseID != "" || hasTopLevelResponseRef, codexSawPossibleAcceptance, wroteDownstream)
			}
			s.handleOpenAIWSErrorEventTransientFailure(ctx, account, mappedModel, responseHeaders, message)
			s.persistOpenAIWSRateLimitSignal(ctx, account, responseHeaders, message, errCodeRaw, errTypeRaw, errMsgRaw, mappedModel)
			errMsg := strings.TrimSpace(errMsgRaw)
			if errMsg == "" {
				errMsg = "Upstream websocket error"
			}
			fallbackReason, canFallback := classifyOpenAIWSErrorEventFromRaw(errCodeRaw, errTypeRaw, errMsgRaw)
			if !codexTurn {
				errCode, errType, errMessage := summarizeOpenAIWSErrorEventFieldsFromRaw(errCodeRaw, errTypeRaw, errMsgRaw)
				logOpenAIWSModeInfo(
					"error_event account_id=%d conn_id=%s idx=%d fallback_reason=%s can_fallback=%v err_code=%s err_type=%s err_message=%s",
					account.ID,
					connID,
					eventCount,
					truncateOpenAIWSLogValue(fallbackReason, openAIWSLogValueMaxLen),
					canFallback,
					errCode,
					errType,
					errMessage,
				)
				if fallbackReason == "previous_response_not_found" {
					logOpenAIWSModeInfo(
						"previous_response_not_found_diag account_id=%d account_type=%s conn_id=%s previous_response_id=%s previous_response_id_kind=%s response_id=%s event_idx=%d req_stream=%v store_disabled=%v conn_reused=%v session_hash=%s header_session_id=%s header_conversation_id=%s session_id_source=%s conversation_id_source=%s has_turn_state=%v turn_state_len=%d has_prompt_cache_key=%v err_code=%s err_type=%s err_message=%s",
						account.ID,
						account.Type,
						connID,
						truncateOpenAIWSLogValue(previousResponseID, openAIWSIDValueMaxLen),
						normalizeOpenAIWSLogValue(previousResponseIDKind),
						truncateOpenAIWSLogValue(responseID, openAIWSIDValueMaxLen),
						eventCount,
						reqStream,
						storeDisabled,
						lease.Reused(),
						truncateOpenAIWSLogValue(sessionHash, 12),
						openAIWSHeaderValueForLog(wsHeaders, "session_id"),
						openAIWSHeaderValueForLog(wsHeaders, "conversation_id"),
						normalizeOpenAIWSLogValue(sessionResolution.SessionSource),
						normalizeOpenAIWSLogValue(sessionResolution.ConversationSource),
						turnState != "",
						len(turnState),
						promptCacheKey != "",
						errCode,
						errType,
						errMessage,
					)
				}
			}
			// A capacity error can precede the failed terminal that carries usage.
			// Wait once on this lease and discard the connection after the turn.
			if codexTurn && businessSent && !native && reqStream && codexAcceptedResponse &&
				GetOpsCyberPolicy(c) == nil && isOpenAIUpstreamCapacityShedEvent(message) &&
				(eventResponseID == "" || eventResponseID == responseID) &&
				(!hasTopLevelResponseRef || gjson.GetBytes(message, "response_id").String() == responseID) {
				setOpsUpstreamError(c, openAIWSErrorHTTPStatusFromRaw(errCodeRaw, errTypeRaw), errMsg, "")
				capacityTerminalDeadline = time.Now().Add(500 * time.Millisecond)
				continue readLoop
			}
			// error 事件后连接不再可复用，避免回池后污染下一请求。
			lease.MarkBroken()
			if codexTurn {
				status := openAIWSErrorHTTPStatusFromRaw(errCodeRaw, errTypeRaw)
				sizeRejected := codexOAuthSizeRejection(errCodeRaw)
				if sizeRejected || (status >= 400 && status < 500) {
					if codexSawPossibleAcceptance || responseID != "" || hasTopLevelResponseRef || wroteDownstream {
						return resultWithUsage(), ErrCodexUpstreamExecutionUncertain
					}
					resolved = true
					if sizeRejected {
						return nil, errCodexOAuthMessageTooLarge
					}
					if status == http.StatusTooManyRequests {
						return nil, s.newOpenAIWSRateLimitFailoverError(account, responseHeaders, message, errMsg)
					}
				}
			}
			if !codexTurn && !wroteDownstream && canFallback {
				return nil, wrapOpenAIWSFallback(fallbackReason, errors.New(errMsg))
			}
			statusCode := openAIWSErrorHTTPStatusFromRaw(errCodeRaw, errTypeRaw)
			setOpsUpstreamError(c, statusCode, errMsg, "")
			eventErr := fmt.Errorf("openai ws error event: %s", errMsg)
			if codexTurn && businessSent && !resolved {
				// The entry point sends the execution-uncertain error once.
				return resultWithUsage(), eventErr
			}
			if reqStream && !clientDisconnected {
				flushBufferedStreamEvents("error_event")
				emitStreamMessage(message, true)
			}
			if !reqStream {
				c.JSON(statusCode, gin.H{
					"error": gin.H{
						"type":    "upstream_error",
						"message": errMsg,
					},
				})
			}
			return nil, eventErr
		}

		if reqStream {
			// Keep replayable preamble private until the first committed output.
			shouldBuffer := !openAIStreamDataStartsClientOutput(string(message), eventType) && !isTerminalEvent
			if shouldBuffer && (!codexTurn || !wroteDownstream) {
				if codexTurn && !preambleBudget.TryReserve(len(message)+responsesWSBridgeHistoryItemOverhead) {
					if observation != nil {
						observation.wsFailureStage = "preamble_budget"
					}
					return resultWithUsage(), NewResponsesWSBridgeHistoryCloseError()
				}
				buffered := make([]byte, len(message))
				copy(buffered, message)
				bufferedStreamEvents = append(bufferedStreamEvents, buffered)
				bufferedEventCount++
				if debugEnabled && shouldLogOpenAIWSBufferedEvent(bufferedEventCount) {
					logOpenAIWSModeDebug(
						"buffer_enqueue account_id=%d conn_id=%s idx=%d event_idx=%d event_type=%s buffer_size=%d",
						account.ID,
						connID,
						bufferedEventCount,
						eventCount,
						truncateOpenAIWSLogValue(eventType, openAIWSLogValueMaxLen),
						len(bufferedStreamEvents),
					)
				}
			} else {
				flushBufferedStreamEvents(eventType)
				emitStreamMessage(message, isTerminalEvent)
			}
		} else {
			if responseField.Exists() && responseField.Type == gjson.JSON {
				if codexTurn {
					responseField = gjson.GetBytes(message, "response")
				}
				finalResponse = []byte(responseField.Raw)
			}
		}

		if isTerminalEvent {
			if !clientDisconnected {
				markOpenAIWSClientVisibleFailure(c, eventType, message)
			}
			if !waitingForCapacityTerminal {
				upstreamTerminalEvent = s.handleOpenAIWSTerminalTransientFailure(ctx, account, mappedModel, responseHeaders, message)
			}
			upstreamTerminalStatusCode = openAIWSTerminalHealthStatus(message)
			// A terminal event must be the final JSON document in its WS message.
			// Ignore any tail for the completed client turn, but never reuse the
			// ambiguous upstream connection for another request.
			cleanExit = !waitingForCapacityTerminal && len(pendingJSONDocuments) == 0
			break
		}
	}

	if clientDisconnected && terminalEventCount == 0 {
		return resultWithUsage(), fmt.Errorf("openai ws stream incomplete after client disconnect: %w", context.Canceled)
	}
	if !reqStream {
		if clientDisconnected {
			return resultWithUsage(), nil
		}
		if len(finalResponse) == 0 {
			logOpenAIWSModeInfo(
				"missing_final_response account_id=%d conn_id=%s events=%d token_events=%d terminal_events=%d wrote_downstream=%v",
				account.ID,
				connID,
				eventCount,
				tokenEventCount,
				terminalEventCount,
				wroteDownstream,
			)
			if !wroteDownstream {
				return nil, wrapOpenAIWSFallback("missing_final_response", errors.New("no terminal response payload"))
			}
			return nil, errors.New("ws finished without final response")
		}

		if needModelReplace {
			finalResponse = s.replaceModelInResponseBody(finalResponse, mappedModel, originalModel)
		}
		finalResponse = s.correctToolCallsInResponseBody(finalResponse)
		populateOpenAIUsageFromResponseJSON(finalResponse, usage)
		if responseID == "" {
			responseID = strings.TrimSpace(gjson.GetBytes(finalResponse, "id").String())
		}

		bindResponseRouting()
		c.Data(http.StatusOK, "application/json", stripOpenAISafetyReviewDetailsFromFailedResponseForClient(finalResponse))
	} else {
		flushStreamWriter(true)
	}
	if stateStore != nil && storeDisabled && sessionHash != "" {
		ttl := s.openAIWSSessionStickyTTL()
		stateStore.BindSessionConn(groupID, sessionHash, lease.ConnID(), ttl)
		bindingID := strings.TrimSpace(lease.BindingID())
		if bindingID != "" {
			logOpenAIWSBindSessionEgressWarn(groupID, account.ID, sessionHash, bindingID, bindOpenAIWSSessionEgress(stateStore, ctx, groupID, sessionHash, bindingID, ttl))
		}
	}
	firstTokenMsValue := -1
	if firstTokenMs != nil {
		firstTokenMsValue = *firstTokenMs
	}
	if !codexTurn {
		logOpenAIWSModeDebug(
			"completed account_id=%d conn_id=%s response_id=%s stream=%v duration_ms=%d events=%d token_events=%d terminal_events=%d buffered_events=%d buffered_flushed=%d first_event=%s last_event=%s first_token_ms=%d wrote_downstream=%v client_disconnected=%v",
			account.ID,
			connID,
			truncateOpenAIWSLogValue(strings.TrimSpace(responseID), openAIWSIDValueMaxLen),
			reqStream,
			time.Since(startTime).Milliseconds(),
			eventCount,
			tokenEventCount,
			terminalEventCount,
			bufferedEventCount,
			flushedBufferedEventCount,
			truncateOpenAIWSLogValue(firstEventType, openAIWSLogValueMaxLen),
			truncateOpenAIWSLogValue(lastEventType, openAIWSLogValueMaxLen),
			firstTokenMsValue,
			wroteDownstream,
			clientDisconnected,
		)
	}

	return resultWithUsage(), nil
}

// Detach the read from the downstream while retaining the request deadline
// and the selected egress authority.
func codexOAuthDrainContext(ctx context.Context, account *Account) (context.Context, func()) {
	drain := context.WithoutCancel(ctx)
	releaseDeadline := func() {}
	if deadline, ok := ctx.Deadline(); ok {
		drain, releaseDeadline = context.WithDeadline(drain, deadline)
	}
	var leaseCtx context.Context
	if selected := account.SelectedEgress; selected != nil && selected.Lease != nil {
		leaseCtx = selected.Lease.Context()
	} else if admission := account.LegacyEgressAdmission; admission != nil && admission.Lease != nil {
		leaseCtx = admission.Lease.Context()
	}
	if leaseCtx == nil {
		return drain, releaseDeadline
	}
	drain, cancel := context.WithCancelCause(drain)
	stop := context.AfterFunc(leaseCtx, func() { cancel(context.Cause(leaseCtx)) })
	if leaseCtx.Err() != nil {
		cancel(context.Cause(leaseCtx))
	}
	return drain, func() {
		stop()
		cancel(context.Canceled)
		releaseDeadline()
	}
}

// ProxyResponsesWebSocketFromClient 处理客户端入站 WebSocket（OpenAI Responses WS Mode）并转发到上游。
// 当前实现按“单请求 -> 终止事件 -> 下一请求”的顺序代理，适配 Codex CLI 的 turn 模式。
// stripCodexSparkImageGenerationToolFromRawPayload removes the image_generation
// tool from a raw /responses payload when the upstream model is gpt-5.3-codex-spark.
// Spark rejects that tool upstream with HTTP 400 (invalid_request_error, param=tools);
// Codex clients advertise it by default. Returns the (possibly unchanged) payload,
// whether it changed, and any JSON decode error.
func stripCodexSparkImageGenerationToolFromRawPayload(payload []byte, model string) ([]byte, bool, error) {
	if !isCodexSparkModel(model) {
		return payload, false, nil
	}
	return stripOpenAIImageGenerationToolsFromRawPayload(payload)
}
