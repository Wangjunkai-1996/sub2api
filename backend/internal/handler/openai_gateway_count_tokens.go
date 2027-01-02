package handler

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/domain"
	middleware2 "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
	"go.uber.org/zap"
)

// Channel denials are local to this count request. They must not consume the
// transport retry budget or turn a remaining pool cooldown into a 502.
type tokenCountPool struct {
	platforms compositePoolPlatformDenials
	accounts  map[int64]struct{}
}

func (p *tokenCountPool) excluded(failed map[int64]struct{}) map[int64]struct{} {
	if len(p.accounts) == 0 {
		return failed
	}
	ids := maps.Clone(failed)
	maps.Copy(ids, p.accounts)
	return ids
}

// check resolves the mapping in the selected platform and rejects before
// forwarding or local estimation. The caller releases any acquired slot.
func (p *tokenCountPool) check(ctx context.Context, gateway *service.OpenAIGatewayService, groupID *int64, account *service.Account) (service.ChannelMappingResult, bool, error) {
	ctx = compositePoolAttemptContext(ctx, account)
	decision, err := gateway.ResolveTokenCountChannel(ctx, groupID, account)
	if err != nil {
		return decision.Mapping, false, err
	}
	if decision.PlatformRestricted {
		p.platforms.deny(account.Platform)
		return decision.Mapping, false, nil
	}
	if decision.AccountRestricted {
		if p.accounts == nil {
			p.accounts = make(map[int64]struct{})
		}
		p.accounts[account.ID] = struct{}{}
		return decision.Mapping, false, nil
	}
	return decision.Mapping, true, nil
}

// ResponsesInputTokens handles native OpenAI POST
// /v1/responses/input_tokens requests without routing them through the normal
// Responses generation and usage-recording pipeline.
func (h *OpenAIGatewayHandler) ResponsesInputTokens(c *gin.Context) {
	apiKey, ok := middleware2.GetAPIKeyFromContext(c)
	if !ok {
		h.errorResponse(c, http.StatusUnauthorized, "authentication_error", "Invalid API key")
		return
	}
	service.BindErrorPassthroughService(c, h.errorPassthroughService)
	subject, ok := middleware2.GetAuthSubjectFromContext(c)
	if !ok {
		h.errorResponse(c, http.StatusInternalServerError, "api_error", "User context not found")
		return
	}
	reqLog := requestLogger(
		c,
		"handler.openai_gateway.responses_input_tokens",
		zap.Int64("user_id", subject.UserID),
		zap.Int64("api_key_id", apiKey.ID),
		zap.Any("group_id", apiKey.GroupID),
	)
	if !h.ensureResponsesDependencies(c, reqLog) {
		return
	}

	body, err := readLenientJSONRequestBodyWithPrealloc(c.Request, h.cfg)
	if err != nil {
		if handleRequestBodyReadError(c, reqLog, err) {
			return
		}
		status, message := requestBodyReadFailure(reqLog, c.Request, err)
		h.errorResponse(c, status, "invalid_request_error", message)
		return
	}
	if len(body) == 0 || !gjson.ValidBytes(body) {
		h.errorResponse(c, http.StatusBadRequest, "invalid_request_error", "Failed to parse request body")
		return
	}
	modelResult := gjson.GetBytes(body, "model")
	if !modelResult.Exists() || modelResult.Type != gjson.String || strings.TrimSpace(modelResult.String()) == "" {
		h.errorResponse(c, http.StatusBadRequest, "invalid_request_error", "model is required")
		return
	}
	reqModel := strings.TrimSpace(modelResult.String())
	ensureCompositeTargetPlatform(c, apiKey, reqModel)
	if !openAICompatibleTextTargetAllowed(c, apiKey, reqModel) {
		h.errorResponse(c, http.StatusBadRequest, "invalid_request_error", "Model is not supported by this OpenAI-compatible endpoint for composite groups")
		return
	}

	setOpsRequestContext(c, reqModel, false)
	setOpsEndpointContext(c, "", int16(service.RequestTypeFromLegacy(false, false)))
	if decision := h.checkSecurityAudit(c, reqLog, apiKey, subject, service.ContentModerationProtocolOpenAIResponses, reqModel, body); decision != nil && !decision.AllowNextStage {
		h.openAISecurityAuditError(c, decision)
		return
	}

	subscription, _ := middleware2.GetSubscriptionFromContext(c)
	if err := h.billingCacheService.CheckBillingEligibility(c.Request.Context(), apiKey.User, apiKey, apiKey.Group, subscription, service.QuotaPlatform(c.Request.Context(), apiKey)); err != nil {
		reqLog.Info("openai_input_tokens.billing_eligibility_check_failed", zap.Error(err))
		status, code, message, retryAfter := billingErrorDetails(err)
		if retryAfter > 0 {
			c.Header("Retry-After", strconv.Itoa(retryAfter))
		}
		h.errorResponse(c, status, code, message)
		return
	}

	isPool := compositePoolAttemptPolicyApplies(c, apiKey)
	var pool tokenCountPool
	channelMapping := service.ChannelMappingResult{MappedModel: reqModel}
	if isPool {
		c.Request = c.Request.WithContext(service.WithTokenCountChannel(c.Request.Context(), reqModel, false, ""))
	} else {
		channelMapping, _ = h.gatewayService.ResolveChannelMappingAndRestrict(c.Request.Context(), apiKey.GroupID, reqModel)
	}
	routingModel := reqModel
	forwardBody := body
	if channelMapping.Mapped {
		routingModel = channelMapping.MappedModel
		forwardBody = h.gatewayService.ReplaceModelInBody(body, routingModel)
	}

	// Token counting is not billed, so it must not be excluded by the profit gate.
	c.Request = c.Request.WithContext(service.WithOpenAIProfitControlSuppressed(c.Request.Context()))
	requestPlatform := openAICompatibleRequestPlatform(c.Request.Context(), apiKey)
	sessionHash := h.gatewayService.GenerateSessionHash(c, body)
	failedAccountIDs := make(map[int64]struct{})
	var recoveryErr error
	maxSwitches := h.maxAccountSwitches
	if maxSwitches <= 0 {
		maxSwitches = 3
	}
	for attempt := 0; ; attempt++ {
		if failoverClientGone(c) {
			return
		}
		selectionCtx, ok := compositePoolSelectionRetryContext(c.Request.Context(), &pool.platforms)
		if !ok {
			service.MarkOpsClientBusinessLimited(c, service.OpsClientBusinessLimitedReasonLocalModelConfiguration)
			h.errorResponse(c, http.StatusNotFound, "model_not_found", "Model is not enabled in this channel")
			return
		}
		requestStart := time.Now()
		account, selectErr := h.gatewayService.SelectAccountForTokenCountExcluding(
			selectionCtx, apiKey.GroupID, sessionHash, routingModel,
			service.OpenAIEndpointCapabilityChatCompletions, requestPlatform, pool.excluded(failedAccountIDs),
		)
		service.SetOpsLatencyMs(c, service.OpsAuthLatencyMsKey, time.Since(requestStart).Milliseconds())
		if selectErr != nil || account == nil {
			if recoveryErr != nil && !errors.Is(selectErr, service.ErrChannelModelRestricted) && (selectErr == nil || errors.Is(selectErr, service.ErrNoAvailableAccounts)) {
				if waitForOpenAI429Selection(c, recoveryErr, attempt) {
					clear(failedAccountIDs)
					recoveryErr = nil
					attempt--
					continue
				}
				h.handleSelectionFailure(c, classifySelectionFailureError(recoveryErr, noAccountErrorClassification{}), false)
				return
			}
			if waitForOpenAI429Selection(c, selectErr, len(failedAccountIDs)) {
				attempt--
				continue
			}
			if len(failedAccountIDs) > 0 && !errors.Is(selectErr, service.ErrChannelModelRestricted) {
				h.errorResponse(c, http.StatusBadGateway, "upstream_error", "Upstream request failed")
				return
			}
			cls := classifyOpenAICompatibleNoAccountSelectionErrorFromGin(c, h.gatewayService, apiKey, routingModel, reqModel, selectErr)
			cls = classifySelectionFailureError(selectErr, cls)
			cls = customizeCompositeNoAccountResponse(c, apiKey, selectErr, cls)
			if !cls.ModelNotFound {
				markOpsRoutingCapacityLimitedIfNoAvailable(c, selectErr)
			}
			h.handleSelectionFailure(c, cls, false)
			return
		}
		attemptBody := forwardBody
		if isPool {
			mapping, allowed, policyErr := pool.check(selectionCtx, h.gatewayService, apiKey.GroupID, account)
			if !allowed {
				if policyErr != nil {
					h.errorResponse(c, http.StatusServiceUnavailable, "api_error", "Channel policy unavailable")
					return
				}
				attempt--
				continue
			}
			if mapping.Mapped {
				attemptBody = h.gatewayService.ReplaceModelInBody(body, mapping.MappedModel)
			}
		}
		if rejectSelectedAccountIfModerated(c, account.ID, nil, h.openAISecurityAuditError) {
			return
		}
		setOpsSelectedAccount(c, account.ID, account.Platform)
		forwardCtx := c.Request.Context()
		if isPool {
			forwardCtx = compositePoolAttemptContext(forwardCtx, account)
		}
		forwardErr := h.gatewayService.ForwardResponsesInputTokens(forwardCtx, c, account, attemptBody)
		if forwardErr == nil {
			return
		}
		var cooldown *service.OpenAI429CooldownError
		if errors.As(forwardErr, &cooldown) || errors.Is(forwardErr, service.ErrOpenAI429RecoveryUnavailable) {
			var previousCooldown *service.OpenAI429CooldownError
			if recoveryErr == nil || (cooldown != nil && (!errors.As(recoveryErr, &previousCooldown) || cooldown.RetryAfter < previousCooldown.RetryAfter)) {
				recoveryErr = forwardErr
			}
			failedAccountIDs[account.ID] = struct{}{}
			attempt-- // Admission deferrals do not spend the upstream failover budget.
			continue
		}
		var failoverErr *service.UpstreamFailoverError
		if !errors.As(forwardErr, &failoverErr) || !failoverErr.ShouldRetryNextAccount() || attempt >= maxSwitches {
			if !c.Writer.Written() {
				h.errorResponse(c, http.StatusBadGateway, "upstream_error", "Upstream request failed")
			}
			return
		}
		failedAccountIDs[account.ID] = struct{}{}
		reqLog.Warn("openai_input_tokens.upstream_failover_switching", zap.Int64("account_id", account.ID), zap.Int("attempt", attempt+1), zap.Error(forwardErr))
	}
}

// GrokCountTokens handles Anthropic-compatible count_tokens requests locally.
// The route middleware already authenticates the API key and resolves the
// group; this handler intentionally does not select an account or check billing.
func (h *OpenAIGatewayHandler) GrokCountTokens(c *gin.Context) {
	body, err := readLenientJSONRequestBodyWithPrealloc(c.Request, h.cfg)
	if err != nil {
		bodyLog := requestLogger(c, "handler.openai_gateway.grok_count_tokens")
		if handleRequestBodyReadError(c, bodyLog, err) {
			return
		}
		status, message := requestBodyReadFailure(bodyLog, c.Request, err)
		h.anthropicErrorResponse(c, status, "invalid_request_error", message)
		return
	}
	if len(body) == 0 {
		h.anthropicErrorResponse(c, http.StatusBadRequest, "invalid_request_error", "Request body is empty")
		return
	}

	bodyRef := service.NewRequestBodyRef(body)
	parsedReq, err := service.ParseGatewayRequest(bodyRef, domain.PlatformAnthropic)
	if err != nil {
		logRequestBodyParseFailure(requestLogger(c, "handler.openai_gateway.grok_count_tokens"), body, err)
		h.anthropicErrorResponse(c, http.StatusBadRequest, "invalid_request_error", "Failed to parse request body")
		return
	}
	if parsedReq.Model == "" {
		h.anthropicErrorResponse(c, http.StatusBadRequest, "invalid_request_error", "model is required")
		return
	}

	estimated, err := service.EstimateGrokCountTokens(parsedReq.Body.Bytes())
	if err != nil {
		requestLogger(c, "handler.openai_gateway.grok_count_tokens").Warn("grok_count_tokens.local_estimate_failed", zap.Error(err))
		h.anthropicErrorResponse(c, http.StatusBadRequest, "invalid_request_error", "Failed to parse request body")
		return
	}

	setOpsRequestContext(c, parsedReq.Model, false)
	setOpsEndpointContext(c, "", int16(service.RequestTypeFromLegacy(false, false)))
	c.JSON(http.StatusOK, gin.H{"input_tokens": estimated})
}

// CountTokens handles Anthropic-compatible POST /v1/messages/count_tokens for OpenAI groups.
// It validates billing and routes to an OpenAI token-count bridge without recording usage.
func (h *OpenAIGatewayHandler) CountTokens(c *gin.Context) {
	apiKey, ok := middleware2.GetAPIKeyFromContext(c)
	if !ok {
		h.anthropicErrorResponse(c, http.StatusUnauthorized, "authentication_error", "Invalid API key")
		return
	}
	service.BindErrorPassthroughService(c, h.errorPassthroughService)

	subject, ok := middleware2.GetAuthSubjectFromContext(c)
	if !ok {
		h.anthropicErrorResponse(c, http.StatusInternalServerError, "api_error", "User context not found")
		return
	}
	reqLog := requestLogger(
		c,
		"handler.openai_gateway.count_tokens",
		zap.Int64("user_id", subject.UserID),
		zap.Int64("api_key_id", apiKey.ID),
		zap.Any("group_id", apiKey.GroupID),
	)

	if !allowOpenAICompatibleMessagesDispatch(c, apiKey) {
		h.anthropicErrorResponse(c, http.StatusForbidden, "permission_error",
			"This group does not allow /v1/messages dispatch")
		return
	}

	if !h.ensureResponsesDependencies(c, reqLog) {
		return
	}

	body, err := readLenientJSONRequestBodyWithPrealloc(c.Request, h.cfg)
	if err != nil {
		if handleRequestBodyReadError(c, reqLog, err) {
			return
		}
		status, message := requestBodyReadFailure(reqLog, c.Request, err)
		h.anthropicErrorResponse(c, status, "invalid_request_error", message)
		return
	}
	if len(body) == 0 {
		h.anthropicErrorResponse(c, http.StatusBadRequest, "invalid_request_error", "Request body is empty")
		return
	}

	bodyRef := service.NewRequestBodyRef(body)
	parsedReq, err := service.ParseGatewayRequest(bodyRef, domain.PlatformAnthropic)
	if err != nil {
		logRequestBodyParseFailure(reqLog, body, err)
		h.anthropicErrorResponse(c, http.StatusBadRequest, "invalid_request_error", "Failed to parse request body")
		return
	}
	body = parsedReq.Body.Bytes()
	if parsedReq.Model == "" {
		h.anthropicErrorResponse(c, http.StatusBadRequest, "invalid_request_error", "model is required")
		return
	}

	reqModel := parsedReq.Model
	ensureCompositeTargetPlatform(c, apiKey, reqModel)
	// 单目标 composite+grok 在路由层已分流到 GrokCountTokens；兼容族账号池仍可能
	// 选中 grok 账号，与 CN 账号一样由 ForwardCountTokensAsAnthropic 本地估算。
	if !openAICompatibleTextTargetAllowed(c, apiKey, reqModel) {
		h.anthropicErrorResponse(c, http.StatusBadRequest, "invalid_request_error", "Model is not supported by this OpenAI-compatible endpoint for composite groups")
		return
	}
	if decision := runSecurityAudit(c, reqLog, nil, h.contentModerationService, apiKey, subject, service.ContentModerationProtocolAnthropicMessages, reqModel, body, "http"); decision != nil && !decision.AllowNextStage {
		h.anthropicSecurityAuditError(c, decision)
		return
	}
	routingModel := service.NormalizeOpenAICompatRequestedModel(reqModel)
	preferredMappedModel := resolveOpenAIMessagesDispatchMappedModel(c, apiKey, reqModel)
	reqLog = reqLog.With(zap.String("model", reqModel), zap.Bool("stream", parsedReq.Stream))

	setOpsRequestContext(c, reqModel, false)
	setOpsEndpointContext(c, "", int16(service.RequestTypeFromLegacy(false, false)))

	isPool := compositePoolAttemptPolicyApplies(c, apiKey)
	var pool tokenCountPool
	channelMapping := service.ChannelMappingResult{MappedModel: reqModel}
	if isPool {
		c.Request = c.Request.WithContext(service.WithTokenCountChannel(c.Request.Context(), reqModel, true, preferredMappedModel))
	} else {
		channelMapping, _ = h.gatewayService.ResolveChannelMappingAndRestrict(c.Request.Context(), apiKey.GroupID, reqModel)
	}
	mappedBodyForMessages := newOpenAIModelMappedBodyCache(body, h.gatewayService.ReplaceModelInBody)

	subscription, _ := middleware2.GetSubscriptionFromContext(c)
	if err := h.billingCacheService.CheckBillingEligibility(c.Request.Context(), apiKey.User, apiKey, apiKey.Group, subscription, service.QuotaPlatform(c.Request.Context(), apiKey)); err != nil {
		reqLog.Info("openai_count_tokens.billing_eligibility_check_failed", zap.Error(err))
		status, code, message, retryAfter := billingErrorDetails(err)
		if retryAfter > 0 {
			c.Header("Retry-After", strconv.Itoa(retryAfter))
		}
		h.anthropicErrorResponse(c, status, code, message)
		return
	}

	// count_tokens 不计费：显式豁免利润门，避免高倍率账号池被门排除后连
	// token 计数都返回 no available accounts。
	c.Request = c.Request.WithContext(service.WithOpenAIProfitControlSuppressed(c.Request.Context()))
	sessionHash := h.gatewayService.GenerateSessionHash(c, body)
	currentRoutingModel := routingModel
	if preferredMappedModel != "" {
		currentRoutingModel = preferredMappedModel
	}
	requestPlatform := openAICompatibleRequestPlatform(c.Request.Context(), apiKey)
	failedAccountIDs := make(map[int64]struct{})
	maxSwitches := h.maxAccountSwitches
	if maxSwitches <= 0 {
		maxSwitches = 3
	}
	for attempt := 0; ; attempt++ {
		if failoverClientGone(c) {
			return
		}
		selectionCtx, ok := compositePoolSelectionRetryContext(c.Request.Context(), &pool.platforms)
		if !ok {
			service.MarkOpsClientBusinessLimited(c, service.OpsClientBusinessLimitedReasonLocalModelConfiguration)
			h.anthropicErrorResponse(c, http.StatusNotFound, "model_not_found", "Model is not enabled in this channel")
			return
		}
		requestStart := time.Now()
		selection, _, selectErr := h.gatewayService.SelectAccountWithSchedulerForCapability(
			selectionCtx, apiKey.GroupID, "", sessionHash, currentRoutingModel,
			pool.excluded(failedAccountIDs), service.OpenAIUpstreamTransportAny,
			service.OpenAIEndpointCapabilityChatCompletions, false, false, false, requestPlatform,
		)
		service.SetOpsLatencyMs(c, service.OpsAuthLatencyMsKey, time.Since(requestStart).Milliseconds())
		if selectErr != nil || selection == nil || selection.Account == nil {
			if h.handleOpenAIDeferredSelection(c, selectErr, false, true) {
				return
			}
			if waitForOpenAI429Selection(c, selectErr, len(failedAccountIDs)) {
				attempt--
				continue
			}
			if len(failedAccountIDs) > 0 && !errors.Is(selectErr, service.ErrChannelModelRestricted) {
				h.anthropicErrorResponse(c, http.StatusBadGateway, "upstream_error", "Upstream request failed")
				return
			}
			cls := classifyOpenAICompatibleNoAccountSelectionErrorFromGin(c, h.gatewayService, apiKey, currentRoutingModel, reqModel, selectErr)
			cls = classifySelectionFailureError(selectErr, cls)
			cls = customizeCompositeNoAccountResponse(c, apiKey, selectErr, cls)
			if !cls.ModelNotFound {
				markOpsRoutingCapacityLimitedIfNoAvailable(c, selectErr)
			}
			h.handleAnthropicSelectionFailure(c, cls, false)
			return
		}

		account := selection.Account
		// Avoid waiting on a denied platform. A wait plan can outlive the
		// channel snapshot, so repeat the check after materializing it.
		waiting := !selection.Acquired
		attemptMapping := channelMapping
		checkChannel := func(release func()) (allowed bool, err error) {
			attemptMapping, allowed, err = pool.check(selectionCtx, h.gatewayService, apiKey.GroupID, account)
			if !allowed && release != nil {
				release()
			}
			if err != nil {
				h.anthropicErrorResponse(c, http.StatusServiceUnavailable, "api_error", "Channel policy unavailable")
			}
			return allowed, err
		}
		if isPool {
			if allowed, err := checkChannel(selection.ReleaseFunc); err != nil {
				return
			} else if !allowed {
				attempt--
				continue
			}
		}
		sessionHash = ensureOpenAIPoolModeSessionHash(sessionHash, account)
		setOpsSelectedAccount(c, account.ID, account.Platform)
		accountRelease, acquireErr := h.acquireCountTokensAccountSlot(c, apiKey.GroupID, sessionHash, selection, reqLog)
		if acquireErr != nil {
			var cooldown *service.OpenAI429CooldownError
			if errors.As(acquireErr, &cooldown) || errors.Is(acquireErr, service.ErrOpenAI429RecoveryUnavailable) {
				c.Set(openAIDeferredSelectionKey, acquireErr)
			}
			if attempt < maxSwitches && c.Request.Context().Err() == nil {
				failedAccountIDs[account.ID] = struct{}{}
				reqLog.Warn("openai_count_tokens.account_slot_unavailable_switching", zap.Int64("account_id", account.ID), zap.Error(acquireErr))
				continue
			}
			if h.handleOpenAIDeferredSelection(c, acquireErr, false, true) {
				return
			}
			status, errType, _, message := concurrencyErrorResponse(acquireErr, "account")
			h.anthropicErrorResponse(c, status, errType, message)
			return
		}
		account = selection.Account
		if isPool && waiting {
			if allowed, err := checkChannel(accountRelease); err != nil {
				return
			} else if !allowed {
				attempt--
				continue
			}
		}
		if rejectSelectedAccountIfModerated(c, account.ID, accountRelease, h.anthropicSecurityAuditError) {
			return
		}
		c.Set(openAIDeferredSelectionKey, nil)
		forwardCtx := c.Request.Context()
		if isPool {
			forwardCtx = compositePoolAttemptContext(forwardCtx, account)
		}
		forwardBody := mappedBodyForMessages(attemptMapping.Mapped, attemptMapping.MappedModel)
		forwardErr := h.gatewayService.ForwardCountTokensAsAnthropic(forwardCtx, c, account, forwardBody, preferredMappedModel)
		if accountRelease != nil {
			accountRelease()
		}
		if forwardErr == nil {
			return
		}
		var failoverErr *service.UpstreamFailoverError
		if !errors.As(forwardErr, &failoverErr) || !failoverErr.ShouldRetryNextAccount() || attempt >= maxSwitches {
			if !c.Writer.Written() {
				h.anthropicErrorResponse(c, http.StatusBadGateway, "upstream_error", "Upstream request failed")
			}
			return
		}
		failedAccountIDs[account.ID] = struct{}{}
		reqLog.Warn("openai_count_tokens.upstream_failover_switching", zap.Int64("account_id", account.ID), zap.Int("attempt", attempt+1), zap.Error(forwardErr))
	}
}

// acquireCountTokensAccountSlot turns a scheduler WaitPlan into a real account
// slot while preserving the normal wait, cooldown, and sticky-session semantics.
func (h *OpenAIGatewayHandler) acquireCountTokensAccountSlot(
	c *gin.Context,
	groupID *int64,
	sessionHash string,
	selection *service.AccountSelectionResult,
	reqLog *zap.Logger,
) (release func(), err error) {
	if selection == nil || selection.Account == nil {
		return nil, service.ErrNoAvailableAccounts
	}
	ctx := service.ContextWithSelectionProfitGate(c.Request.Context(), selection)
	c.Request = c.Request.WithContext(ctx)
	account := selection.Account
	if selection.Acquired {
		if recheckErr := h.recheckOpenAICyberCooldownAfterAcquire(ctx, account, selection.ReleaseFunc, reqLog); recheckErr != nil {
			return nil, recheckErr
		}
		if err := h.gatewayService.RecheckOpenAIAccountSchedulable(ctx, account); err != nil {
			if selection.ReleaseFunc != nil {
				selection.ReleaseFunc()
			}
			selection.ReleaseFunc = nil
			selection.Acquired = false
			return nil, err
		}
		if err := h.gatewayService.AdmitOpenAI429Selection(ctx, selection); err != nil {
			if selection.ReleaseFunc != nil {
				selection.ReleaseFunc()
			}
			return nil, err
		}
		return wrapReleaseOnDone(ctx, selection.ReleaseFunc), nil
	}
	if selection.WaitPlan == nil {
		return nil, service.ErrNoAvailableAccounts
	}

	accountRelease, acquired, acquireErr := h.concurrencyHelper.TryAcquireAccountSlot(
		ctx,
		account.ID,
		selection.WaitPlan.MaxConcurrency,
	)
	if acquireErr != nil {
		return nil, acquireErr
	}
	if !acquired {
		canWait, waitErr := h.concurrencyHelper.IncrementAccountWaitCount(ctx, account.ID, selection.WaitPlan.MaxWaiting)
		if waitErr != nil {
			reqLog.Warn("openai_count_tokens.account_wait_counter_increment_failed", zap.Int64("account_id", account.ID), zap.Error(waitErr))
		} else if !canWait {
			return nil, &WaitQueueFullError{SlotType: "account"}
		}

		waitCounted := waitErr == nil && canWait
		releaseWait := func() {
			if waitCounted {
				h.concurrencyHelper.DecrementAccountWaitCount(ctx, account.ID)
				waitCounted = false
			}
		}
		defer releaseWait()

		streamStarted := false
		accountRelease, acquireErr = h.concurrencyHelper.AcquireAccountSlotWithWaitTimeout(
			c,
			account.ID,
			selection.WaitPlan.MaxConcurrency,
			selection.WaitPlan.Timeout,
			false,
			&streamStarted,
		)
		if acquireErr != nil {
			return nil, acquireErr
		}
		releaseWait()
	}

	if recheckErr := h.recheckOpenAICyberCooldownAfterAcquire(ctx, account, accountRelease, reqLog); recheckErr != nil {
		return nil, recheckErr
	}
	if err := h.gatewayService.RecheckOpenAIAccountSchedulable(ctx, account); err != nil {
		if accountRelease != nil {
			accountRelease()
		}
		return nil, err
	}
	selection.ReleaseFunc = accountRelease
	selection.Acquired = true
	if err := h.gatewayService.AdmitOpenAI429Selection(ctx, selection); err != nil {
		if accountRelease != nil {
			accountRelease()
		}
		return nil, err
	}
	if bindErr := h.gatewayService.BindStickySessionAfterProfitAdmission(ctx, groupID, sessionHash, account.ID); bindErr != nil {
		reqLog.Warn("openai_count_tokens.bind_sticky_session_failed", zap.Int64("account_id", account.ID), zap.Error(bindErr))
	}
	return wrapReleaseOnDone(ctx, selection.ReleaseFunc), nil
}
