package service

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/tidwall/gjson"
)

const OpenAIEndpointCapabilitySkydive OpenAIEndpointCapability = "skydive"

type skydiveLeaseAdmissionKey struct{}

// WithSkydiveLeaseAdmission marks only the internal signaling request. A
// user-supplied model name must never change ordinary text recovery.
func WithSkydiveLeaseAdmission(ctx context.Context) context.Context {
	return context.WithValue(ctx, skydiveLeaseAdmissionKey{}, true)
}

// IsSkydiveLeaseAdmission is consumed by the account-wide Redis gate.
func IsSkydiveLeaseAdmission(ctx context.Context) bool {
	return ctx != nil && ctx.Value(skydiveLeaseAdmissionKey{}) == true
}

type skydiveRecoveryStore interface {
	GetSkydiveRetryAfter(context.Context, int64) (time.Duration, error)
	RecordSkydiveRetryAfter(context.Context, int64, time.Duration) error
}

// The internal caller is the trusted media worker. The end user never supplies SDP.
type SkydiveOffer struct {
	Session struct {
		Type string `json:"type"`
	} `json:"session"`
	Transport struct {
		Type string `json:"type"`
		SDP  string `json:"sdp"`
	} `json:"transport"`
}

func ValidSkydiveOffer(raw []byte) bool {
	var v SkydiveOffer
	return len(raw) <= 256<<10 && json.Unmarshal(raw, &v) == nil && v.Session.Type == "skydive" &&
		v.Transport.Type == "webrtc" && strings.HasPrefix(v.Transport.SDP, "v=0")
}

func (s *OpenAIGatewayService) skydiveBase(a *Account, target SkydiveTarget) (string, error) {
	if a == nil || !a.SupportsOpenAIEndpointCapability(target.capability()) || !a.IsModelSupported("skydive") {
		return "", ErrLiveUnavailable
	}
	if a.Type == AccountTypeOAuth {
		// Subscription signaling stays on the native origin. Ignore API base overrides.
		if a.GetOpenAIAccessToken() == "" {
			return "", ErrLiveUnavailable
		}
		return s.validateUpstreamBaseURL("https://chatgpt.com")
	}
	base, err := s.validateUpstreamBaseURL(a.GetCredential("base_url"))
	u, parseErr := url.Parse(base)
	if err != nil || parseErr != nil || u.Scheme != "https" || u.User != nil || u.Host == "" || u.RawQuery != "" || u.Fragment != "" || a.GetOpenAIApiKey() == "" {
		return "", ErrLiveUnavailable
	}
	return base, nil
}

// Auto is explicitly configured by the operator. A missing account ID
// never enables it. A selected lease stays on one account until release.
type SkydiveTarget struct {
	GroupID, AccountID int64
	Auto               bool
}

const skydivePoolCapability OpenAIEndpointCapability = "skydive_pool"

func (t SkydiveTarget) capability() OpenAIEndpointCapability {
	if t.Auto {
		return skydivePoolCapability
	}
	return OpenAIEndpointCapabilitySkydive
}

func (t SkydiveTarget) allowsGroup(g *Group) bool {
	return IsSkydiveGroup(g) && g.ID == t.GroupID &&
		(!t.Auto || (g.RequireOAuthOnly && g.RequirePrivacySet))
}

// IsSkydiveGroup is the common policy for binding, key admission and live
// selection. The upstream may be a subscription, but the group is standard.
func IsSkydiveGroup(g *Group) bool {
	return IsGroupContextValid(g) && g.IsActive() && g.Platform == PlatformOpenAI &&
		g.SubscriptionType == SubscriptionTypeStandard && g.IsExclusive && g.AllowLive &&
		!g.ModelRoutingEnabled && !g.ProfitControlEnabled && g.FallbackGroupID == nil && g.FallbackGroupIDOnInvalidRequest == nil &&
		g.ModelAllowlist.Enabled && len(g.ModelAllowlist.Models) == 1 && g.ModelAllowlist.Models[0] == "skydive"
}

// A cached key or scheduler snapshot cannot prove that the account is still
// bound to an eligible group. Check the current membership and group together.
func (s *OpenAIGatewayService) skydiveBoundAccount(ctx context.Context, target SkydiveTarget) *Account {
	if s.accountRepo == nil || ctx.Err() != nil || openAICompositePoolActive(ctx) || compositePoolPlatformDenied(ctx, PlatformOpenAI) {
		return nil
	}
	a, err := s.accountRepo.GetByID(ctx, target.AccountID)
	if err != nil || !target.bound(a) {
		return nil
	}
	return a
}

func (target SkydiveTarget) bound(a *Account) bool {
	if a == nil || a.ID <= 0 || a.ID != target.AccountID || !a.SupportsOpenAIEndpointCapability(target.capability()) || !a.IsModelSupported("skydive") {
		return false
	}
	for _, binding := range a.AccountGroups {
		if binding.AccountID != target.AccountID || binding.GroupID != target.GroupID {
			continue
		}
		g := binding.Group
		if target.allowsGroup(g) && (!g.RequireOAuthOnly || a.IsOpenAIOAuth()) && (!g.RequirePrivacySet || a.IsPrivacySet()) {
			return true
		}
	}
	return false
}

type skydivePoolKey struct{}
type skydiveReadOnlyKey struct{}

type skydivePool struct {
	groupID  int64
	accounts []Account
}

func (pool *skydivePool) includes(id int64) bool {
	for i := range pool.accounts {
		if pool.accounts[i].ID == id {
			return true
		}
	}
	return false
}

// Only the private lease endpoint can set this value. Never infer a pool from a model name.
func currentSkydivePool(ctx context.Context) *skydivePool {
	pool, _ := ctx.Value(skydivePoolKey{}).(*skydivePool)
	return pool
}

// The scheduler's projected metadata may omit group policy, privacy and
// workspace information. Read this dedicated group in one repository batch,
// including members omitted from schedulable queries by persisted cooldowns.
// Probes do not reserve capacity, reset quotas or persist threshold changes.
func (s *OpenAIGatewayService) loadSkydivePool(ctx context.Context, target SkydiveTarget) (*skydivePool, error) {
	if !target.Auto || target.AccountID != 0 || target.GroupID <= 0 ||
		s == nil || s.cfg == nil || s.accountRepo == nil || s.cfg.UsesSharedSimpleModePool() ||
		ctx.Err() != nil || openAICompositePoolActive(ctx) || compositePoolPlatformDenied(ctx, PlatformOpenAI) ||
		s.checkChannelPricingRestriction(ctx, &target.GroupID, "skydive") {
		return nil, ErrLiveUnavailable
	}
	ctx = context.WithValue(s.withOpenAIQuotaAutoPauseContext(ctx), skydiveReadOnlyKey{}, true)
	accounts, err := s.accountRepo.ListByGroup(ctx, target.GroupID)
	if err != nil {
		return nil, ErrLiveUnavailable
	}
	pool := &skydivePool{groupID: target.GroupID}
	var cooldown error
	for i := range accounts {
		a := &accounts[i]
		target.AccountID = a.ID
		if !target.bound(a) {
			continue
		}
		if a.IsRateLimited() {
			err = s.skydiveResetDelay(ctx, a, target)
		} else {
			_, err = s.checkedSkydiveEndpoint(ctx, a, target)
			if err == nil {
				err = s.checkSkydiveCooldown(ctx, a, target)
			}
		}
		if err != nil {
			if errors.Is(err, ErrOpenAI429RecoveryUnavailable) {
				return nil, err
			}
			var limited *OpenAI429CooldownError
			if errors.As(err, &limited) {
				cooldown = preferEarlierOpenAI429Cooldown(cooldown, err)
			}
			continue
		}
		pool.accounts = append(pool.accounts, *a)
	}
	if ctx.Err() != nil {
		return nil, ErrLiveUnavailable
	}
	if len(pool.accounts) > 0 {
		return pool, nil
	}
	if cooldown != nil {
		return nil, cooldown
	}
	return nil, ErrLiveUnavailable
}

func (s *OpenAIGatewayService) skydivePoolEligible(ctx context.Context, a *Account, target SkydiveTarget) bool {
	if !isOpenAICompatibleAccountEligibleForRequest(ctx, a, PlatformOpenAI, "skydive", false, target.capability()) ||
		s.isOpenAIProxyStreamQuarantined(ctx, a) || s.isUpstreamModelRestrictedByChannel(ctx, target.GroupID, a, "skydive", false) {
		return false
	}
	if limiter := s.rateLimitService; limiter != nil && limiter.settingService != nil {
		thresholds := limiter.settingService.GetAccountSchedulingThresholds(ctx)
		if EvaluateAccountSchedulingThreshold(a, thresholds, time.Now()).ShouldPause {
			return false
		}
	}
	return true
}

// A persistent reset can remove the account from the scheduling query entirely.
// Diagnose only the pinned account. Never return a replacement candidate or
// admit the request based on this read, even if the deadline just expired.
func (s *OpenAIGatewayService) skydivePersistedCooldown(ctx context.Context, target SkydiveTarget) error {
	a := s.skydiveBoundAccount(ctx, target)
	if a == nil || !a.IsRateLimited() {
		return ErrLiveUnavailable
	}
	return s.skydiveResetDelay(ctx, a, target)
}

func (s *OpenAIGatewayService) skydiveResetDelay(ctx context.Context, a *Account, target SkydiveTarget) error {
	// Evaluate a private copy without triggering a quota reset or persisting
	// a threshold pause. Keep the actual scheduler and runtime blocks intact.
	reset := *a.RateLimitResetAt
	check := a.CloneForRequest()
	check.RateLimitResetAt = nil
	if ResolveOpenAIAutoResetCreditConfig(check).Enabled ||
		!isOpenAICompatibleAccountEligibleForRequest(ctx, check, PlatformOpenAI, "skydive", false, target.capability()) ||
		s.isOpenAIAccountModelRuntimeBlocked(check, "skydive") || s.isOpenAIProxyStreamQuarantined(ctx, check) ||
		s.checkChannelPricingRestriction(ctx, &target.GroupID, "skydive") || s.isUpstreamModelRestrictedByChannel(ctx, target.GroupID, check, "skydive", false) {
		return ErrLiveUnavailable
	}
	if limiter := s.rateLimitService; limiter != nil && limiter.settingService != nil {
		thresholds := limiter.settingService.GetAccountSchedulingThresholds(ctx)
		if EvaluateAccountSchedulingThreshold(check, thresholds, time.Now()).ShouldPause {
			return ErrLiveUnavailable
		}
	}
	block := s.peekOpenAIAccountRuntimeBlock(a)
	if block.cyberPending || block.localBlocked || block.blocked && !block.until.Equal(reset) {
		return ErrLiveUnavailable
	}
	if _, err := s.skydiveBase(check, target); err != nil || ctx.Err() != nil {
		return ErrLiveUnavailable
	}
	if wait := time.Until(reset); wait > 0 {
		return &OpenAI429CooldownError{RetryAfter: wait}
	}
	return ErrLiveUnavailable
}

func (s *OpenAIGatewayService) skydiveCandidates(ctx context.Context, target SkydiveTarget) (*Account, map[int64]struct{}, error) {
	if target.GroupID <= 0 || target.Auto || target.AccountID <= 0 ||
		s == nil || s.cfg == nil || s.cfg.UsesSharedSimpleModePool() || openAICompositePoolActive(ctx) || compositePoolPlatformDenied(ctx, PlatformOpenAI) {
		return nil, nil, ErrLiveUnavailable
	}
	candidates, err := s.listSchedulableAccounts(ctx, &target.GroupID, PlatformOpenAI)
	if err != nil {
		return nil, nil, ErrLiveUnavailable
	}
	var pinned *Account
	excluded := make(map[int64]struct{})
	for i := range candidates {
		a := &candidates[i]
		if a.ID != target.AccountID {
			excluded[a.ID] = struct{}{}
			continue
		}
		pinned = a
	}
	if pinned == nil || pinned.IsRateLimited() {
		return nil, nil, s.skydivePersistedCooldown(ctx, target)
	}
	if !pinned.matchesSchedulingGroup(&target.GroupID) || !pinned.IsSchedulable() ||
		!pinned.SupportsOpenAIEndpointCapability(target.capability()) || !pinned.IsModelSupported("skydive") {
		return nil, nil, ErrLiveUnavailable
	}
	if err := s.checkSkydiveCooldown(ctx, pinned, target); err != nil {
		return nil, nil, err
	}
	return pinned, excluded, nil
}

func (s *OpenAIGatewayService) checkSkydiveCooldown(ctx context.Context, pinned *Account, target SkydiveTarget) error {
	if pinned.IsOpenAIOAuthLike() && s.concurrencyService != nil {
		reader, ok := s.concurrencyService.cache.(skydiveRecoveryStore)
		if !ok {
			return ErrOpenAI429RecoveryUnavailable
		}
		checkCtx, cancel := context.WithTimeout(ctx, openAI429CacheTimeout)
		defer cancel()
		delay, err := reader.GetSkydiveRetryAfter(checkCtx, pinned.ID)
		if err != nil {
			return ErrOpenAI429RecoveryUnavailable
		}
		if delay > 0 {
			if !target.Auto && s.skydiveBoundAccount(ctx, target) == nil {
				return ErrLiveUnavailable
			}
			return &OpenAI429CooldownError{RetryAfter: delay}
		}
	}
	return nil
}

// Check the authoritative account after hydration or scheduler selection, even
// if an earlier quote saw a valid snapshot. A probe never consumes a slot.
func (s *OpenAIGatewayService) skydiveEndpoint(ctx context.Context, a *Account, target SkydiveTarget) (string, error) {
	if a != nil && a.ID == target.AccountID && a.IsRateLimited() {
		return "", s.skydivePersistedCooldown(ctx, target)
	}
	if a == nil || a.ID != target.AccountID || !a.matchesSchedulingGroup(&target.GroupID) || !a.IsSchedulable() ||
		s.isOpenAIAccountRequestRuntimeBlocked(a, "skydive", false) {
		return "", ErrLiveUnavailable
	}
	current := s.skydiveBoundAccount(ctx, target)
	if current == nil || current.Type != a.Type || !current.IsSchedulable() {
		return "", ErrLiveUnavailable
	}
	if target.Auto {
		if current.GetChatGPTAccountID() != a.GetChatGPTAccountID() || current.ID <= 0 {
			return "", ErrLiveUnavailable
		}
		if _, err := s.checkedSkydiveEndpoint(ctx, current, target); err != nil {
			return "", err
		}
	}
	return s.checkedSkydiveEndpoint(ctx, a, target)
}

func (s *OpenAIGatewayService) checkedSkydiveEndpoint(ctx context.Context, a *Account, target SkydiveTarget) (string, error) {
	if s.isOpenAIAccountRequestRuntimeBlocked(a, "skydive", false) || ctx.Err() != nil {
		return "", ErrLiveUnavailable
	}
	if remaining := a.GetModelRateLimitRemainingTimeWithContext(ctx, "skydive"); remaining > 0 {
		return "", &OpenAI429CooldownError{RetryAfter: remaining}
	}
	if target.Auto && !s.skydivePoolEligible(ctx, a, target) {
		return "", ErrLiveUnavailable
	}
	return s.skydiveBase(a, target)
}

func (s *OpenAIGatewayService) SkydiveReady(ctx context.Context, target SkydiveTarget) error {
	if target.Auto {
		_, err := s.loadSkydivePool(ctx, target)
		return err
	}
	a, _, err := s.skydiveCandidates(ctx, target)
	if err != nil {
		return err
	}
	// Scheduler metadata omits OAuth credentials. A nonzero UpdatedAt
	// identifies an authoritative database row.
	if s.schedulerSnapshot != nil && a.UpdatedAt.IsZero() {
		a, err = s.hydrateSelectedAccount(ctx, a)
		if err != nil {
			return ErrLiveUnavailable
		}
	}
	_, err = s.skydiveEndpoint(ctx, a, target)
	return err
}

type SkydiveLeaseResult struct {
	AccountID          int64
	UpstreamStatus     int
	UpstreamDenial     string
	ProviderSessionRef string
	LeaseMS            int64
}

// skydiveDenial returns a closed set of audit categories. Never log an
// upstream body, identifier, arbitrary error code or free-form explanation.
func skydiveDenial(resp *http.Response) string {
	if isCloudflareChallengeResponse(resp.Header.Get("cf-mitigated"), "") {
		return "challenge"
	}
	const maxBytes = 8 << 10
	if resp.ContentLength > maxBytes {
		return "oversize"
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxBytes+1))
	if err != nil {
		return "unreadable"
	}
	if len(body) > maxBytes {
		return "oversize"
	}
	if isHTMLResponse(body) {
		return "html"
	}
	if !json.Valid(body) {
		return "unknown"
	}
	// Prefer a structured provider code. Accept only exact fallback values,
	// never infer an account issue from arbitrary prose or a generic HTML page.
	code := extractUpstreamErrorCode(body)
	for _, path := range []string{"detail.code", "detail.error.code", "error.type", "detail.type", "detail"} {
		if code != "" {
			break
		}
		if value := gjson.GetBytes(body, path); value.Type == gjson.String {
			code = strings.TrimSpace(value.Str)
		}
	}
	switch strings.ToLower(code) {
	case "insufficient_permissions", "permission_denied", "permission_error":
		return "permission"
	case "unsupported_country_region_territory":
		return "region"
	case "workspace_disabled", "workspace_deactivated", "account_deactivated":
		return "account"
	case "token_expired", "invalid_token", "token_revoked":
		return "authentication"
	case "insufficient_quota", "usage_limit_reached", "quota_exceeded":
		return "quota"
	case "entitlement_required", "feature_not_enabled", "model_not_available", "not_entitled":
		return "entitlement"
	default:
		return "unknown"
	}
}

// SkydiveReference correlates high-entropy identifiers without logging the
// original order or provider session ID.
func SkydiveReference(id string) string { return hashLiveCallID(id)[:32] }

// Record a signaling hint before reading the potentially slow upstream body.
// An older in-flight offer may lose its shared generation, but the upstream
// Retry-After still binds new media attempts on this account.
func (s *OpenAIGatewayService) holdSkydiveRetryAfter(ctx context.Context, a *Account, delay time.Duration) error {
	if delay <= 0 || !a.IsOpenAIOAuthLike() || s.concurrencyService == nil {
		return nil
	}
	store, ok := s.concurrencyService.cache.(skydiveRecoveryStore)
	if !ok {
		return ErrOpenAI429RecoveryUnavailable
	}
	writeCtx, cancel := openAI429StateContext(ctx)
	defer cancel()
	return store.RecordSkydiveRetryAfter(writeCtx, a.ID, delay)
}

func (s *OpenAIGatewayService) ServeSkydiveLease(ctx context.Context, target SkydiveTarget, offer []byte, publish func([]byte) error) (result SkydiveLeaseResult, err error) {
	if !ValidSkydiveOffer(offer) {
		return result, ErrLiveUnavailable
	}
	var excluded map[int64]struct{}
	if target.Auto {
		pool, loadErr := s.loadSkydivePool(ctx, target)
		if loadErr != nil {
			return result, loadErr
		}
		ctx = context.WithValue(s.withOpenAIQuotaAutoPauseContext(ctx), skydivePoolKey{}, pool)
	} else {
		_, excluded, err = s.skydiveCandidates(ctx, target)
	}
	if err != nil {
		return result, err
	}
	ctx = WithSkydiveLeaseAdmission(ctx)
	sel, _, err := s.SelectAccountWithSchedulerForCapability(ctx, &target.GroupID, "", uuid.NewString(), "skydive", excluded, OpenAIUpstreamTransportHTTPSSE, target.capability(), false, false, false)
	if sel != nil && sel.ReleaseFunc != nil {
		defer sel.ReleaseFunc()
	}
	if err != nil {
		return result, err
	}
	if sel == nil || !sel.Acquired || sel.ReleaseFunc == nil || sel.Account == nil {
		return result, ErrLiveConcurrencyFull
	}
	// Slot time includes negotiation, even on a failed or interrupted offer.
	started := time.Now()
	defer func() { result.LeaseMS = time.Since(started).Milliseconds() }()
	a := sel.Account
	if target.Auto {
		if !currentSkydivePool(ctx).includes(a.ID) {
			return result, ErrLiveUnavailable
		}
		target.AccountID = a.ID
	}
	base, err := s.skydiveEndpoint(ctx, a, target)
	if err != nil {
		return result, err
	}
	if err = checkAccountModerationHook(ctx, a.ID); err != nil {
		return result, err
	}
	result.AccountID = a.ID
	ctx = ContextWithSelectedAccountEgress(ctx, a)
	reqCtx, cancel := context.WithTimeout(ctx, 18*time.Second)
	defer cancel()
	reqCtx = WithHTTPUpstreamRedirectsDisabled(WithHTTPUpstreamProfile(reqCtx, HTTPUpstreamProfileOpenAI))
	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, strings.TrimRight(base, "/")+"/realtime/sd", bytes.NewReader(offer))
	if err != nil {
		return result, err
	}
	req.Header.Set("Content-Type", "application/json")
	token, _, err := s.GetAccessToken(reqCtx, a)
	if err != nil || token == "" {
		return result, ErrLiveUnavailable
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Accept", "application/json")
	if a.Type == AccountTypeOAuth {
		if err := resolveAndSetOpenAIChatGPTAccountHeaders(reqCtx, s.accountRepo, req.Header, a); err != nil {
			return result, ErrLiveUnavailable
		}
	}
	resp, err := s.doOpenAIUpstream(req, resolveAccountProxyURL(a), a)
	if err != nil {
		return result, ErrLiveUnavailable
	}
	defer resp.Body.Close()
	result.UpstreamStatus = resp.StatusCode
	if resp.StatusCode == http.StatusTooManyRequests {
		// Reuse shared OAuth recovery, quota and model-specific policy. Never
		// retry a signaling POST or forward an upstream error body.
		now := time.Now()
		var delay time.Duration
		if hint := parseRetryAfterResetTime(resp.Header, now); hint != nil && hint.After(now) {
			delay = hint.Sub(now)
		}
		holdErr := s.holdSkydiveRetryAfter(ctx, a, delay)
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		s.handleOpenAIAccountUpstreamError(ctx, a, resp.StatusCode, resp.Header, body, "skydive")
		if holdErr != nil {
			return result, ErrOpenAI429RecoveryUnavailable
		}
		if _, until := classifyOpenAIOAuth429(resp.Header, body); until != nil {
			if remaining := time.Until(*until); remaining > delay {
				delay = remaining
			}
		}
		return result, &OpenAI429CooldownError{RetryAfter: delay}
	}
	if resp.StatusCode == http.StatusForbidden {
		// Bound the extra read even on a stalled response. Do not retry the
		// offer, change accounts, or affect scheduling for unrelated requests.
		stop := time.AfterFunc(300*time.Millisecond, cancel)
		result.UpstreamDenial = skydiveDenial(resp)
		stop.Stop()
		return result, ErrLiveUnavailable
	}
	if resp.StatusCode != http.StatusCreated {
		return result, ErrLiveUnavailable
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, 256<<10+1))
	if err != nil || len(data) > 256<<10 {
		return result, ErrLiveUnavailable
	}
	var answer struct {
		Session struct {
			ID string `json:"id"`
		} `json:"session"`
		Transport struct {
			Type string `json:"type"`
			SDP  string `json:"sdp"`
		} `json:"transport"`
	}
	if json.Unmarshal(data, &answer) != nil || answer.Session.ID == "" || answer.Transport.Type != "webrtc" || !strings.HasPrefix(answer.Transport.SDP, "v=0") {
		return result, errors.New("invalid media answer")
	}
	// Only a valid provider answer proves signaling acceptance. It does not
	// prove media readiness or authorize a user charge.
	result.ProviderSessionRef = SkydiveReference(answer.Session.ID)
	acceptOpenAI429Recovery(ctx, a)
	clean, err := json.Marshal(answer)
	if err != nil {
		return result, err
	}
	if err = publish(clean); err != nil {
		return result, err
	}
	// Hold the same scheduler slot until the authenticated gateway disconnects.
	ticks := time.NewTicker(2 * time.Second)
	defer ticks.Stop()
	for {
		select {
		case <-ctx.Done():
			return result, ctx.Err()
		case <-ticks.C:
			if sel.Egress != nil && (sel.Egress.Lease == nil || sel.Egress.Lease.RefreshWithinSafetyWindow(ctx) != nil) {
				return result, ErrLiveUnavailable
			}
			if err = publish([]byte("{}")); err != nil {
				return result, err
			}
		}
	}
}
