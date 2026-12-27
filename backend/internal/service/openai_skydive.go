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
)

const OpenAIEndpointCapabilitySkydive OpenAIEndpointCapability = "skydive"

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

func (s *OpenAIGatewayService) skydiveBase(a *Account) (string, error) {
	if a == nil || !a.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilitySkydive) || !a.IsModelSupported("skydive") {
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

// A restricted test lease must use both the configured group and the pinned
// account. A group edit must never turn a retry into a call on another account.
type SkydiveTarget struct {
	GroupID, AccountID int64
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
	if err != nil || a == nil || a.ID != target.AccountID || !a.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilitySkydive) || !a.IsModelSupported("skydive") {
		return nil
	}
	for _, binding := range a.AccountGroups {
		if binding.AccountID != target.AccountID || binding.GroupID != target.GroupID {
			continue
		}
		g := binding.Group
		if IsSkydiveGroup(g) && g.ID == target.GroupID && (!g.RequireOAuthOnly || a.IsOpenAIOAuth()) && (!g.RequirePrivacySet || a.IsPrivacySet()) {
			return a
		}
	}
	return nil
}

// A persistent reset can remove the account from the scheduling query entirely.
// Diagnose only the pinned account. Never return a replacement candidate or
// admit the request based on this read, even if the deadline just expired.
func (s *OpenAIGatewayService) skydivePersistedCooldown(ctx context.Context, target SkydiveTarget) error {
	a := s.skydiveBoundAccount(ctx, target)
	if a == nil || !a.IsRateLimited() {
		return ErrLiveUnavailable
	}
	// Evaluate a private copy without triggering a quota reset or persisting
	// a threshold pause. Keep the actual scheduler and runtime blocks intact.
	reset := *a.RateLimitResetAt
	check := a.CloneForRequest()
	check.RateLimitResetAt = nil
	if ResolveOpenAIAutoResetCreditConfig(check).Enabled ||
		!isOpenAICompatibleAccountEligibleForRequest(ctx, check, PlatformOpenAI, "skydive", false, OpenAIEndpointCapabilitySkydive) ||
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
	if _, err := s.skydiveBase(check); err != nil || ctx.Err() != nil {
		return ErrLiveUnavailable
	}
	if wait := time.Until(reset); wait > 0 {
		return &OpenAI429CooldownError{RetryAfter: wait}
	}
	return ErrLiveUnavailable
}

func (s *OpenAIGatewayService) skydiveCandidates(ctx context.Context, target SkydiveTarget) (*Account, map[int64]struct{}, error) {
	if target.GroupID <= 0 || target.AccountID <= 0 || s == nil || s.cfg == nil || s.cfg.UsesSharedSimpleModePool() {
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
		!pinned.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilitySkydive) || !pinned.IsModelSupported("skydive") {
		return nil, nil, ErrLiveUnavailable
	}
	if pinned.IsOpenAIOAuthLike() && s.concurrencyService != nil {
		reader, ok := s.concurrencyService.cache.(interface {
			GetSkydiveRetryAfter(context.Context, int64) (time.Duration, error)
		})
		if !ok {
			return nil, nil, ErrOpenAI429RecoveryUnavailable
		}
		checkCtx, cancel := context.WithTimeout(ctx, openAI429CacheTimeout)
		defer cancel()
		delay, err := reader.GetSkydiveRetryAfter(checkCtx, pinned.ID)
		if err != nil {
			return nil, nil, ErrOpenAI429RecoveryUnavailable
		}
		if delay > 0 {
			if s.skydiveBoundAccount(ctx, target) == nil {
				return nil, nil, ErrLiveUnavailable
			}
			return nil, nil, &OpenAI429CooldownError{RetryAfter: delay}
		}
	}
	return pinned, excluded, nil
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
	if remaining := a.GetModelRateLimitRemainingTimeWithContext(ctx, "skydive"); remaining > 0 {
		return "", &OpenAI429CooldownError{RetryAfter: remaining}
	}
	return s.skydiveBase(a)
}

func (s *OpenAIGatewayService) SkydiveReady(ctx context.Context, target SkydiveTarget) error {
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
	UpstreamStatus     int
	ProviderSessionRef string
	LeaseMS            int64
}

// SkydiveReference correlates high-entropy identifiers without logging the
// original order or provider session ID.
func SkydiveReference(id string) string { return hashLiveCallID(id)[:32] }

func (s *OpenAIGatewayService) ServeSkydiveLease(ctx context.Context, target SkydiveTarget, offer []byte, publish func([]byte) error) (result SkydiveLeaseResult, err error) {
	if !ValidSkydiveOffer(offer) {
		return result, ErrLiveUnavailable
	}
	_, excluded, err := s.skydiveCandidates(ctx, target)
	if err != nil {
		return result, err
	}
	sel, _, err := s.SelectAccountWithSchedulerForCapability(ctx, &target.GroupID, "", uuid.NewString(), "skydive", excluded, OpenAIUpstreamTransportHTTPSSE, OpenAIEndpointCapabilitySkydive, false, false, false)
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
	base, err := s.skydiveEndpoint(ctx, a, target)
	if err != nil {
		return result, err
	}
	if err = checkAccountModerationHook(ctx, a.ID); err != nil {
		return result, err
	}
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
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		// Reuse shared OAuth recovery, quota and model-specific policy. Never
		// retry a signaling POST or forward an upstream error body.
		s.handleOpenAIAccountUpstreamError(ctx, a, resp.StatusCode, resp.Header, body, "skydive")
		now := time.Now()
		_, until := classifyOpenAIOAuth429(resp.Header, body)
		if until == nil || !until.After(now) {
			until = parseRetryAfterResetTime(resp.Header, now)
		}
		var delay time.Duration
		if until != nil && until.After(now) {
			delay = until.Sub(now)
		}
		return result, &OpenAI429CooldownError{RetryAfter: delay}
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
