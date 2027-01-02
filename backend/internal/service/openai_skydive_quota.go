package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/patrickmn/go-cache"
	"golang.org/x/sync/singleflight"
)

// SkydiveQuota is display-only. It is never persisted in account.extra or fed
// into the Codex snapshot, scheduler, reset or billing services.
type SkydiveQuota struct {
	Status           string   `json:"status"`
	CheckedAt        int64    `json:"checked_at,omitempty"`
	ExpiresAt        int64    `json:"expires_at,omitempty"`
	RetryAt          int64    `json:"retry_at,omitempty"`
	RemainingPercent *float64 `json:"remaining_percent,omitempty"`
	IsTrial          *bool    `json:"is_trial,omitempty"`
	Allowed          *bool    `json:"allowed,omitempty"`
	LimitReached     *bool    `json:"limit_reached,omitempty"`
	WillReset        *bool    `json:"will_reset,omitempty"`
	ResetAt          *int64   `json:"reset_at,omitempty"`
	TrialMinutes     *float64 `json:"trial_minutes,omitempty"`
	TrialEndsAt      int64    `json:"trial_ends_at,omitempty"`
}

type skydiveQuotaCache struct {
	snapshots *cache.Cache
	flight    singleflight.Group
}

func newSkydiveQuotaCache() skydiveQuotaCache {
	return skydiveQuotaCache{snapshots: cache.New(30*time.Minute, 10*time.Minute)}
}

func supportsSkydiveQuota(a *Account) bool {
	return a != nil && a.IsOpenAIOAuth() && !a.IsShadow() && !a.IsSyntheticUITest() &&
		!a.IsOpenAIPersonalAccessToken() && !a.IsOpenAIAgentIdentity()
}

// Bind the row and the cache to both workspace and member, including after
// reauthorization of an existing local account. Never use an organization ID.
func skydiveQuotaKey(a *Account) string {
	workspace := strings.TrimSpace(a.GetChatGPTAccountID())
	email := strings.ToLower(strings.TrimSpace(a.GetCredential("email")))
	user := strings.TrimSpace(a.GetChatGPTUserID())
	if workspace == "" || (email == "" && user == "") {
		return ""
	}
	sum := sha256.Sum256([]byte(fmt.Sprintf("%d:%q:%q:%q", a.ID, workspace, email, user)))
	return hex.EncodeToString(sum[:16])
}

type SkydiveQuotaRow struct {
	Binding string `json:"binding"`
	*SkydiveQuota
}

// CachedSkydiveQuota adds no database or upstream requests to either list shape.
func (s *AccountUsageService) CachedSkydiveQuota(ctx context.Context, a *Account) *SkydiveQuotaRow {
	if s == nil || s.openAIQuotaService == nil || !supportsSkydiveQuota(a) {
		return nil
	}
	if scopedAccountAccess(ctx, s.accountRepo, a, "openai.quota.read", false) != nil {
		return nil
	}
	key := skydiveQuotaKey(a)
	if key == "" {
		return &SkydiveQuotaRow{SkydiveQuota: &SkydiveQuota{Status: "unavailable"}}
	}
	return &SkydiveQuotaRow{Binding: key, SkydiveQuota: s.openAIQuotaService.skydive.cached(key, time.Now().Unix())}
}

func (c *skydiveQuotaCache) cached(key string, now int64) *SkydiveQuota {
	if c.snapshots == nil {
		return nil
	}
	v, ok := c.snapshots.Get(key)
	if !ok {
		return nil
	}
	q := v.(SkydiveQuota)
	if q.ExpiresAt <= now {
		return &SkydiveQuota{Status: "expired", CheckedAt: q.CheckedAt}
	}
	return &q
}

func (s *OpenAIQuotaService) skydiveAccount(ctx context.Context, id int64, binding string) (*Account, string, error) {
	a, err := s.accountRepo.GetByID(ctx, id)
	if err != nil || a == nil || a.ID != id {
		return nil, "", infraerrors.NotFound("OPENAI_QUOTA_ACCOUNT_NOT_FOUND", "account not found")
	}
	if err := scopedAccountAccess(ctx, s.accountRepo, a, "openai.quota.read", false); err != nil {
		return nil, "", err
	}
	key := skydiveQuotaKey(a)
	if !supportsSkydiveQuota(a) || key == "" || (binding != "" && key != binding) {
		return nil, "", infraerrors.New(http.StatusConflict, "SKYDIVE_QUOTA_UNAVAILABLE", "Skydive quota unavailable for this account")
	}
	return a, key, nil
}

func (s *OpenAIQuotaService) RefreshSkydiveQuota(ctx context.Context, id int64, binding string) (*SkydiveQuota, error) {
	if s == nil || s.accountRepo == nil || s.skydive.snapshots == nil || s.privacyClientFactory == nil {
		return nil, infraerrors.New(503, "SKYDIVE_QUOTA_UNAVAILABLE", "Skydive quota unavailable")
	}
	a, key, err := s.skydiveAccount(ctx, id, binding)
	if err != nil {
		return nil, err
	}
	// All callers, including followers and cache hits, must pass their own scope check.
	result, err, shared := s.skydive.flight.Do(key, func() (any, error) {
		now := time.Now().Unix()
		if q := s.skydive.cached(key, now); q != nil && (now < q.RetryAt || (q.Status != "expired" && now < q.CheckedAt+5)) {
			return q, nil
		}
		q := s.fetchSkydiveQuota(ctx, a)
		if _, _, err := s.skydiveAccount(ctx, id, key); err != nil {
			return nil, err
		}
		// Only normalized observations or a short negative status survive. Never
		// serve the previous balance following an error or an identity mismatch.
		ttl := cache.DefaultExpiration
		if wait := time.Until(time.Unix(q.RetryAt, 0)); wait > 30*time.Minute {
			ttl = wait
		}
		s.skydive.snapshots.Set(key, q, ttl)
		return &q, nil
	})
	if err != nil {
		return nil, err
	}
	if shared {
		if _, _, err := s.skydiveAccount(ctx, id, key); err != nil {
			return nil, err
		}
	}
	return result.(*SkydiveQuota), nil
}

func skydiveFailure(status string, headers http.Header) SkydiveQuota {
	now := time.Now()
	retry := now.Add(30 * time.Second)
	if hint := parseRetryAfterResetTime(headers, now); hint != nil && hint.After(retry) {
		retry = *hint
	}
	expires := now.Add(5 * time.Minute).Unix()
	if retry.Unix() >= expires {
		expires = retry.Unix() + 1
	}
	return SkydiveQuota{Status: status, CheckedAt: now.Unix(), RetryAt: retry.Unix() + 1, ExpiresAt: expires}
}

func (s *OpenAIQuotaService) fetchSkydiveQuota(ctx context.Context, a *Account) SkydiveQuota {
	// Do not invoke token refresh, agent tasks, reset-credit details or model probes.
	token := strings.TrimSpace(a.GetOpenAIAccessToken())
	if token == "" || a.IsOpenAITokenExpired() || (a.GetCredential("expires_at") != "" && a.GetOpenAITokenExpiresAt() == nil) {
		return skydiveFailure("unavailable", nil)
	}
	ctx, cancel := context.WithTimeout(ctx, openaiQuotaUpstreamTimeout)
	defer cancel()
	// Match ordinary quota routing. A legacy direct account must not pass
	// through OAuth bootstrap, which can create a default egress route.
	resolver := s.oauthEgressResolver
	if a.EgressMode == EgressModePool && resolver == nil {
		return skydiveFailure("unavailable", nil)
	}
	var proxy string
	var err error
	if resolver.accountUsesEnforcedEgressPool(ctx, a) {
		proxy, err = resolver.resolveOpenAIPrimaryControlProxyURL(ctx, a)
	} else if a.ProxyID != nil {
		if resolver == nil {
			resolver = &OpenAIOAuthService{proxyRepo: s.proxyRepo}
		}
		proxy, err = resolver.ResolveOpenAIOAuthProxyURL(ctx, a.ProxyID)
	}
	if err != nil {
		return skydiveFailure("unavailable", nil)
	}
	client, err := s.privacyClientFactory(proxy)
	if err != nil || client == nil {
		return skydiveFailure("failed", nil)
	}
	headers := buildCodexCommonHeaders(token, strings.TrimSpace(a.GetChatGPTAccountID()), a.IsChatGPTAccountFedRAMP())
	headers["oai-app-brand"] = "chatgpt"
	headers["x-openai-codex-pricing-chooser"] = "1"
	// The shared privacy client rejects redirects at construction.
	resp, err := client.R().SetContext(ctx).SetHeaders(headers).
		DisableAutoReadResponse().Get(chatGPTUsageURL + "?source=skydive")
	if err != nil {
		return skydiveFailure("failed", nil)
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK:
		const size = 1 << 20
		body, err := io.ReadAll(io.LimitReader(resp.Body, size+1))
		if err != nil || len(body) > size {
			return skydiveFailure("failed", nil)
		}
		return parseSkydiveQuota(body, a, time.Now())
	case http.StatusTooManyRequests:
		return skydiveFailure("rate_limited", resp.Header)
	case http.StatusUnauthorized, http.StatusForbidden:
		return skydiveFailure("forbidden", resp.Header)
	case http.StatusNotFound:
		return skydiveFailure("unavailable", resp.Header)
	default:
		return skydiveFailure("failed", resp.Header)
	}
}

type skydiveWindow struct {
	Used      *float64 `json:"used_percent"`
	Trial     *bool    `json:"is_trial"`
	Seconds   int64    `json:"limit_window_seconds"`
	WillReset *bool    `json:"will_reset"`
	ResetAt   *int64   `json:"reset_at"`
}

func (w *skydiveWindow) trial() bool { return w.Trial != nil && *w.Trial }

// https://help.openai.com/en/articles/20001753-skydive-holiday-promo
// Jan 2, 2027 10:00 Pacific. Do not carry the 60-minute rule into a later promotion.
var skydivePromoEnd = time.Date(2027, 1, 2, 18, 0, 0, 0, time.UTC)

func parseSkydiveQuota(body []byte, a *Account, now time.Time) SkydiveQuota {
	var data struct {
		AccountID string `json:"account_id"`
		Email     string `json:"email"`
		UserID    string `json:"user_id"`
		Limit     struct {
			Allowed   *bool           `json:"allowed"`
			Reached   *bool           `json:"limit_reached"`
			Primary   json.RawMessage `json:"primary_window"`
			Secondary json.RawMessage `json:"secondary_window"`
		} `json:"rate_limit"`
	}
	unknown := SkydiveQuota{Status: "unknown", CheckedAt: now.Unix(), ExpiresAt: now.Add(5 * time.Minute).Unix(), RetryAt: now.Unix() + 30}
	if json.Unmarshal(body, &data) != nil {
		return unknown
	}
	email, user := strings.TrimSpace(a.GetCredential("email")), strings.TrimSpace(a.GetChatGPTUserID())
	if data.AccountID == "" || data.AccountID != strings.TrimSpace(a.GetChatGPTAccountID()) ||
		(email != "" && !strings.EqualFold(email, data.Email)) ||
		(user != "" && data.UserID != "" && user != data.UserID) ||
		(email == "" && (user == "" || user != data.UserID)) {
		return unknown
	}

	limit := data.Limit
	var best *skydiveWindow
	for _, raw := range []json.RawMessage{limit.Primary, limit.Secondary} {
		var w skydiveWindow
		if json.Unmarshal(raw, &w) != nil || w.Used == nil || !(*w.Used >= 0 && *w.Used <= 100) {
			continue
		}
		if best == nil || (w.trial() && !best.trial()) || (w.trial() == best.trial() && *w.Used > *best.Used) {
			best = &w
		}
	}
	q := unknown
	q.Allowed, q.LimitReached = limit.Allowed, limit.Reached
	denied := q.Allowed != nil && !*q.Allowed
	reached := q.LimitReached != nil && *q.LimitReached
	if best == nil {
		if denied && !reached {
			q.Status = "denied"
		}
		return q
	}
	if best.ResetAt != nil && (*best.ResetAt <= 0 || *best.ResetAt > 253402300799) { // last second of year 9999
		return unknown
	}
	if best.ResetAt != nil && *best.ResetAt <= now.Unix() {
		unknown.Status = "expired"
		return unknown
	}
	remaining := 100 - *best.Used
	empty := remaining == 0
	if (q.LimitReached != nil && reached != empty) || (empty && q.Allowed != nil && *q.Allowed) {
		return q
	}
	q.Status = "ok"
	q.RetryAt = 0
	q.RemainingPercent, q.IsTrial, q.ResetAt, q.WillReset = &remaining, best.Trial, best.ResetAt, best.WillReset
	if empty {
		q.Status = "exhausted"
	} else if denied {
		q.Status = "denied"
	}
	if q.ResetAt != nil {
		q.ExpiresAt = min(q.ExpiresAt, *q.ResetAt)
	}
	if best.trial() && now.Before(skydivePromoEnd) {
		q.TrialEndsAt = skydivePromoEnd.Unix()
		q.ExpiresAt = min(q.ExpiresAt, q.TrialEndsAt)
		if !denied && best.Seconds == 7*24*3600 && best.ResetAt != nil && *best.ResetAt <= now.Unix()+best.Seconds {
			minutes := remaining * 60 / 100
			q.TrialMinutes = &minutes
		}
	}
	return q
}
