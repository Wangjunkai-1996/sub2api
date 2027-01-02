//go:build unit

package service

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/imroc/req/v3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func skydiveTestAccount() *Account {
	return &Account{ID: 1, GroupIDs: []int64{1}, Status: StatusActive, Platform: PlatformOpenAI, Type: AccountTypeOAuth,
		Credentials: map[string]any{"access_token": "synthetic", "chatgpt_account_id": "workspace-a", "email": "member@example.invalid", "chatgpt_user_id": "user-a"},
		Extra:       map[string]any{"codex_5h_used_percent": 90.0}}
}

const skydiveTestBody = `{"account_id":"workspace-a","email":"MEMBER@example.invalid","user_id":"user-a","rate_limit":{%s}}`

func TestSkydiveQuotaWindows(t *testing.T) {
	now := skydivePromoEnd.Add(-48 * time.Hour)
	parse := func(limit string) SkydiveQuota {
		return parseSkydiveQuota([]byte(fmt.Sprintf(skydiveTestBody, limit)), skydiveTestAccount(), now)
	}
	trial := fmt.Sprintf(`"primary_window":{"used_percent":99},"secondary_window":{"used_percent":25,"is_trial":true,"limit_window_seconds":604800,"reset_at":%d,"will_reset":true}`, now.Unix()+60)
	q := parse(trial)
	require.Equal(t, "ok", q.Status)
	require.True(t, *q.IsTrial)
	require.True(t, *q.WillReset)
	require.Nil(t, q.Allowed)
	require.Nil(t, q.LimitReached)
	require.Equal(t, 75.0, *q.RemainingPercent)
	require.Equal(t, 45.0, *q.TrialMinutes)
	require.Equal(t, now.Unix()+60, q.ExpiresAt)
	require.Nil(t, parse(strings.Replace(trial, "604800", "18000", 1)).TrialMinutes)
	require.Nil(t, parse(strings.Replace(trial, `"limit_window_seconds":604800,`, "", 1)).TrialMinutes)
	require.Equal(t, "expired", parse(strings.Replace(trial, fmt.Sprint(now.Unix()+60), "1", 1)).Status)
	require.Nil(t, parseSkydiveQuota([]byte(fmt.Sprintf(skydiveTestBody, strings.Replace(trial, fmt.Sprint(now.Unix()+60), fmt.Sprint(skydivePromoEnd.Unix()+60), 1))), skydiveTestAccount(), skydivePromoEnd).TrialMinutes)
	q = parse(`"primary_window":{"used_percent":20,"reset_at":2000000000},"secondary_window":{"used_percent":80,"is_trial":false,"reset_at":2000000100,"will_reset":false}`)
	require.Equal(t, 20.0, *q.RemainingPercent)
	require.EqualValues(t, 2000000100, *q.ResetAt)
	require.False(t, *q.WillReset)
	require.False(t, *q.IsTrial)
	require.Nil(t, q.TrialMinutes)
	q = parse(`"primary_window":{"used_percent":"0"},"secondary_window":{"used_percent":0}`)
	require.Equal(t, 100.0, *q.RemainingPercent)
	require.Nil(t, q.IsTrial)
	require.Nil(t, q.WillReset)
	q = parse(`"allowed":false,"limit_reached":true,"primary_window":{"used_percent":100}`)
	require.Equal(t, "exhausted", q.Status)
	require.Zero(t, *q.RemainingPercent)
	require.False(t, *q.Allowed)
	require.True(t, *q.LimitReached)
	require.Equal(t, "denied", parse(`"allowed":false,"limit_reached":false,"primary_window":{"used_percent":45}`).Status)
	for _, limit := range []string{"", `"primary_window":null`, `"primary_window":{}`, `"allowed":true,"primary_window":{"used_percent":100}`, `"limit_reached":true,"primary_window":{"used_percent":25}`, `"limit_reached":false,"primary_window":{"used_percent":100}`} {
		q = parse(limit)
		require.Equal(t, "unknown", q.Status, limit)
		require.Nil(t, q.RemainingPercent)
	}
	for _, invalid := range []string{"-1", "101", "null", "1e500", "NaN", `"50"`, "false"} {
		require.Nil(t, parse(`"primary_window":{"used_percent":`+invalid+"}").RemainingPercent)
	}
}

func TestSkydiveQuotaOwnership(t *testing.T) {
	body := fmt.Sprintf(skydiveTestBody, `"primary_window":{"used_percent":25}`)
	for _, field := range []string{"workspace-a", "MEMBER@example.invalid", "user-a"} {
		q := parseSkydiveQuota([]byte(strings.Replace(body, field, "other", 1)), skydiveTestAccount(), time.Now())
		require.Equal(t, "unknown", q.Status)
		require.Nil(t, q.RemainingPercent)
	}
	a := skydiveTestAccount()
	delete(a.Credentials, "email")
	require.Equal(t, "ok", parseSkydiveQuota([]byte(body), a, time.Now()).Status)
	delete(a.Credentials, "chatgpt_user_id")
	require.Empty(t, skydiveQuotaKey(a))
	require.Equal(t, "unknown", parseSkydiveQuota([]byte(body), a, time.Now()).Status)
}

func TestSkydiveQuotaReadOnlyAndIsolated(t *testing.T) {
	var calls, unexpected atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "GET" || r.URL.RequestURI() != "/backend-api/wham/usage?source=skydive" {
			unexpected.Add(1)
			w.WriteHeader(400)
			return
		}
		calls.Add(1)
		assert.Equal(t, "workspace-a", r.Header.Get("ChatGPT-Account-ID"))
		assert.Equal(t, "Bearer synthetic", r.Header.Get("Authorization"))
		assert.Equal(t, "chatgpt", r.Header.Get("OAI-App-Brand"))
		assert.Equal(t, "1", r.Header.Get("X-OpenAI-Codex-Pricing-Chooser"))
		fmt.Fprintf(w, skydiveTestBody, `"primary_window":{"used_percent":25,"is_trial":true}`)
	}))
	defer srv.Close()
	a := skydiveTestAccount()
	repo := &stubQuotaAccountRepo{accounts: map[int64]*Account{1: a}}
	s := NewOpenAIQuotaService(repo, nil, nil, newQuotaRedirectingFactory(srv))
	usage := &AccountUsageService{accountRepo: repo, openAIQuotaService: s}
	ctx := scopedStatisticsServiceContext("openai.quota.read")
	row := usage.CachedSkydiveQuota(ctx, a)
	require.Nil(t, row.SkydiveQuota)
	require.Zero(t, calls.Load())
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			q, err := s.RefreshSkydiveQuota(ctx, 1, row.Binding)
			if assert.NoError(t, err) && assert.NotNil(t, q) {
				assert.Equal(t, "ok", q.Status)
			}
		})
	}
	wg.Wait()
	cached := usage.CachedSkydiveQuota(ctx, a)
	require.Equal(t, 75.0, *cached.RemainingPercent)
	wire, err := json.Marshal(cached)
	require.NoError(t, err)
	for _, private := range []string{"synthetic", "workspace-a", "user-a", "example.invalid", "codex"} {
		require.NotContains(t, string(wire), private)
	}
	require.Nil(t, s.skydive.cached(row.Binding, cached.ExpiresAt).RemainingPercent)
	denied := scopedStatisticsServiceContext("accounts.usage.read")
	require.Nil(t, usage.CachedSkydiveQuota(denied, a))
	_, err = s.RefreshSkydiveQuota(denied, 1, "")
	require.Error(t, err)
	a.GroupIDs = []int64{2}
	_, err = s.RefreshSkydiveQuota(ctx, 1, "")
	require.Error(t, err)
	a.GroupIDs = []int64{1}
	a.Credentials["chatgpt_account_id"] = "workspace-b"
	require.Nil(t, usage.CachedSkydiveQuota(ctx, a).SkydiveQuota)
	_, err = s.RefreshSkydiveQuota(ctx, 1, row.Binding)
	require.Error(t, err)
	for _, change := range []func(*Account){
		func(a *Account) { id := int64(2); a.ParentAccountID = &id },
		func(a *Account) { a.Type = AccountTypeAPIKey },
		func(a *Account) { a.Credentials["auth_mode"] = OpenAIAuthModeAgentIdentity },
		func(a *Account) { a.Credentials["auth_mode"] = OpenAIAuthModePersonalAccessToken },
		func(a *Account) { delete(a.Credentials, "chatgpt_account_id") },
	} {
		candidate := skydiveTestAccount()
		change(candidate)
		repo.accounts[1] = candidate
		_, err = s.RefreshSkydiveQuota(ctx, 1, "")
		require.Error(t, err)
	}
	require.EqualValues(t, 1, calls.Load())
	require.Zero(t, unexpected.Load(), "no models, sessions, charges, reset or other routes")
	require.Zero(t, repo.extraUpdateCalls)
	require.Equal(t, skydiveTestAccount().Extra, a.Extra)
	require.Equal(t, StatusActive, a.Status)
}

func TestSkydiveQuotaFailures(t *testing.T) {
	for _, tc := range []struct {
		code   int
		status string
	}{{401, "forbidden"}, {403, "forbidden"}, {429, "rate_limited"}, {503, "failed"}, {404, "unavailable"}, {200, "unknown"}, {408, "failed"}} {
		t.Run(fmt.Sprint(tc.code), func(t *testing.T) {
			var calls atomic.Int64
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				if tc.code == 408 {
					<-r.Context().Done()
					return
				}
				if tc.code == 429 {
					w.Header().Set("Retry-After", "120")
				}
				w.WriteHeader(tc.code)
				fmt.Fprint(w, `{"account_id":"wrong","rate_limit":{"primary_window":{"used_percent":100}},"error":{"code":"token_revoked"}}`)
			}))
			defer srv.Close()
			a := skydiveTestAccount()
			repo := &stubQuotaAccountRepo{accounts: map[int64]*Account{1: a}}
			s := NewOpenAIQuotaService(repo, nil, nil, func(proxy string) (*req.Client, error) {
				client, err := newQuotaRedirectingFactory(srv)(proxy)
				return client.SetTimeout(150 * time.Millisecond), err
			})
			key := skydiveQuotaKey(a)
			old := 78.0
			s.skydive.snapshots.Set(key, SkydiveQuota{Status: "ok", RemainingPercent: &old, CheckedAt: time.Now().Unix() - 10, ExpiresAt: time.Now().Unix() + 60}, time.Minute)
			for range 2 {
				q, err := s.RefreshSkydiveQuota(context.Background(), 1, key)
				require.NoError(t, err)
				require.Nil(t, q.RemainingPercent)
				require.Equal(t, tc.status, q.Status)
				if tc.code == 429 {
					require.GreaterOrEqual(t, q.RetryAt-q.CheckedAt, int64(120))
				}
			}
			require.EqualValues(t, 1, calls.Load())
			require.Equal(t, skydiveTestAccount(), a)
			require.Zero(t, repo.extraUpdateCalls)
		})
	}
}

func TestSkydiveQuotaRechecksBindingAfterRequest(t *testing.T) {
	a := skydiveTestAccount()
	repo := &stubQuotaAccountRepo{accounts: map[int64]*Account{1: a}}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprintf(w, skydiveTestBody, `"primary_window":{"used_percent":10}`)
	}))
	defer srv.Close()
	s := NewOpenAIQuotaService(repo, nil, nil, func(proxy string) (*req.Client, error) {
		// Simulate a reauthorization after the initial read, before the response.
		replacement := skydiveTestAccount()
		replacement.Credentials["chatgpt_account_id"] = "workspace-b"
		repo.accounts[1] = replacement
		return newQuotaRedirectingFactory(srv)(proxy)
	})
	q, err := s.RefreshSkydiveQuota(context.Background(), 1, skydiveQuotaKey(a))
	require.Error(t, err)
	require.Nil(t, q)
	require.Zero(t, s.skydive.snapshots.ItemCount())
}

func TestSkydiveQuotaDoesNotRefreshTokensOrFallbackToDirect(t *testing.T) {
	for _, change := range []func(*Account){
		func(a *Account) { a.Credentials["expires_at"] = "2025-01-01T00:00:00Z" },
		func(a *Account) { delete(a.Credentials, "access_token") },
		func(a *Account) { a.EgressMode = EgressModePool },
		func(a *Account) { id := int64(2); a.ProxyID = &id },
	} {
		a := skydiveTestAccount()
		change(a)
		repo := &stubQuotaAccountRepo{accounts: map[int64]*Account{1: a}}
		s := NewOpenAIQuotaService(repo, nil, nil, func(string) (*req.Client, error) { t.Fatal("unexpected client creation"); return nil, nil })
		q, err := s.RefreshSkydiveQuota(context.Background(), 1, "")
		require.NoError(t, err)
		require.Equal(t, "unavailable", q.Status)
		require.Nil(t, q.RemainingPercent)
	}
}

func TestSkydiveQuotaControlRouteReadOnly(t *testing.T) {
	for _, mode := range []string{string(AccountEgressPoolRolloutOff), string(AccountEgressPoolRolloutEnforce)} {
		t.Run(mode, func(t *testing.T) {
			egress := &openAIOAuthEgressRepoStub{route: activeDirectOpenAIOAuthRoute(83, 1)}
			resolver := &OpenAIOAuthService{
				egressService:  NewEgressService(egress, nil),
				settingService: newOpenAIDefaultProxySettingService(&settingRepoStub{values: map[string]string{SettingKeyAccountEgressPoolRolloutMode: mode}}, nil),
			}
			a := skydiveTestAccount()
			a.EgressMode = EgressModePool
			a.EgressBindings = []AccountEgressBinding{{RouteID: 83, IsPrimary: true, Status: AccountEgressBindingStatusActive}}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				fmt.Fprintf(w, skydiveTestBody, `"primary_window":{"used_percent":10}`)
			}))
			defer srv.Close()
			s := NewOpenAIQuotaService(nil, nil, nil, newQuotaRedirectingFactory(srv))
			s.SetOAuthEgressResolver(resolver)
			require.Equal(t, "ok", s.fetchSkydiveQuota(t.Context(), a).Status)
			if mode == string(AccountEgressPoolRolloutEnforce) {
				egress.route.State = EgressRouteStateInactive
				require.Equal(t, "unavailable", s.fetchSkydiveQuota(t.Context(), a).Status)
			}
			require.Zero(t, egress.ensureDirectCalls)
			require.Zero(t, egress.ensureProxyCalls)
		})
	}
}
