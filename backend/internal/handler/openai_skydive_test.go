package handler

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestSkydiveInternalOnly(t *testing.T) {
	for _, id := range []string{"", "101"} {
		t.Setenv("KKAI_SKYDIVE_INTERNAL_KEY_ID", id)
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/backend-api/codex/skydive/lease", nil)
		new(OpenAIGatewayHandler).SkydiveLease(c)
		require.Equal(t, 403, w.Code)
	}
}

func skydiveHandlerGroup(g *service.Group) {
	g.AllowLive = true
	g.IsExclusive = true
	g.SubscriptionType = service.SubscriptionTypeStandard
	g.ModelAllowlist = service.GroupModelAllowlist{Enabled: true, Models: []string{"skydive"}}
}

func TestSkydiveRestrictedAdmission(t *testing.T) {
	fixture := newWSGroupPricingAPIKeyRepoStub(1)
	skydiveHandlerGroup(&fixture.group)
	fixture.apiKey.Group = &fixture.group
	key := &fixture.apiKey
	t.Setenv("KKAI_SKYDIVE_INTERNAL_KEY_ID", fmt.Sprint(key.ID))
	t.Setenv("KKAI_SKYDIVE_GROUP_ID", fmt.Sprint(key.Group.ID))
	t.Setenv("KKAI_SKYDIVE_ACCOUNT_ID", "72")
	target, ok := skydiveTarget(key, key.UserID)
	require.True(t, ok)
	require.Equal(t, service.SkydiveTarget{GroupID: fixture.group.ID, AccountID: 72}, target)
	fixture.group.SubscriptionType = service.SubscriptionTypeSubscription
	_, ok = skydiveTarget(key, key.UserID)
	require.False(t, ok)
	fixture.group.SubscriptionType = service.SubscriptionTypeStandard
	_, ok = skydiveTarget(key, key.UserID+1)
	require.False(t, ok)
	for _, tc := range []struct{ name, value string }{
		{"KKAI_SKYDIVE_INTERNAL_KEY_ID", ""},
		{"KKAI_SKYDIVE_INTERNAL_KEY_ID", fmt.Sprint(key.ID + 1)},
		{"KKAI_SKYDIVE_GROUP_ID", ""},
		{"KKAI_SKYDIVE_GROUP_ID", fmt.Sprint(key.Group.ID + 1)},
		{"KKAI_SKYDIVE_ACCOUNT_ID", ""},
		{"KKAI_SKYDIVE_ACCOUNT_ID", "-1"},
		{"KKAI_SKYDIVE_ACCOUNT_ID", "72,73"},
	} {
		t.Run(tc.name+"_"+tc.value, func(t *testing.T) {
			t.Setenv(tc.name, tc.value)
			_, ok := skydiveTarget(key, key.UserID)
			require.False(t, ok)
		})
	}
}

type skyLeaseUpstream struct {
	service.HTTPUpstream
	calls       int
	payload     string
	beforeLimit func(context.Context)
	forbidden   bool
}

func (s *skyLeaseUpstream) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	s.calls++
	b, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	s.payload = string(b)
	if s.forbidden {
		return &http.Response{StatusCode: 403, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"insufficient_permissions","message":"private reason"}}`))}, nil
	}
	if s.calls == 1 {
		if s.beforeLimit != nil {
			s.beforeLimit(req.Context())
		}
		return &http.Response{StatusCode: 429, Header: http.Header{"Retry-After": {"30"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"message":"private reason"}}`))}, nil
	}
	return &http.Response{StatusCode: 201, Body: io.NopCloser(strings.NewReader(`{"session":{"id":"fixture-session"},"transport":{"type":"webrtc","sdp":"v=0"}}`))}, nil
}

// Exercise the shared Redis admission scripts with a controlled clock. Neither
// the read-only readiness check nor a racing lease may send a second offer.
func TestSkydiveOAuthCooldown(t *testing.T) {
	checkSkydiveLeaseFailure(t, "media")
}

func TestSkydiveSharedTextRecovery(t *testing.T) {
	checkSkydiveLeaseFailure(t, "text")
}

func TestSkydiveLate429AfterConcurrentTextLimit(t *testing.T) {
	checkSkydiveLeaseFailure(t, "late")
}

func TestSkydiveForbiddenAudit(t *testing.T) {
	checkSkydiveLeaseFailure(t, "forbidden")
}

func checkSkydiveLeaseFailure(t *testing.T, recovery string) {
	t.Helper()
	now := time.Now().Truncate(time.Millisecond)
	redisServer := miniredis.RunT(t)
	redisServer.SetTime(now)
	client := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	slots := repository.NewConcurrencyCache(client, 15, 900)
	concurrency := service.NewConcurrencyService(slots)
	cfg := &config.Config{RunMode: config.RunModeStandard}
	billing := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
	defer billing.Stop()
	repo := skyKeys{newWSGroupPricingAPIKeyRepoStub(1)}
	repo.apiKey.User.Balance = 100
	skydiveHandlerGroup(&repo.group)
	repo.apiKey.User.AllowedGroups = []int64{repo.group.ID}
	t.Setenv("KKAI_SKYDIVE_INTERNAL_KEY_ID", fmt.Sprint(repo.apiKey.ID))
	t.Setenv("KKAI_SKYDIVE_GROUP_ID", fmt.Sprint(repo.group.ID))
	t.Setenv("KKAI_SKYDIVE_ACCOUNT_ID", "72")
	keys := service.NewAPIKeyService(repo, nil, nil, nil, nil, nil, cfg)
	account := service.Account{ID: 72, AccountGroups: []service.AccountGroup{{AccountID: 72, GroupID: repo.group.ID, Group: &repo.group}}, GroupIDs: []int64{repo.group.ID}, Platform: service.PlatformOpenAI, Type: service.AccountTypeOAuth, Status: service.StatusActive, Schedulable: true, Concurrency: 1,
		Credentials: map[string]any{"access_token": "fixture-only", "chatgpt_account_id": "workspace-fixture"}, Extra: map[string]any{"skydive_enabled": true}}
	accounts := &openAIWSUsageHandlerAccountRepoStub{account: account}
	upstream := &skyLeaseUpstream{forbidden: recovery == "forbidden"}
	gateway := service.NewOpenAIGatewayService(accounts, nil, nil, nil, nil, nil, nil, cfg,
		nil, concurrency, service.NewBillingService(cfg, nil), service.NewRateLimitService(accounts, nil, cfg, nil, nil), billing, upstream, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil)
	h := NewOpenAIGatewayHandler(gateway, concurrency, billing, keys, nil, nil, nil, nil, cfg)
	engine := gin.New()
	engine.POST("/backend-api/codex/skydive/lease", gin.HandlerFunc(middleware.NewAPIKeyAuthMiddleware(keys, nil, cfg)), h.SkydiveLease)
	core, logs := observer.New(zap.InfoLevel)
	ctx := logger.IntoContext(t.Context(), zap.New(core))
	send := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequestWithContext(ctx, "POST", "/backend-api/codex/skydive/lease", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+repo.apiKey.Key)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		return w
	}
	const probe = `{"model":"skydive","probe":true}`
	const offer = `{"session":{"type":"skydive"},"transport":{"type":"webrtc","sdp":"v=0"}}`
	const body = `{"model":"skydive","order_id":"%s","offer":` + offer + `}`
	require.Equal(t, 204, send(probe).Code)
	for _, invalid := range []string{"", "invalid", "00000000-0000-0000-0000-000000000000"} {
		w := send(fmt.Sprintf(body, invalid))
		require.Equal(t, 400, w.Code)
		require.Empty(t, w.Header().Get("X-KKAI-Lease-Ref"))
	}
	require.Zero(t, upstream.calls)
	if recovery == "late" {
		// The media offer is in flight when an ordinary request advances
		// their shared generation first. It owns the two-second text limit.
		upstream.beforeLimit = func(media context.Context) {
			require.True(t, service.IsSkydiveLeaseAdmission(media))
			other, _, err := concurrency.BeginOpenAI429Attempt(ctx, account.ID, "")
			require.NoError(t, err)
			require.NotNil(t, other)
			defer other.Release()
			applied, err := other.RateLimited(ctx, 2*time.Second)
			require.NoError(t, err)
			require.True(t, applied)
		}
	}
	orderID := uuid.NewString()
	w := send(fmt.Sprintf(body, orderID))
	if upstream.forbidden {
		require.Equal(t, http.StatusServiceUnavailable, w.Code)
		require.Empty(t, w.Body.String())
		require.Empty(t, w.Header().Get("Retry-After"))
		require.Equal(t, 1, upstream.calls)
		events := logs.FilterMessage("skydive.lease.closed").All()
		require.Len(t, events, 1)
		fields := events[0].ContextMap()
		require.EqualValues(t, 403, fields["upstream_status"])
		require.Empty(t, fields["provider_session_ref"])
		require.NotContains(t, fmt.Sprint(fields, w.Header()), "private reason")
		require.NotContains(t, fmt.Sprint(fields, w.Header()), "insufficient_permissions")
		require.Equal(t, "permission", fields["upstream_denial"])
		require.Equal(t, "code", fields["upstream_denial_shape"])
		require.Equal(t, "access_denied", fields["upstream_denial_reason"])
		require.EqualValues(t, 0, fields["auto_pool_size"])
		require.Equal(t, false, fields["sticky_previous_hit"])
		require.Equal(t, false, fields["sticky_session_hit"])
		require.Contains(t, fields, "candidate_count")
		require.Contains(t, fields, "top_k")
		return
	}
	require.Equal(t, 429, w.Code)
	require.Equal(t, "30", w.Header().Get("Retry-After"))
	require.Empty(t, w.Body.String())
	require.JSONEq(t, offer, upstream.payload)
	entries := logs.FilterMessage("skydive.lease.closed").All()
	require.Len(t, entries, 1)
	audit := entries[0].ContextMap()
	require.Equal(t, service.SkydiveReference(orderID), audit["order_ref"])
	require.Equal(t, w.Header().Get("X-KKAI-Lease-Ref"), audit["lease_ref"])
	require.NotEmpty(t, audit["lease_ref"])
	require.Empty(t, audit["provider_session_ref"])
	require.Equal(t, "unreported", audit["provider_usage"])
	require.EqualValues(t, 429, audit["http_status"])
	require.EqualValues(t, 429, audit["upstream_status"])
	require.NotContains(t, fmt.Sprint(audit), orderID)
	require.NotContains(t, fmt.Sprint(audit), "private reason")
	if recovery == "late" {
		status := concurrency.OpenAI429Statuses(ctx, []service.Account{account})[account.ID]
		require.NotNil(t, status)
		require.Equal(t, now.Add(2*time.Second).UnixMilli(), status.UntilMS)
	}
	// Shared non-media traffic can probe earlier. Skydive must wait all 30 s.
	redisServer.SetTime(now.Add(12 * time.Second))
	blockedProbe := send(probe)
	require.Equal(t, 429, blockedProbe.Code)
	require.Equal(t, "18", blockedProbe.Header().Get("Retry-After"))
	rejected := send(fmt.Sprintf(body, uuid.NewString()))
	require.Equal(t, 429, rejected.Code)
	require.Equal(t, "18", rejected.Header().Get("Retry-After"))
	require.NotEqual(t, w.Header().Get("X-KKAI-Lease-Ref"), rejected.Header().Get("X-KKAI-Lease-Ref"))
	require.Equal(t, 1, upstream.calls)
	userCount, err := slots.GetUserConcurrency(ctx, repo.apiKey.UserID)
	require.NoError(t, err)
	require.Zero(t, userCount)
	accountCount, err := slots.GetAccountConcurrency(ctx, account.ID)
	require.NoError(t, err)
	require.Zero(t, accountCount)

	if recovery != "media" {
		normal, _, err := concurrency.BeginOpenAI429Attempt(ctx, account.ID, "")
		require.NoError(t, err)
		require.NotNil(t, normal)
		defer normal.Release()
		require.True(t, normal.Probe())
		accepted, err := normal.Accepted(ctx)
		require.NoError(t, err)
		require.True(t, accepted)
		normal.Release()
		status := concurrency.OpenAI429Statuses(ctx, []service.Account{account})[account.ID]
		require.NotNil(t, status)
		require.Equal(t, "ramping", status.Phase)
		for _, payload := range []string{probe, fmt.Sprintf(body, uuid.NewString())} {
			blocked := send(payload)
			require.Equal(t, 429, blocked.Code)
			require.Equal(t, "18", blocked.Header().Get("Retry-After"))
		}
		require.Equal(t, 1, upstream.calls)
		redisServer.SetTime(now.Add(30 * time.Second))
		require.Equal(t, 204, send(probe).Code)
		require.Equal(t, 1, upstream.calls)
		return
	}

	redisServer.SetTime(now.Add(31 * time.Second))
	require.Equal(t, 204, send(probe).Code)
	leaseCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	result, err := gateway.ServeSkydiveLease(leaseCtx, service.SkydiveTarget{GroupID: repo.group.ID, AccountID: account.ID}, []byte(offer), func([]byte) error { cancel(); return nil })
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, 201, result.UpstreamStatus)
	require.Equal(t, 2, upstream.calls)
	status := concurrency.OpenAI429Statuses(ctx, []service.Account{account})[account.ID]
	require.NotNil(t, status)
	require.Equal(t, "ramping", status.Phase)
}

func TestSkydiveAutoAdmissionRequiresExplicitSelector(t *testing.T) {
	fixture := newWSGroupPricingAPIKeyRepoStub(1)
	skydiveHandlerGroup(&fixture.group)
	fixture.group.RequireOAuthOnly, fixture.group.RequirePrivacySet = true, true
	keys := newWSGroupPricingAPIKeyService(fixture)
	key, err := keys.GetByKey(t.Context(), fixture.apiKey.Key)
	require.NoError(t, err)
	t.Setenv("KKAI_SKYDIVE_INTERNAL_KEY_ID", fmt.Sprint(key.ID))
	t.Setenv("KKAI_SKYDIVE_GROUP_ID", fmt.Sprint(key.Group.ID))
	t.Setenv("KKAI_SKYDIVE_ACCOUNT_ID", "auto")
	// Auth snapshots can omit RequireOAuthOnly. The service rechecks the live group.
	key.Group.RequireOAuthOnly = false
	target, ok := skydiveTarget(key, key.UserID)
	require.True(t, ok)
	require.Equal(t, service.SkydiveTarget{GroupID: key.Group.ID, Auto: true}, target)
	for _, value := range []string{"", "0", "00", "+1", "01", " auto", "auto ", "AUTO", "auto,72", "9223372036854775808"} {
		t.Run("reject_"+value, func(t *testing.T) {
			t.Setenv("KKAI_SKYDIVE_ACCOUNT_ID", value)
			got, valid := skydiveTarget(key, key.UserID)
			require.False(t, valid)
			require.Zero(t, got)
		})
	}
	for _, name := range []string{"KKAI_SKYDIVE_INTERNAL_KEY_ID", "KKAI_SKYDIVE_GROUP_ID"} {
		t.Run(name, func(t *testing.T) {
			t.Setenv(name, "auto")
			_, valid := skydiveTarget(key, key.UserID)
			require.False(t, valid)
		})
	}
	_, ok = skydiveTarget(key, key.UserID+1)
	require.False(t, ok)
	key.Group.ModelAllowlist.Models = []string{"skydive", "other"}
	_, ok = skydiveTarget(key, key.UserID)
	require.False(t, ok)
}

func TestSkydiveAutoProbeRechecksMembership(t *testing.T) {
	cfg := &config.Config{RunMode: config.RunModeStandard}
	repo := skyKeys{newWSGroupPricingAPIKeyRepoStub(1)}
	repo.apiKey.User.Balance = 100
	repo.apiKey.User.AllowedGroups = []int64{repo.group.ID}
	skydiveHandlerGroup(&repo.group)
	repo.group.RequireOAuthOnly, repo.group.RequirePrivacySet = true, true
	t.Setenv("KKAI_SKYDIVE_INTERNAL_KEY_ID", fmt.Sprint(repo.apiKey.ID))
	t.Setenv("KKAI_SKYDIVE_GROUP_ID", fmt.Sprint(repo.group.ID))
	t.Setenv("KKAI_SKYDIVE_ACCOUNT_ID", "auto")
	keys := service.NewAPIKeyService(repo, nil, nil, nil, nil, nil, cfg)
	billing := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
	defer billing.Stop()
	group := repo.group
	accounts := &openAIWSUsageHandlerAccountRepoStub{account: service.Account{
		ID: 72, GroupIDs: []int64{group.ID}, AccountGroups: []service.AccountGroup{{AccountID: 72, GroupID: group.ID, Group: &group}},
		Platform: service.PlatformOpenAI, Type: service.AccountTypeOAuth, Status: service.StatusActive, Schedulable: true, Concurrency: 1,
		Credentials: map[string]any{"access_token": "fixture-only", "chatgpt_account_id": "workspace-fixture"},
		Extra:       map[string]any{"privacy_mode": service.PrivacyModeTrainingOff},
	}}
	gateway := service.NewOpenAIGatewayService(&skyAutoAccountRepo{accounts}, nil, nil, nil, nil, nil, nil, cfg,
		nil, nil, nil, nil, billing, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	h := NewOpenAIGatewayHandler(gateway, nil, billing, keys, nil, nil, nil, nil, cfg)
	engine := gin.New()
	const path = "/backend-api/codex/skydive/lease"
	engine.POST(path, gin.HandlerFunc(middleware.NewAPIKeyAuthMiddleware(keys, nil, cfg)), h.SkydiveLease)
	probe := func(expected int) {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(`{"model":"skydive","probe":true}`))
		req.Header.Set("Authorization", "Bearer "+repo.apiKey.Key)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		engine.ServeHTTP(w, req)
		require.Equal(t, expected, w.Code)
		require.Empty(t, w.Header().Get("X-KKAI-Lease-Ref"))
		require.Empty(t, w.Body.String())
	}
	probe(http.StatusNoContent)
	group.RequireOAuthOnly = false
	probe(http.StatusServiceUnavailable)
	group.RequireOAuthOnly = true
	group.RequirePrivacySet = false
	probe(http.StatusServiceUnavailable)
	group.RequirePrivacySet = true
	accounts.account.AccountGroups = nil // Simulate stale GroupIDs after the membership is removed.
	probe(http.StatusServiceUnavailable)
}

type skyAutoAccountRepo struct {
	*openAIWSUsageHandlerAccountRepoStub
}

func (s *skyAutoAccountRepo) ListByGroup(context.Context, int64) ([]service.Account, error) {
	return []service.Account{s.account}, nil
}

// Keep the initial group read stale while GetByID sees a later revocation.
type skySnapshotPoolRepo struct {
	*openAIWSUsageHandlerAccountRepoStub
	listed service.Account
}

func (r *skySnapshotPoolRepo) ListByGroup(_ context.Context, groupID int64) ([]service.Account, error) {
	if groupID != r.listed.GroupIDs[0] {
		return nil, service.ErrGroupNotFound
	}
	return []service.Account{r.listed}, nil
}

type skySnapshotSignal struct {
	service.HTTPUpstream
	ids       []int64
	workspace string
}

func (u *skySnapshotSignal) Do(req *http.Request, _ string, accountID int64, _ int) (*http.Response, error) {
	u.ids = append(u.ids, accountID)
	u.workspace = req.Header.Get("ChatGPT-Account-ID")
	return &http.Response{StatusCode: http.StatusCreated, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(
		`{"session":{"id":"fixture-session"},"transport":{"type":"webrtc","sdp":"v=0"}}`))}, nil
}

type skySnapshotWriter struct {
	*httptest.ResponseRecorder
	cancel context.CancelFunc
}

func (w *skySnapshotWriter) Flush() {
	w.ResponseRecorder.Flush()
	w.cancel()
}

func TestSkydiveAutoSchedulerSnapshotAndRevocation(t *testing.T) {
	ctx := t.Context()
	redisServer := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	cfg := &config.Config{RunMode: config.RunModeStandard}
	repo := skyKeys{newWSGroupPricingAPIKeyRepoStub(1)}
	repo.apiKey.User.Balance = 100
	repo.apiKey.User.AllowedGroups = []int64{repo.group.ID}
	skydiveHandlerGroup(&repo.group)
	repo.group.RequireOAuthOnly, repo.group.RequirePrivacySet = true, true
	t.Setenv("KKAI_SKYDIVE_INTERNAL_KEY_ID", fmt.Sprint(repo.apiKey.ID))
	t.Setenv("KKAI_SKYDIVE_GROUP_ID", fmt.Sprint(repo.group.ID))
	t.Setenv("KKAI_SKYDIVE_ACCOUNT_ID", "auto")

	group := repo.group
	member := service.Account{
		ID: 72, UpdatedAt: time.Now(), GroupIDs: []int64{group.ID},
		AccountGroups: []service.AccountGroup{{AccountID: 72, GroupID: group.ID, Group: &group}},
		Platform:      service.PlatformOpenAI, Type: service.AccountTypeOAuth, Status: service.StatusActive, Schedulable: true, Concurrency: 1,
		Credentials: map[string]any{"access_token": "fixture-only", "chatgpt_account_id": "workspace-current"},
		Extra:       map[string]any{"privacy_mode": service.PrivacyModeTrainingOff},
	}
	accounts := &skySnapshotPoolRepo{&openAIWSUsageHandlerAccountRepoStub{account: member}, member}
	cache := repository.NewSchedulerCache(client)
	bucket := service.SchedulerBucket{GroupID: group.ID, Platform: service.PlatformOpenAI, Mode: service.SchedulerModeSingle}
	token, err := cache.CaptureBucketWriteToken(ctx, bucket)
	require.NoError(t, err)
	stale := member
	stale.Extra = nil
	stale.Credentials = map[string]any{"access_token": "stale-fixture", "chatgpt_account_id": "workspace-stale"}
	require.NoError(t, cache.SetSnapshot(ctx, bucket, token, []service.Account{stale}))
	snapshot := service.NewSchedulerSnapshotService(cache, nil, accounts, nil, cfg)
	projected, _, err := snapshot.ListSchedulableAccounts(ctx, &group.ID, group.Platform, false)
	require.NoError(t, err)
	require.Len(t, projected, 1)
	require.False(t, projected[0].IsPrivacySet())
	require.Equal(t, "workspace-stale", projected[0].GetChatGPTAccountID())

	slots := repository.NewConcurrencyCache(client, 15, 900)
	concurrency := service.NewConcurrencyService(slots)
	keys := service.NewAPIKeyService(repo, nil, nil, nil, nil, nil, cfg)
	billing := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
	defer billing.Stop()
	limiter := service.NewRateLimitService(accounts, nil, cfg, nil, nil)
	limiter.SetSettingService(service.NewSettingService(&contentModerationHandlerSettingRepo{
		values: map[string]string{"openai_advanced_scheduler_enabled": "true"},
	}, cfg))
	upstream := &skySnapshotSignal{}
	gateway := service.NewOpenAIGatewayService(accounts, nil, nil, nil, nil, nil, nil, cfg,
		snapshot, concurrency, service.NewBillingService(cfg, nil), limiter, billing, upstream, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil)
	h := NewOpenAIGatewayHandler(gateway, concurrency, billing, keys, nil, nil, nil, nil, cfg)
	engine := gin.New()
	const path = "/backend-api/codex/skydive/lease"
	engine.POST(path, gin.HandlerFunc(middleware.NewAPIKeyAuthMiddleware(keys, nil, cfg)), h.SkydiveLease)
	signal := func(status int) {
		t.Helper()
		lease, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		const body = `{"model":"skydive","order_id":"%s","offer":{"session":{"type":"skydive"},"transport":{"type":"webrtc","sdp":"v=0"}}}`
		req := httptest.NewRequestWithContext(lease, http.MethodPost, path, strings.NewReader(fmt.Sprintf(body, uuid.NewString())))
		req.Header.Set("Authorization", "Bearer "+repo.apiKey.Key)
		req.Header.Set("Content-Type", "application/json")
		w := &skySnapshotWriter{httptest.NewRecorder(), cancel}
		engine.ServeHTTP(w, req)
		require.Equal(t, status, w.Code)
		if status == http.StatusOK {
			require.True(t, w.Flushed)
			require.Contains(t, w.Body.String(), "fixture-session")
		} else {
			require.Empty(t, w.Body.String())
		}
		require.Equal(t, []int64{member.ID}, upstream.ids)
		count, err := slots.GetAccountConcurrency(ctx, member.ID)
		require.NoError(t, err)
		require.Zero(t, count)
		count, err = slots.GetUserConcurrency(ctx, repo.apiKey.UserID)
		require.NoError(t, err)
		require.Zero(t, count)
	}
	signal(http.StatusOK)
	require.Equal(t, "workspace-current", upstream.workspace)
	accounts.account.Extra = map[string]any{"privacy_mode": service.PrivacyModeTrainingOff, "skydive_enabled": false}
	signal(http.StatusServiceUnavailable)
	accounts.account = member
	accounts.account.AccountGroups = nil
	signal(http.StatusServiceUnavailable)
}
