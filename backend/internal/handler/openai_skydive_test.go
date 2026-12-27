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

type skyRateLimitedUpstream struct {
	service.HTTPUpstream
	calls   int
	payload string
}

func (s *skyRateLimitedUpstream) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	s.calls++
	b, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	s.payload = string(b)
	if s.calls == 1 {
		return &http.Response{StatusCode: 429, Header: http.Header{"Retry-After": {"30"}}, Body: io.NopCloser(strings.NewReader(`{"error":{"message":"private reason"}}`))}, nil
	}
	return &http.Response{StatusCode: 201, Body: io.NopCloser(strings.NewReader(`{"session":{"id":"fixture-session"},"transport":{"type":"webrtc","sdp":"v=0"}}`))}, nil
}

// Exercise the shared Redis admission scripts with a controlled clock. Neither
// the read-only readiness check nor a racing lease may send a second offer.
func TestSkydiveOAuthCooldown(t *testing.T) {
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
	upstream := &skyRateLimitedUpstream{}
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
	orderID := uuid.NewString()
	w := send(fmt.Sprintf(body, orderID))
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
	// Shared non-media traffic can probe at 10 s. Skydive must wait all 30 s.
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
