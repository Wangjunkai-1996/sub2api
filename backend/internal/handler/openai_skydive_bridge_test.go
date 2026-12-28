package handler

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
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

// Child of the NewAPI integration test. Only connects to an in-process test
// server on loopback, using the httptest trust root and synthetic credentials.
type skyHTTP struct {
	service.HTTPUpstream
	client           *http.Client
	target           string
	token, workspace string
	calls            atomic.Int32
}

func (s *skyHTTP) Do(r *http.Request, proxy string, id int64, limit int) (*http.Response, error) {
	if id != 72 || limit != 1 || proxy != "" || r.Method != http.MethodPost || s.calls.Add(1) != 1 {
		return nil, fmt.Errorf("unexpected dispatch")
	}
	if s.token != "" {
		if r.URL.String() != "https://chatgpt.com/realtime/sd" || r.Header.Get("Authorization") != "Bearer "+s.token ||
			r.Header.Get("ChatGPT-Account-ID") != s.workspace || !service.HTTPUpstreamRedirectsDisabled(r.Context()) {
			return nil, fmt.Errorf("unexpected subscription request")
		}
	} else if r.URL.String() != s.target+"/realtime/sd" || r.Header.Get("Authorization") != "Bearer fixture-upstream" {
		return nil, fmt.Errorf("unexpected upstream")
	}
	// Never dispatch the original request. Only the offer crosses the loopback
	// boundary, using the test server's own fixture authentication.
	local, err := http.NewRequestWithContext(r.Context(), http.MethodPost, s.target+"/realtime/sd", r.Body)
	if err != nil {
		return nil, err
	}
	local.ContentLength = r.ContentLength
	local.Header.Set("Content-Type", "application/json")
	local.Header.Set("Authorization", "Bearer fixture-upstream")
	return s.client.Do(local)
}

type skyBridgeCache interface {
	service.ConcurrencyCache
	service.OpenAI429RecoveryCache
	GetSkydiveRetryAfter(context.Context, int64) (time.Duration, error)
	RecordSkydiveRetryAfter(context.Context, int64, time.Duration) error
}

type skyBridgeSlots struct {
	skyBridgeCache
	userID                                         int64
	users, accounts, userReleases, accountReleases atomic.Int32
}

func (s *skyBridgeSlots) AcquireUserSlot(ctx context.Context, id int64, limit int, request string) (bool, error) {
	if id != s.userID || limit != 1 {
		return false, fmt.Errorf("unexpected user")
	}
	ok, err := s.skyBridgeCache.AcquireUserSlot(ctx, id, limit, request)
	if ok {
		s.users.Add(1)
	}
	return ok, err
}

func (s *skyBridgeSlots) ReleaseUserSlot(ctx context.Context, id int64, request string) error {
	if err := s.skyBridgeCache.ReleaseUserSlot(ctx, id, request); err != nil {
		return err
	}
	s.userReleases.Add(1)
	return nil
}

func (s *skyBridgeSlots) AcquireAccountSlot(ctx context.Context, id int64, limit int, request string) (bool, error) {
	if id != 72 || limit != 1 {
		return false, fmt.Errorf("unexpected account")
	}
	ok, err := s.skyBridgeCache.AcquireAccountSlot(ctx, id, limit, request)
	if ok {
		s.accounts.Add(1)
	}
	return ok, err
}

func (s *skyBridgeSlots) ReleaseAccountSlot(ctx context.Context, id int64, request string) error {
	if err := s.skyBridgeCache.ReleaseAccountSlot(ctx, id, request); err != nil {
		return err
	}
	s.accountReleases.Add(1)
	return nil
}

type skyKeys struct{ *wsGroupPricingAPIKeyRepoStub }

func (skyKeys) UpdateLastUsed(context.Context, int64, time.Time) error { return nil }

func TestSkydiveBridgeFixture(t *testing.T) {
	base := os.Getenv("SKY_TEST_UPSTREAM")
	if base == "" {
		t.Skip("launched by TestSkydiveGateways only")
	}
	u, e := url.Parse(base)
	require.NoError(t, e)
	require.True(t, u.Scheme == "https" && u.Hostname() == "127.0.0.1" && u.Port() != "" && u.User == nil && u.Path == "/v1" && u.RawQuery == "" && u.Fragment == "")
	require.Equal(t, "https://127.0.0.1:"+u.Port()+"/v1", base)
	gin.SetMode(gin.TestMode)
	cfg := &config.Config{RunMode: config.RunModeStandard}
	repo := skyKeys{newWSGroupPricingAPIKeyRepoStub(1)}
	repo.apiKey.Key = "fake-internal"
	repo.apiKey.User.Balance = 100
	skydiveHandlerGroup(&repo.group)
	repo.apiKey.User.AllowedGroups = []int64{repo.group.ID}
	t.Setenv("KKAI_SKYDIVE_INTERNAL_KEY_ID", fmt.Sprint(repo.apiKey.ID))
	t.Setenv("KKAI_SKYDIVE_GROUP_ID", fmt.Sprint(repo.group.ID))
	t.Setenv("KKAI_SKYDIVE_ACCOUNT_ID", "72")
	keys := service.NewAPIKeyService(repo, nil, nil, nil, nil, nil, cfg)
	billing := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
	defer billing.Stop()
	server := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	shared, ok := repository.NewConcurrencyCache(client, 15, 900).(skyBridgeCache)
	require.True(t, ok)
	slots := &skyBridgeSlots{skyBridgeCache: shared, userID: repo.apiKey.UserID}
	concurrency := service.NewConcurrencyService(slots)
	account := service.Account{ID: 72, AccountGroups: []service.AccountGroup{{AccountID: 72, GroupID: repo.group.ID, Group: &repo.group}}, GroupIDs: []int64{repo.group.ID}, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true, Concurrency: 1,
		Credentials: map[string]any{"base_url": base, "api_key": "fixture-upstream"}, Extra: map[string]any{"skydive_enabled": true}}
	upstream := &skyHTTP{target: base}
	oauth := os.Getenv("SKY_TEST_OAUTH") == "1"
	if oauth {
		upstream.token, upstream.workspace = uuid.NewString(), uuid.NewString()
		account.Type = service.AccountTypeOAuth
		account.Credentials = map[string]any{"access_token": upstream.token, "chatgpt_account_id": upstream.workspace}
	}
	accountRepo := &openAIWSUsageHandlerAccountRepoStub{account: account}
	var rateLimit *service.RateLimitService
	if oauth {
		rateLimit = service.NewRateLimitService(accountRepo, nil, cfg, nil, nil)
	}
	gateway := service.NewOpenAIGatewayService(accountRepo, nil, nil, nil, nil, nil, nil, cfg,
		nil, concurrency, service.NewBillingService(cfg, nil), rateLimit, billing, upstream, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil)
	h := NewOpenAIGatewayHandler(gateway, concurrency, billing, keys, nil, nil, nil, nil, cfg)
	engine := gin.New()
	core, logs := observer.New(zap.InfoLevel)
	auditLogger := zap.New(core)
	engine.Use(func(c *gin.Context) {
		c.Request = c.Request.WithContext(logger.IntoContext(c.Request.Context(), auditLogger))
		c.Next()
	})
	engine.POST("/backend-api/codex/skydive/lease", gin.HandlerFunc(middleware.NewAPIKeyAuthMiddleware(keys, nil, cfg)), h.SkydiveLease)
	test := httptest.NewTLSServer(engine)
	defer test.Close()
	upstream.client = test.Client()
	upstream.client.Transport.(*http.Transport).Proxy = nil
	upstream.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	ready := os.NewFile(3, "fixture-listener")
	_, e = fmt.Fprintln(ready, test.URL)
	require.NoError(t, e)
	ready.Close()
	var b [1]byte
	_, _ = os.Stdin.Read(b[:])
	test.Close()
	require.Positive(t, repo.lookupCount())
	entries := logs.FilterMessage("skydive.lease.closed").All()
	require.Len(t, entries, 1)
	fields := entries[0].ContextMap()
	// Re-check the real handler after draining the lease. A probe cannot
	// acquire another slot, send a second signaling request or issue a lease.
	req := httptest.NewRequest(http.MethodPost, "/backend-api/codex/skydive/lease", strings.NewReader(`{"model":"skydive","probe":true}`))
	req.Header.Set("Authorization", "Bearer "+repo.apiKey.Key)
	req.Header.Set("Content-Type", "application/json")
	probe := httptest.NewRecorder()
	engine.ServeHTTP(probe, req)
	require.Empty(t, probe.Header().Get("X-KKAI-Lease-Ref"))
	if oauth && fields["upstream_status"] == int64(http.StatusTooManyRequests) {
		require.Equal(t, 429, probe.Code)
		require.NotEmpty(t, probe.Header().Get("Retry-After"))
	} else {
		require.Equal(t, 204, probe.Code)
		require.Equal(t, "lease-v2", probe.Header().Get("X-KKAI-Skydive"))
	}
	require.EqualValues(t, 1, upstream.calls.Load(), "single upstream attempt")
	require.EqualValues(t, 1, slots.users.Load(), "user slot")
	require.EqualValues(t, 1, slots.accounts.Load(), "account slot")
	require.EqualValues(t, 1, slots.userReleases.Load(), "user slot released once")
	require.EqualValues(t, 1, slots.accountReleases.Load(), "account slot released once")
	users, err := slots.GetUserConcurrency(t.Context(), repo.apiKey.UserID)
	require.NoError(t, err)
	require.Zero(t, users)
	accounts, err := slots.GetAccountConcurrency(t.Context(), account.ID)
	require.NoError(t, err)
	require.Zero(t, accounts)
	audit := map[string]any{
		"auth_type":         account.Type,
		"upstream_calls":    upstream.calls.Load(),
		"post_probe_status": probe.Code,
		"user_releases":     slots.userReleases.Load(),
		"account_releases":  slots.accountReleases.Load(),
	}
	for _, key := range []string{"order_ref", "lease_ref", "provider_session_ref", "lease_ms", "provider_usage", "http_status", "upstream_status"} {
		require.Contains(t, fields, key)
		audit[key] = fields[key]
	}
	data, err := json.Marshal(audit)
	require.NoError(t, err)
	fmt.Printf("SKY_AUDIT %s\n", data)
	fmt.Println("PASS Sub2API authentication, admission, dispatch, release")
}
