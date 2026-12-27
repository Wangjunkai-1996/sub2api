package handler

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// Child of the NewAPI integration test. Only connects to an in-process test
// server on loopback, using the httptest trust root and synthetic credentials.
type skyHTTP struct {
	service.HTTPUpstream
	client *http.Client
	target string
}

func (s skyHTTP) Do(r *http.Request, proxy string, id int64, limit int) (*http.Response, error) {
	if id != 72 || limit != 1 || proxy != "" || r.URL.String() != s.target+"/realtime/sd" || r.Header.Get("Authorization") != "Bearer fixture-upstream" {
		return nil, fmt.Errorf("unexpected upstream")
	}
	return s.client.Do(r)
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
	gin.SetMode(gin.TestMode)
	cfg := &config.Config{RunMode: config.RunModeStandard}
	repo := skyKeys{newWSGroupPricingAPIKeyRepoStub(1)}
	repo.apiKey.Key = "fake-internal"
	repo.apiKey.User.Balance = 100
	repo.group.AllowLive = true
	t.Setenv("KKAI_SKYDIVE_INTERNAL_KEY_ID", fmt.Sprint(repo.apiKey.ID))
	keys := service.NewAPIKeyService(repo, nil, nil, nil, nil, nil, cfg)
	billing := service.NewBillingCacheService(newHandlerInflightCache(100), nil, nil, nil, nil, nil, cfg, nil)
	defer billing.Stop()
	var users, accounts atomic.Int32
	slots := &concurrencyCacheMock{
		acquireUserSlotFn: func(ctx context.Context, id int64, limit int, r string) (bool, error) {
			return id == repo.apiKey.UserID && limit == 1 && users.Add(1) == 1, nil
		},
		acquireAccountSlotFn: func(ctx context.Context, id int64, limit int, r string) (bool, error) {
			return id == 72 && limit == 1 && accounts.Add(1) == 1, nil
		},
	}
	concurrency := service.NewConcurrencyService(slots)
	account := service.Account{ID: 72, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true, Concurrency: 1,
		Credentials: map[string]any{"base_url": base, "api_key": "fixture-upstream"}, Extra: map[string]any{"skydive_enabled": true}}
	upstream := &skyHTTP{target: base}
	gateway := service.NewOpenAIGatewayService(&openAIWSUsageHandlerAccountRepoStub{account: account}, nil, nil, nil, nil, nil, nil, cfg,
		nil, concurrency, service.NewBillingService(cfg, nil), nil, billing, upstream, &service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil)
	h := NewOpenAIGatewayHandler(gateway, concurrency, billing, keys, nil, nil, nil, nil, cfg)
	engine := gin.New()
	engine.POST("/backend-api/codex/skydive/lease", gin.HandlerFunc(middleware.NewAPIKeyAuthMiddleware(keys, nil, cfg)), h.SkydiveLease)
	test := httptest.NewTLSServer(engine)
	defer test.Close()
	upstream.client = test.Client()
	upstream.client.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	ready := os.NewFile(3, "fixture-listener")
	_, e = fmt.Fprintln(ready, test.URL)
	require.NoError(t, e)
	ready.Close()
	var b [1]byte
	_, _ = os.Stdin.Read(b[:])
	test.Close()
	require.Positive(t, repo.lookupCount())
	require.EqualValues(t, 1, users.Load(), "user slot")
	require.EqualValues(t, 1, accounts.Load(), "account slot")
	require.EqualValues(t, 1, atomic.LoadInt32(&slots.releaseUserCalled), "user slot released once")
	require.EqualValues(t, 1, atomic.LoadInt32(&slots.releaseAccountCalled), "account slot released once")
	fmt.Println("PASS Sub2API authentication, admission, dispatch, release")
}
