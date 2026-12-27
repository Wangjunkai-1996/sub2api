//go:build unit

package handler

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

type stickyPreserveAccountRepo struct {
	service.AccountRepository
	accounts []service.Account
}

func (r stickyPreserveAccountRepo) GetByID(_ context.Context, id int64) (*service.Account, error) {
	for i := range r.accounts {
		if r.accounts[i].ID == id {
			acc := r.accounts[i]
			return &acc, nil
		}
	}
	return nil, service.ErrAccountNotFound
}

func (r stickyPreserveAccountRepo) ListSchedulableByGroupIDAndPlatform(context.Context, int64, string) ([]service.Account, error) {
	return r.accounts, nil
}

type stickyPreserveGatewayCache struct {
	service.GatewayCache
	mu       sync.Mutex
	bindings map[string]int64
}

func (c *stickyPreserveGatewayCache) GetSessionAccountID(_ context.Context, _ int64, key string) (int64, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if id, ok := c.bindings[key]; ok {
		return id, nil
	}
	return 0, service.ErrStickySessionNotFound
}

func (c *stickyPreserveGatewayCache) SetSessionAccountID(_ context.Context, _ int64, key string, id int64, _ time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.bindings == nil {
		c.bindings = map[string]int64{}
	}
	c.bindings[key] = id
	return nil
}

func (c *stickyPreserveGatewayCache) RefreshSessionTTL(context.Context, int64, string, time.Duration) error {
	return nil
}

func (c *stickyPreserveGatewayCache) DeleteSessionAccountID(_ context.Context, _ int64, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.bindings, key)
	return nil
}

type stickyPreserveConcurrencyCache struct {
	fakeConcurrencyCache
	mu             sync.Mutex
	accountAcquire []bool
}

func (c *stickyPreserveConcurrencyCache) AcquireAccountSlot(context.Context, int64, int, string) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.accountAcquire) == 0 {
		return true, nil
	}
	ok := c.accountAcquire[0]
	c.accountAcquire = c.accountAcquire[1:]
	return ok, nil
}

func (c *stickyPreserveConcurrencyCache) GetAccountsLoadBatch(_ context.Context, accounts []service.AccountWithConcurrency) (map[int64]*service.AccountLoadInfo, error) {
	out := make(map[int64]*service.AccountLoadInfo, len(accounts))
	for _, acc := range accounts {
		out[acc.ID] = &service.AccountLoadInfo{AccountID: acc.ID, LoadRate: 100}
	}
	return out, nil
}

func TestAcquireResponsesAccountSlot_PreservesStickyBinding(t *testing.T) {
	gin.SetMode(gin.TestMode)
	groupID := int64(1)
	accounts := []service.Account{
		{
			ID:          1,
			Platform:    service.PlatformOpenAI,
			Type:        service.AccountTypeAPIKey,
			Status:      service.StatusActive,
			Schedulable: true,
			Concurrency: 2,
			Priority:    1,
			GroupIDs:    []int64{groupID},
			Credentials: map[string]any{"model_mapping": map[string]any{"big-model": "big-model"}},
		},
		{
			ID:          2,
			Platform:    service.PlatformOpenAI,
			Type:        service.AccountTypeAPIKey,
			Status:      service.StatusActive,
			Schedulable: true,
			Concurrency: 2,
			Priority:    9,
			GroupIDs:    []int64{groupID},
			Credentials: map[string]any{"model_mapping": map[string]any{"big-model": "big-model", "small-model": "small-model"}},
		},
	}

	for _, tc := range []struct {
		name           string
		acquireResults []bool
	}{
		{"fast acquire", []bool{true}},
		{"waited acquire", []bool{false, false, true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache := &stickyPreserveGatewayCache{bindings: map[string]int64{"openai:sess": 1}}
			concSvc := service.NewConcurrencyService(&stickyPreserveConcurrencyCache{accountAcquire: tc.acquireResults})
			cfg := &config.Config{RunMode: config.RunModeStandard}
			cfg.Gateway.Scheduling.LoadBatchEnabled = true
			cfg.Gateway.Scheduling.FallbackWaitTimeout = time.Second
			cfg.Gateway.Scheduling.FallbackMaxWaiting = 2

			gw := service.NewOpenAIGatewayService(
				stickyPreserveAccountRepo{accounts: accounts},
				nil, nil, nil, nil, nil,
				cache, cfg, nil, concSvc,
				nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
			)

			sel, err := gw.SelectAccountWithLoadAwareness(context.Background(), &groupID, "sess", "small-model", nil)
			require.NoError(t, err)
			require.Equal(t, int64(2), sel.Account.ID)
			require.NotNil(t, sel.WaitPlan)
			require.True(t, sel.PreserveStickyBinding())

			h := &OpenAIGatewayHandler{
				gatewayService:    gw,
				concurrencyHelper: NewConcurrencyHelper(concSvc, SSEPingFormatComment, 0),
			}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
			streamStarted := false

			release, res := h.acquireResponsesAccountSlot(c, &groupID, "sess", sel, false, &streamStarted, zap.NewNop())
			require.Equal(t, openAISlotAcquireOK, res)
			require.NotNil(t, release)
			release()
			require.Equal(t, int64(1), cache.bindings["openai:sess"])
		})
	}
}

func TestSelectAccountWithSchedulerForImages_QueuedAdmissionBindsFirstPassAccount(t *testing.T) {
	groupID := int64(93015)
	const sessionHash = "image-size-all-queued"
	first := service.Account{
		ID: 81171, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
		Status: service.StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{groupID},
	}
	second := first
	second.ID = 81172
	second.Extra = map[string]any{service.AccountExtraOpenAIImageSizeTiers: []string{"4K"}}
	cfg := &config.Config{RunMode: config.RunModeStandard}
	cfg.Gateway.Scheduling.LoadBatchEnabled = false
	cfg.Gateway.Scheduling.FallbackWaitTimeout = time.Second
	cfg.Gateway.Scheduling.FallbackMaxWaiting = 2
	cache := &stickyPreserveGatewayCache{}
	// Both image size passes and the handler's quick attempt are busy.
	slots := &helperConcurrencyCacheStub{accountSeq: []bool{false, false, false, true}}
	concurrency := service.NewConcurrencyService(slots)
	gw := service.NewOpenAIGatewayService(
		stickyPreserveAccountRepo{accounts: []service.Account{first, second}},
		nil, nil, nil, nil, nil, cache, cfg, nil, concurrency,
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	h := &OpenAIGatewayHandler{gatewayService: gw, concurrencyHelper: NewConcurrencyHelper(concurrency, SSEPingFormatNone, 0)}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/images/generations", nil)
	ctx := service.WithOpenAIImageSizeRouting(service.WithOpenAIImagesEndpoint(service.WithOpenAIImageGenerationIntent(c.Request.Context())), "")
	c.Request = c.Request.WithContext(ctx)
	selection, _, err := gw.SelectAccountWithSchedulerForImages(ctx, &groupID, sessionHash, "gpt-image-2", nil, service.OpenAIImagesCapabilityNative)
	require.NoError(t, err)
	require.NotNil(t, selection.WaitPlan)
	require.Equal(t, first.ID, selection.WaitPlan.AccountID)
	require.NotContains(t, cache.bindings, "openai:"+sessionHash)

	streamStarted := false
	release, result := h.acquireOpenAIAccountSlot(c, &groupID, sessionHash, selection, false, &streamStarted, zap.NewNop(), nil)
	require.Equal(t, openAISlotAcquireOK, result)
	require.NotNil(t, release)
	release()
	require.Equal(t, 1, slots.accountWaitReleases)
	require.Equal(t, 1, slots.accountReleaseCalls)
	require.Equal(t, first.ID, cache.bindings["openai:"+sessionHash])
}
