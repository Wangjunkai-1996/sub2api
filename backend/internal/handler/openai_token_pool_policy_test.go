//go:build unit

package handler

import (
	"context"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

type countPoolRepo struct {
	openAIImagesFailoverAccountRepo
}

func (r countPoolRepo) ListModelAvailabilityCandidates(_ context.Context, _ *int64, platforms []string, _ bool) ([]service.Account, error) {
	var candidates []service.Account
	for _, platform := range platforms {
		candidates = append(candidates, r.accountsForPlatform(platform)...)
	}
	return candidates, nil
}

func TestTokenCountPoolHonorsSelectedPlatform(t *testing.T) {
	for _, path := range []string{"/v1/responses/input_tokens", "/v1/messages/count_tokens"} {
		for _, tc := range []struct {
			name, source, platform, price string
			wantID                        int64
		}{
			{"requested", service.BillingModelSourceRequested, service.PlatformKimi, "my-model", 2},
			{"channel", service.BillingModelSourceChannelMapped, service.PlatformKimi, "kimi-k3", 2},
			{"upstream_allowed", service.BillingModelSourceUpstream, service.PlatformOpenAI, "gpt-5.4", 1},
			{"upstream_denied", service.BillingModelSourceUpstream, service.PlatformKimi, "kimi-k3", 2},
			{"upstream_all_denied", service.BillingModelSourceUpstream, service.PlatformOpenAI, "my-model", 0},
		} {
			t.Run(path+"/"+tc.name, func(t *testing.T) {
				group := &service.Group{ID: 41011, Platform: service.PlatformComposite, Status: service.StatusActive, Hydrated: true, AllowMessagesDispatch: true}
				channel := service.NewChannelService(&poolAttemptFakeChannelRepo{
					channels: []service.Channel{{ID: 1, Status: service.StatusActive, GroupIDs: []int64{group.ID}, RestrictModels: true, BillingModelSource: tc.source,
						ModelMapping: map[string]map[string]string{service.PlatformKimi: {"my-model": "kimi-k3"}},
						ModelPricing: []service.ChannelModelPricing{{Platform: tc.platform, Models: []string{tc.price}}}}},
					platforms: map[int64]string{group.ID: service.PlatformComposite},
				}, nil, nil, nil, nil)
				native := service.Account{ID: 1, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true, Concurrency: 1,
					AccountGroups: []service.AccountGroup{{AccountID: 1, GroupID: group.ID}},
					Credentials:   map[string]any{"api_key": "local", "model_mapping": map[string]any{"my-model": "gpt-5.4"}}}
				kimi := poolKimiAccount(2, group.ID, 100)
				if tc.source == service.BillingModelSourceUpstream {
					native.Extra = map[string]any{"openai_passthrough": true}
				}
				var acquired atomic.Int32
				cache := &concurrencyCacheMock{acquireAccountSlotFn: func(context.Context, int64, int, string) (bool, error) { acquired.Add(1); return true, nil }}
				concurrency := service.NewConcurrencyService(cache)
				cfg := &config.Config{RunMode: config.RunModeSimple}
				upstream := &inputTokensRecoveryUpstream{}
				gateway := service.NewOpenAIGatewayService(countPoolRepo{openAIImagesFailoverAccountRepo{accounts: []service.Account{native, *kimi}}}, nil, nil, nil, nil, nil, nil, cfg, nil, concurrency, nil, nil, nil, upstream, nil, nil, nil, nil, channel, nil, nil, nil)
				billing := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
				t.Cleanup(billing.Stop)
				h := NewOpenAIGatewayHandler(gateway, concurrency, billing, service.NewAPIKeyService(nil, nil, nil, nil, nil, nil, cfg), nil, nil, nil, nil, cfg)
				fixture := &compositePoolMessagesHarness{group: group}
				body := poolCountTokensBody()
				if path == "/v1/responses/input_tokens" {
					body = `{"model":"my-model","input":"hello"}`
				}
				c, rec := fixture.newRequest(t, path, body, service.PlatformOpenAI, service.PlatformKimi)
				if path == "/v1/responses/input_tokens" {
					h.ResponsesInputTokens(c)
				} else {
					h.CountTokens(c)
				}
				require.Equal(t, acquired.Load(), atomic.LoadInt32(&cache.releaseAccountCalled))
				if tc.wantID == 0 {
					require.Contains(t, []int{http.StatusNotFound, http.StatusServiceUnavailable}, rec.Code)
					require.Empty(t, upstream.accounts)
					return
				}
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
				require.Equal(t, tc.wantID, c.GetInt64(opsAccountIDKey))
				if tc.wantID == native.ID {
					require.Equal(t, []int64{native.ID}, upstream.accounts)
				} else {
					require.Empty(t, upstream.accounts)
				}
			})
		}
	}
}
