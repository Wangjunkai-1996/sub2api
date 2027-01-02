//go:build unit

package service

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type detachedImageUsageStore struct {
	ImageUsageRepository
	item ImageUsageIntent
}

func (s *detachedImageUsageStore) EnqueueImageUsage(ctx context.Context, item *ImageUsageIntent) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s.item = *item
	return 1, nil
}

func TestPrivateImageUsageDetachedQuote(t *testing.T) {
	for _, mode := range []string{"balance", "subscription", "rate_limit_only"} {
		t.Run(mode, func(t *testing.T) {
			svc := newOpenAIRecordUsageServiceForTest(nil, nil, nil, nil)
			repo := &detachedImageUsageStore{}
			svc.imageUsageRepo = repo
			price := 0.25
			group := &Group{ID: 1, ImagePrice1K: &price, RateMultiplier: 0.5}
			input := &OpenAIRecordUsageInput{
				Result: &OpenAIForwardResult{RequestID: "original", Model: "gpt-image-2", ImageEndpoint: true, ImageCount: 2, ImageSize: "1K"},
				APIKey: &APIKey{ID: 2, GroupID: &group.ID, Group: group},
				User:   &User{ID: 3}, Account: &Account{ID: 4, Type: AccountTypeAPIKey},
				PricingAt: time.Now(), RequestPayloadHash: HashUsageRequestPayload([]byte("test")),
			}
			switch mode {
			case "subscription":
				group.SubscriptionType = SubscriptionTypeSubscription
				input.Subscription = &UserSubscription{ID: 5}
			case "rate_limit_only":
				svc.cfg.RunMode = config.RunModeSimple
				svc.cfg.SimpleModeKeyRateLimitEnabled = true
				require.False(t, svc.RequireImageUsageIntent(input.APIKey))
				input.APIKey.RateLimit5h = 1
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			task, err := svc.PreparePrivateImageUsage(ctx, input)
			require.NoError(t, err)
			require.NotNil(t, task)
			price = 20
			group.RateMultiplier = 3
			require.NoError(t, repo.item.Validate())
			c := repo.item.Command
			require.Equal(t, 0.5, repo.item.Log.TotalCost)
			require.Equal(t, 0.25, repo.item.Log.ActualCost)
			switch mode {
			case "subscription":
				require.EqualValues(t, 5, *c.SubscriptionID)
				require.Equal(t, 0.25, c.SubscriptionCost)
				require.Zero(t, c.BalanceCost)
			case "rate_limit_only":
				require.Equal(t, 0.25, c.APIKeyRateLimitCost)
				require.Zero(t, c.BalanceCost+c.APIKeyQuotaCost+c.SubscriptionCost)
			default:
				require.Equal(t, 0.25, c.BalanceCost)
			}
		})
	}
}
