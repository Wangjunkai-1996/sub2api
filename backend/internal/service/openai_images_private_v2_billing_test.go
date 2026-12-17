package service

import (
	"context"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/stretchr/testify/require"
)

// Submit the same usage task twice, never the same image request. The repository
// stub models the duplicate reply. Check the real price, key and cache effects.
func checkPrivateImageBilling(t *testing.T, result *OpenAIForwardResult, count int) {
	t.Helper()
	const price = 0.01
	group := &Group{ID: 123, RateMultiplier: 1}
	usage := &openAIRecordUsageLogRepoStub{inserted: true}
	billing := &openAIRecordUsageBillingRepoStub{}
	users := &openAIRecordUsageUserRepoStub{}
	svc := newOpenAIRecordUsageServiceWithBillingRepoForTest(usage, billing, users, &openAIRecordUsageSubRepoStub{}, nil)
	svc.resolver = newOpenAIImageChannelPricingResolverForTest(t, group.ID, "gpt-image-2", price)
	writes := make(chan cacheWriteTask, 2)
	svc.billingCacheService = &BillingCacheService{cache: &billingCacheWorkerStub{}, cacheWriteChan: writes}
	input := &OpenAIRecordUsageInput{
		Result:  result,
		APIKey:  &APIKey{ID: 1001, GroupID: &group.ID, Group: group},
		User:    &User{ID: 2001},
		Account: &Account{ID: 3001, Type: AccountTypeAPIKey},
	}
	ctx := context.WithValue(t.Context(), ctxkey.RequestID, t.Name())
	cost := float64(count) * price
	require.NoError(t, svc.RecordUsage(ctx, input))
	require.Equal(t, 1, billing.calls)
	require.Equal(t, 1, usage.calls)
	require.Equal(t, count, usage.lastLog.ImageCount)
	require.Equal(t, cost, usage.lastLog.ActualCost)
	require.Equal(t, 1, len(writes))
	cmd := *billing.lastCmd
	require.Equal(t, "local:"+t.Name(), cmd.RequestID)
	require.Equal(t, count, cmd.ImageCount)
	require.Equal(t, cost, cmd.BalanceCost)
	require.NotEmpty(t, cmd.RequestFingerprint)

	billing.result = &UsageBillingApplyResult{Applied: false}
	usage.inserted = false
	require.NoError(t, svc.RecordUsage(ctx, input))
	require.Equal(t, 2, billing.calls)
	require.Equal(t, cmd, *billing.lastCmd)
	require.Equal(t, cmd.RequestID, usage.lastLog.RequestID)
	require.Zero(t, users.deductCalls)
	require.Len(t, writes, 1)
	require.Equal(t, cacheWriteTask{kind: cacheWriteDeductBalance, userID: input.User.ID, amount: cost}, <-writes)
}
