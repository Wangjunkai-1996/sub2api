//go:build unit

package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestCandyPendingReviewsDoNotStarveEligibleSubscriptions(t *testing.T) {
	resetOpenAIAdvancedSchedulerSettingCacheForTest()
	t.Cleanup(resetOpenAIAdvancedSchedulerSettingCacheForTest)
	ctx := t.Context()
	checks, _, _, _ := candyPlusFixture(t)
	group := int64(13)
	const held = openAIAccountSelectionProbeLimit + 1
	const available = 58
	var accounts []Account
	for id := int64(1); id <= held+available; id++ {
		a := openAISchedulerEgressOverflowAccount(id, group)
		a.Concurrency = 1
		a.Priority = 100
		a.Credentials = map[string]any{"plan_type": "plus"}
		if id <= held {
			a.Priority = 1
			checks.openaiGatewayService.scheduleCandyReview(&a, time.Now(), true)
		}
		accounts = append(accounts, a)
	}
	accounts = append(accounts, Account{
		ID: 1000, GroupIDs: []int64{group}, Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
		Concurrency: 1000, Status: StatusActive, Schedulable: true, Priority: 1,
	})
	var tried []int64
	g, _ := newOpenAISchedulerEgressOverflowService(t, accounts, 7, func(_ context.Context, r AccountEgressCacheAcquireRequest, _ int) (AccountEgressAcquireResult, error) {
		tried = append(tried, r.Config.AccountID)
		c := r.Config.Candidates[0]
		return AccountEgressAcquireResult{
			Status: AccountEgressStatusAcquired, BindingID: c.BindingID,
			RouteID: c.RouteID, IdentityID: c.IdentityID, LeaseID: r.LeaseID,
			EffectiveCapacity: r.Config.EffectiveCapacity(), ConfigVersion: r.Config.Version,
			AuthorityRevision: r.Config.AuthorityRevision,
		}, nil
	})
	g.concurrencyService.cache.(*egressAffinityConcurrencyCache).ConcurrencyCache = schedulerTestConcurrencyCache{}
	g.candyChecks.Store(checks)
	g.rateLimitService = newOpenAIAdvancedSchedulerRateLimitService("true", "true", "true")
	g.rateLimitService.settingService.settingRepo.(*openAIAdvancedSchedulerSettingRepoStub).values[SettingKeyOpenAIAdvancedSchedulerWeightPriority] = "1000"
	sel, _, err := g.SelectAccountWithScheduler(ctx, &group, "", "", candyModel, nil, OpenAIUpstreamTransportAny, false)
	require.NoError(t, err)
	require.NotNil(t, sel)
	if sel.ReleaseFunc != nil {
		defer sel.ReleaseFunc()
	}
	require.Equal(t, AccountTypeOAuth, sel.Account.Type)
	require.Greater(t, sel.Account.ID, int64(held))
	require.True(t, sel.Acquired)
	require.Len(t, tried, 1)
}

func TestCandyReviewPrefilterPreservesAdmission(t *testing.T) {
	checks, a, _, _ := candyPlusFixture(t)
	g, ctx := checks.openaiGatewayService, t.Context()
	var accounts []*Account
	for id := int64(1); id <= openAIAccountSelectionProbeLimit+1; id++ {
		b := *a
		b.ID = id
		accounts = append(accounts, &b)
	}
	g.scheduleCandyReview(a, time.Now(), true)
	require.Len(t, g.filterPendingCandyReviews(ctx, accounts), len(accounts), "requests outside candy policy are unaffected")
	ctx = context.WithValue(ctx, candyReviewContextKey{}, int64(13))
	p := defaultCandySettings()
	p.Enabled = false
	require.NoError(t, checks.syncCandyAdmission(ctx, p))
	require.Len(t, g.filterPendingCandyReviews(ctx, accounts), len(accounts))
	p.Enabled = true
	require.NoError(t, checks.syncCandyAdmission(ctx, p))
	kept := g.filterPendingCandyReviews(ctx, accounts)
	require.Len(t, kept, openAIAccountSelectionProbeLimit)
	require.EqualValues(t, 2, kept[0].ID)
	g.scheduleCandyReview(kept[0], time.Now(), true)
	sel := &AccountSelectionResult{Account: kept[0], Acquired: true}
	var cooldown *OpenAI429CooldownError
	require.ErrorAs(t, g.AdmitOpenAI429Selection(ctx, sel), &cooldown)
}
