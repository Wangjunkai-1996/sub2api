package service

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type plusAffinityTestCache struct {
	schedulerTestGatewayCache
	prefs   OpenAIPlusAffinity
	loadErr error
	loaded  []int64
	paused  []int64
	writes  []int64
}

func (c *plusAffinityTestCache) LoadOpenAIPlusAffinity(_ context.Context, _ int64, _ string, ids []int64) (OpenAIPlusAffinity, error) {
	c.loaded = ids
	return c.prefs, c.loadErr
}
func (c *plusAffinityTestCache) RememberOpenAIPlusAccount(_ context.Context, _ string, id int64) error {
	c.writes = append(c.writes, id)
	return nil
}
func (c *plusAffinityTestCache) PauseOpenAIPlusProtection(_ context.Context, groupID int64) error {
	c.paused = append(c.paused, groupID)
	return nil
}

func TestOpenAIPlusAffinitySubscriptionPriority(t *testing.T) {
	t.Cleanup(resetOpenAIAdvancedSchedulerSettingCacheForTest)
	group := int64(120)
	key := &APIKey{ID: 9, GroupID: &group}
	ctx := WithOpenAIPlusSession(context.Background(), key, "gpt-5.1", "turns")
	plus := Account{ID: 1, Type: AccountTypeOAuth, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true, Concurrency: 1, GroupIDs: []int64{group}, Credentials: map[string]any{"plan_type": "plus"}}
	accounts := []Account{plus, plus, plus, plus}
	accounts[1].ID, accounts[1].Priority = 2, 10
	accounts[2].ID, accounts[2].Priority = 3, 20
	accounts[3].ID, accounts[3].Type = 4, AccountTypeAPIKey
	cache := &plusAffinityTestCache{}
	slots := schedulerTestConcurrencyCache{acquireResults: map[int64]bool{}}
	svc := &OpenAIGatewayService{
		cfg:                newSchedulerTestSubscriptionPriorityConfig(), // Top-K=1
		accountRepo:        schedulerTestOpenAIAccountRepo{accounts: accounts},
		rateLimitService:   newOpenAIAdvancedSchedulerRateLimitService("true", "true", "true"),
		concurrencyService: NewConcurrencyService(slots), cache: cache,
	}
	pick := func(ctx context.Context, want int64, excluded map[int64]struct{}) {
		t.Helper()
		sel, d, err := svc.SelectAccountWithScheduler(ctx, &group, "", "session", "gpt-5.1", excluded, OpenAIUpstreamTransportAny, false)
		require.NoError(t, err)
		require.NotNil(t, sel)
		require.True(t, sel.Acquired)
		require.Nil(t, sel.WaitPlan)
		require.Equal(t, want, sel.Account.ID)
		sel.ReleaseFunc()
		svc.RecordOpenAIPlusTurn(ctx, d, sel.Account, &OpenAIForwardResult{}, nil)
	}
	// An unrelated chat cannot take 1 when 2 is free, even outside Top-K.
	cache.prefs.Protected = map[int64]bool{1: true}
	pick(ctx, 2, nil)
	require.ElementsMatch(t, []int64{1, 2, 3}, cache.loaded)
	cache.prefs.Recent = []int64{3, 2, 1}
	pick(ctx, 3, nil)
	pick(ctx, 2, map[int64]struct{}{3: {}})
	reset := time.Now().Add(time.Hour)
	accounts[2].RateLimitResetAt = &reset
	pick(ctx, 2, nil)
	// No queue or API-key spill while a protected subscription is available.
	slots.acquireResults[2] = false
	pick(ctx, 1, nil)
	require.Empty(t, cache.paused)
	slots.acquireResults[1] = false
	pick(ctx, 4, nil)
	require.Equal(t, []int64{group}, cache.paused)
	require.Equal(t, []int64{2, 3, 2, 2, 1}, cache.writes)
	// A cached API-key selection must not take priority on recovery.
	slots.acquireResults[2] = true
	pick(ctx, 2, nil)
	slots.acquireResults[1] = true
	cache.loadErr = errors.New("cache offline")
	pick(ctx, 1, nil)
	cache.loaded = nil
	pick(context.Background(), 1, nil)
	require.Nil(t, cache.loaded)
}

func TestOpenAIPlusAffinitySuccessOnly(t *testing.T) {
	ctx := context.Background()
	cache := &plusAffinityTestCache{}
	svc := &OpenAIGatewayService{cache: cache}
	a := &Account{ID: 10, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Concurrency: 1, Credentials: map[string]any{"plan_type": "plus"}}
	d := OpenAIAccountScheduleDecision{SelectedAccountID: a.ID, plusSession: "test"}
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	result := &OpenAIForwardResult{}
	svc.RecordOpenAIPlusTurn(cancelled, d, a, result, nil)
	svc.RecordOpenAIPlusTurn(ctx, d, a, result, errors.New("failover"))
	svc.RecordOpenAIPlusTurn(ctx, d, a, nil, nil)
	svc.RecordOpenAIPlusTurn(ctx, d, a, &OpenAIForwardResult{ClientDisconnect: true}, nil)
	svc.RecordOpenAIPlusTurn(ctx, d, a, &OpenAIForwardResult{OpenAIWSMode: true, UpstreamTerminalEvent: "response.failed"}, nil)
	svc.RecordOpenAIPlusTurn(ctx, d, a, &OpenAIForwardResult{ImageCount: 1}, nil)
	a.Concurrency = 2
	svc.RecordOpenAIPlusTurn(ctx, d, a, result, nil)
	a.Concurrency = 1
	a.Credentials["plan_type"] = "team"
	svc.RecordOpenAIPlusTurn(ctx, d, a, result, nil)
	require.Empty(t, cache.writes)
	a.Credentials["plan_type"] = "plus"
	svc.RecordOpenAIPlusTurn(ctx, d, a, result, nil)
	require.Equal(t, []int64{10}, cache.writes)
}

func TestOpenAIPlusAffinityIsolation(t *testing.T) {
	session := func(group, id int64, model, seed string) string {
		ctx := WithOpenAIPlusSession(context.Background(), &APIKey{GroupID: &group, ID: id}, model, seed)
		return ctx.Value(openAIPlusSessionKey{}).(string)
	}
	base := session(1, 2, "gpt", "chat")
	require.NotEmpty(t, base)
	require.NotEqual(t, base, session(2, 2, "gpt", "chat"))
	require.NotEqual(t, base, session(1, 3, "gpt", "chat"))
	require.NotEqual(t, base, session(1, 2, "other", "chat"))
	require.NotEqual(t, base, session(1, 2, "gpt", "other"))
	require.Empty(t, session(1, 2, "gpt", ""))
}

func TestOpenAIPlusAffinityEgressRace(t *testing.T) {
	t.Cleanup(resetOpenAIAdvancedSchedulerSettingCacheForTest)
	group := int64(507)
	var accounts []Account
	for _, id := range []int64{1, 2, 3} {
		a := openAISchedulerEgressOverflowAccount(id, group)
		a.Concurrency = 1
		a.Credentials = map[string]any{"plan_type": "plus"}
		accounts = append(accounts, a)
	}
	// 1 is protected, 2 wins Top-K but fills before admission. Try the
	// unprotected overflow 3 first, then borrow 1 if both slots filled.
	for _, available := range []int64{3, 1} {
		var tried []int64
		svc, leases := newOpenAISchedulerEgressOverflowService(t, accounts, 1, func(_ context.Context, r AccountEgressCacheAcquireRequest, _ int) (AccountEgressAcquireResult, error) {
			tried = append(tried, r.Config.AccountID)
			if r.Config.AccountID != available {
				return AccountEgressAcquireResult{Status: AccountEgressStatusFull, LeaseID: r.LeaseID}, nil
			}
			c := r.Config.Candidates[0]
			return AccountEgressAcquireResult{
				Status: AccountEgressStatusAcquired, LeaseID: r.LeaseID, BindingID: c.BindingID,
				RouteID: c.RouteID, IdentityID: c.IdentityID, EffectiveCapacity: r.Config.EffectiveCapacity(),
				ConfigVersion: r.Config.Version, AuthorityRevision: r.Config.AuthorityRevision,
			}, nil
		})
		svc.cache = &plusAffinityTestCache{prefs: OpenAIPlusAffinity{Protected: map[int64]bool{1: true}}}
		svc.rateLimitService = newOpenAIAdvancedSchedulerRateLimitService("true", "true", "true")
		ctx := WithOpenAIPlusSession(context.Background(), &APIKey{ID: 1, GroupID: &group}, "gpt-5.1", "new")
		sel, _, err := svc.SelectAccountWithScheduler(ctx, &group, "", "new", "gpt-5.1", nil, OpenAIUpstreamTransportAny, false)
		require.NoError(t, err)
		require.NotNil(t, sel)
		require.True(t, sel.Acquired)
		require.Equal(t, available, sel.Account.ID)
		sel.ReleaseFunc()
		want := []int64{2, 3}
		if available == 1 {
			want = append(want, 1)
		}
		require.Equal(t, want, tried)
		_, _, releases, _ := leases.counts()
		require.Equal(t, 1, releases)
	}
}
