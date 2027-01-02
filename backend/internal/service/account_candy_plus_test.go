//go:build unit

package service

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

type candyPlusSlots struct {
	stubConcurrencyCacheForTest
	max []int
}

func (c *candyPlusSlots) AcquireAccountSlot(_ context.Context, _ int64, limit int, _ string) (bool, error) {
	c.max = append(c.max, limit)
	return c.acquireResult, nil
}

func candyPlusFixture(t *testing.T, answers ...string) (*AccountTestService, *Account, *queuedHTTPUpstream, *candyPlusSlots) {
	t.Helper()
	s, a, up := candyReviewFixture(t, answers...)
	a.Credentials["plan_type"] = "Plus"
	require.NoError(t, s.syncCandyAdmission(t.Context(), defaultCandySettings()))
	cache := &candyPlusSlots{}
	s.openaiGatewayService.concurrencyService = NewConcurrencyService(cache)
	return s, a, up, cache
}

func TestCandyPlusBusyReservesOneSlot(t *testing.T) {
	s, a, up, cache := candyPlusFixture(t, "21")
	ctx, g, r := t.Context(), s.openaiGatewayService, s.candyRedis
	p := defaultCandySettings()
	runDueReview(t, s, p)
	require.Empty(t, up.requests)
	require.Empty(t, cache.releasedAccountIDs)
	st, err := s.candyState(ctx, a.ID)
	require.NoError(t, err)
	require.Zero(t, st.Wrong)
	require.Zero(t, st.Failures)
	require.InDelta(t, time.Now().Unix()+3, st.NextAt, 1)
	require.EqualValues(t, st.NextAt, r.ZScore(ctx, candyPlusTurns, "1").Val())
	require.Positive(t, r.TTL(ctx, candyKey("turn", 1)).Val())
	require.LessOrEqual(t, r.TTL(ctx, candyKey("turn", 1)).Val(), 15*time.Second)
	require.Error(t, g.checkCandyReview(ctx, a))
	require.Zero(t, r.ZCard(ctx, candyReviews).Val())
	queued := &AccountSelectionResult{Account: a, Acquired: true, candyReviewRequired: true}
	require.Error(t, g.AdmitOpenAI429Selection(ctx, queued))
	// Simulate the existing stream finishing. Real slot admission remains mandatory.
	cache.acquireResult = true
	for _, key := range []string{candyPlusTurns, candyDue} {
		require.NoError(t, r.ZAdd(ctx, key, redis.Z{Member: 1, Score: 1}).Err())
	}
	s.tickCandyReviews(time.Now())
	require.Len(t, up.requests, 1)
	require.Equal(t, []int{1, 1}, cache.max)
	require.Equal(t, []int64{1}, cache.releasedAccountIDs)
	require.NoError(t, g.checkCandyReview(ctx, a))
	require.Zero(t, r.ZCard(ctx, candyPlusTurns).Val())
	require.Zero(t, r.Exists(ctx, candyKey("turn", 1)).Val())
}

func TestCandyPlusFirstWrongHoldsUntilConfirmed(t *testing.T) {
	for _, wrong := range []string{"31", "29", "not an integer"} {
		t.Run(wrong, func(t *testing.T) {
			s, a, up, cache := candyPlusFixture(t, wrong, "21", "21", "21")
			ctx, g := t.Context(), s.openaiGatewayService
			cache.acquireResult = true
			p := defaultCandySettings()
			runDueReview(t, s, p)
			require.Error(t, g.checkCandyGroupReview(ctx, a, 12))
			require.NoError(t, g.checkCandyGroupReview(ctx, a, 13))
			require.Zero(t, s.candyRedis.ZCard(ctx, candyReviews).Val())
			if wrong == "29" {
				require.Equal(t, [][]int64{{13}}, s.accountRepo.(*candyRepo).assignments)
				// The degraded backoff checks the state, not just the queue.
				// Prove it cannot be bypassed before simulating its deadline.
				runDueReview(t, s, p)
				require.Len(t, up.requests, 1)
				st, err := s.candyState(ctx, 1)
				require.NoError(t, err)
				st.NextAt = time.Now().Unix() - 1
				data, err := json.Marshal(st)
				require.NoError(t, err)
				require.NoError(t, s.candyRedis.Set(ctx, candyKey("state", 1), data, candyLifetime).Err())
			} else {
				require.Empty(t, s.accountRepo.(*candyRepo).assignments)
			}
			cache.acquireResult = false
			runDueReview(t, s, p)
			st, err := s.candyState(ctx, 1)
			require.NoError(t, err)
			require.Equal(t, 1, st.Wrong)
			require.NotZero(t, st.PlusHeldAt)
			require.EqualValues(t, st.NextAt, s.candyRedis.ZScore(ctx, candyPlusTurns, "1").Val())
			if wrong == "29" {
				st.NextAt = time.Now().Unix() - 1
				data, err := json.Marshal(st)
				require.NoError(t, err)
				require.NoError(t, s.candyRedis.Set(ctx, candyKey("state", 1), data, candyLifetime).Err())
			}
			cache.acquireResult = true
			for i := 1; i <= 3; i++ {
				runDueReview(t, s, p)
				require.Len(t, up.requests, i+1)
				require.Equal(t, i < 3, g.checkCandyGroupReview(ctx, a, 12) != nil)
				require.NoError(t, g.checkCandyGroupReview(ctx, a, 13))
			}
			st, err = s.candyState(ctx, 1)
			require.NoError(t, err)
			require.Zero(t, st.PlusHeldAt)
			require.InDelta(t, time.Now().Unix()+300, st.NextAt, 1)
		})
	}
}

func TestCandyPlusQuotaSupersedesTurn(t *testing.T) {
	s, a, up, cache := candyPlusFixture(t, "21", "21", "21")
	ctx, g, r := t.Context(), s.openaiGatewayService, s.candyRedis
	p := defaultCandySettings()
	runDueReview(t, s, p)
	reset := time.Now().Add(time.Hour)
	g.scheduleCandyReview(a, reset, true)
	require.Zero(t, r.ZCard(ctx, candyPlusTurns).Val())
	require.Zero(t, r.Exists(ctx, candyKey("turn", 1)).Val())
	require.EqualValues(t, reset.Unix(), r.ZScore(ctx, candyDue, "1").Val())
	require.Error(t, g.checkCandyGroupReview(ctx, a, 13))
	cache.acquireResult = true
	s.tickCandyReviews(time.Now())
	require.Empty(t, up.requests)
	g.wakeCandyAfterReset(1)
	for i := 1; i <= 3; i++ {
		runDueReview(t, s, p)
		require.Len(t, up.requests, i)
		require.NoError(t, g.checkCandyGroupReview(ctx, a, 13))
	}
}

func TestCandyPlusPreservesOtherTraffic(t *testing.T) {
	for _, mode := range []string{"default", "load-aware", "advanced"} {
		t.Run(mode, func(t *testing.T) {
			resetOpenAIAdvancedSchedulerSettingCacheForTest()
			t.Cleanup(resetOpenAIAdvancedSchedulerSettingCacheForTest)
			s, a, _, _ := candyPlusFixture(t)
			ctx, g, r := t.Context(), s.openaiGatewayService, s.candyRedis
			b := *a
			b.ID, b.Priority = 2, 5
			g.accountRepo = schedulerTestOpenAIAccountRepo{accounts: []Account{*a, b}}
			cache := &selectionRecoveryTestCache{}
			g.concurrencyService = NewConcurrencyService(cache)
			g.cfg = &config.Config{}
			if mode == "advanced" {
				g.rateLimitService = newOpenAIAdvancedSchedulerRateLimitService("true")
			}
			if mode == "load-aware" {
				g.cfg.Gateway.Scheduling.LoadBatchEnabled = true
			}
			require.NoError(t, r.Set(ctx, candyKey("lock", 1), candyProbeToken+"owner", time.Minute).Err())
			sel, _, err := g.SelectAccountWithScheduler(ctx, nil, "", "", candyModel, nil, OpenAIUpstreamTransportAny, false)
			require.NoError(t, err)
			require.Equal(t, b.ID, sel.Account.ID)
			require.NotContains(t, cache.attempts, a.ID)
			sel.ReleaseFunc()
			sel, _, err = g.SelectAccountWithScheduler(ctx, nil, "", "", "gpt-5.1", map[int64]struct{}{2: {}}, OpenAIUpstreamTransportAny, false)
			require.NoError(t, err)
			require.Equal(t, a.ID, sel.Account.ID)
			sel.ReleaseFunc()
			other := *a
			other.Concurrency = 2
			require.NoError(t, g.checkCandyReview(ctx, &other))
			other.Concurrency = 1
			other.Credentials = map[string]any{"plan_type": "pro"}
			require.NoError(t, g.checkCandyReview(ctx, &other))
			p := defaultCandySettings()
			p.Enabled = false
			require.NoError(t, s.UpdateCandySettings(ctx, p))
			require.NoError(t, g.checkCandyReview(ctx, a))
		})
	}
}

func TestCandyPlusStaleEvidenceCapacity(t *testing.T) {
	p := defaultCandySettings()
	now := time.Now().Unix()
	var accounts []Account
	states := map[int64]CandyState{}
	for id := int64(1); id <= 10; id++ {
		accounts = append(accounts, Account{ID: id, GroupIDs: []int64{12, 13}, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 1, Credentials: map[string]any{"plan_type": "plus"}})
		states[id] = CandyState{Status: "normal", ValidAt: now - 299, Model: candyModel, LastResult: "normal"}
	}
	g := &OpenAIGatewayService{}
	group := int64(12)
	build := func() (map[int64]struct{}, map[int64]struct{}) {
		g.candyPolicy.Store(buildCandyPolicy(accounts, states, p, nil, false, now))
		return g.candyGroupExclusions(&group)
	}
	age := func(id, seconds int64) { st := states[id]; st.ValidAt = now - seconds; states[id] = st }
	age(1, 360)
	age(2, 480)
	age(3, 359)
	age(4, 600)
	accounts[3].Credentials["plan_type"] = "pro"
	hard, soft := build()
	require.Equal(t, map[int64]struct{}{2: {}}, hard)
	require.Equal(t, map[int64]struct{}{1: {}}, soft)
	group = 13
	hard, soft = build()
	require.Empty(t, hard)
	require.Empty(t, soft)
	group = 12
	age(3, 500)
	hard, soft = build()
	require.Empty(t, hard, "widespread network failure must preserve fallback")
	require.Len(t, soft, 3)
	p.BurstGuard = false
	p.MinAvailable = 9
	hard, soft = build()
	require.Equal(t, map[int64]struct{}{3: {}}, hard)
	require.Len(t, soft, 2)
	p.MaxMinutes = 10
	hard, soft = build()
	require.Empty(t, hard)
	require.Empty(t, soft)
}

func TestCandyPlusReviewPriorityAndStop(t *testing.T) {
	s, a, up, cache := candyPlusFixture(t, "21")
	ctx, r := t.Context(), s.candyRedis
	runDueReview(t, s, defaultCandySettings())
	require.NoError(t, r.ZAdd(ctx, candyPlusTurns, redis.Z{Score: 1, Member: 1}).Err())
	require.NoError(t, r.ZAdd(ctx, candyDue, redis.Z{Score: 1, Member: 1}).Err())
	b := *a
	b.ID = 2
	s.accountRepo.(*candyRepo).accountsByID[2] = &b
	s.openaiGatewayService.scheduleCandyReview(&b, time.Now().Add(-time.Second), true)
	cache.acquireResult = true
	s.tickCandyReviews(time.Now())
	require.Len(t, up.requests, 1)
	require.Equal(t, []int64{2}, cache.releasedAccountIDs, "ready reviews take priority")
	require.Error(t, s.openaiGatewayService.checkCandyReview(ctx, a))
	_, err := r.TxPipelined(ctx, func(q redis.Pipeliner) error { parkCandy(ctx, q, a.ID); return nil })
	require.NoError(t, err)
	require.Zero(t, r.ZCard(ctx, candyPlusTurns).Val())
	require.NoError(t, s.openaiGatewayService.checkCandyReview(ctx, a))
}

func TestCandyPlusHeldWaitAndRelease(t *testing.T) {
	s, a, _, cache := candyPlusFixture(t, "31")
	ctx, g := t.Context(), s.openaiGatewayService
	cache.acquireResult = true
	p := defaultCandySettings()
	runDueReview(t, s, p)
	d, err := s.CandyDetail(ctx, 1)
	require.NoError(t, err)
	require.NotZero(t, d.State.PlusHeldAt)
	queued := &AccountSelectionResult{Account: a, Acquired: true, candyReviewRequired: true, candyReviewGroup: 12}
	require.Error(t, g.AdmitOpenAI429Selection(ctx, queued))
	p.GroupRouting.Degraded = []int64{14}
	require.NoError(t, s.UpdateCandySettings(ctx, p))
	require.Error(t, g.checkCandyGroupReview(ctx, a, 13))
	queued.candyReviewGroup = 14
	require.NoError(t, g.AdmitOpenAI429Selection(ctx, queued))
	if queued.ReleaseFunc != nil {
		queued.ReleaseFunc()
	}
	require.NoError(t, s.CandyAction(ctx, 1, "release"))
	require.NoError(t, g.checkCandyReview(ctx, a))
}

func TestCandyPlusRecoveryAcceptsOnlyCompletedResponses(t *testing.T) {
	for _, answer := range []string{"29", "31", "other text"} {
		t.Run(answer, func(t *testing.T) {
			s, a, up, cache := candyPlusFixture(t, "", answer)
			ctx, g, r := t.Context(), s.openaiGatewayService, s.candyRedis
			cache.acquireResult = true
			p := defaultCandySettings()
			g.scheduleCandyReview(a, time.Now().Add(-time.Minute), true)
			runDueReview(t, s, p)
			require.Error(t, g.checkCandyGroupReview(ctx, a, 13), "an empty completed response must not reopen traffic")
			runDueReview(t, s, p)
			require.Len(t, up.requests, 2)
			require.NoError(t, g.checkCandyGroupReview(ctx, a, 13))
			require.Error(t, g.checkCandyGroupReview(ctx, a, 12), "ordinary groups retain Plus quality protection")
			require.Zero(t, r.ZCard(ctx, candyReviews).Val())
			st, err := s.candyState(ctx, a.ID)
			require.NoError(t, err)
			require.False(t, st.ReviewPending)
			require.Empty(t, st.ReviewID)
			require.NotZero(t, st.PlusHeldAt)
			require.Equal(t, 1, st.Wrong)
			require.EqualValues(t, st.NextAt, r.ZScore(ctx, candyDue, "1").Val())
			g.scheduleCandyReview(a, time.Now().Add(time.Hour), true)
			require.Error(t, g.checkCandyGroupReview(ctx, a, 13))
			require.NoError(t, s.CandyAction(ctx, a.ID, "release"))
			require.Error(t, g.checkCandyGroupReview(ctx, a, 13), "releasing quality protection must not release a new limit")
		})
	}
}
