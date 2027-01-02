//go:build unit

package service

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func candyReviewFixture(t *testing.T, answers ...string) (*AccountTestService, *Account, *queuedHTTPUpstream) {
	t.Helper()
	s, a := candyFixture(t)
	a.Type = AccountTypeOAuth
	a.Credentials = map[string]any{"access_token": "fake"}
	s.openaiGatewayService.candyChecks.Store(s)
	up := &queuedHTTPUpstream{}
	for _, answer := range answers {
		up.responses = append(up.responses, newJSONResponse(200, fmt.Sprintf(`data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":%q}]}]}}`, answer)))
	}
	s.httpUpstream = up
	return s, a, up
}

func runDueReview(t *testing.T, s *AccountTestService, p CandySettings) {
	t.Helper()
	ctx := t.Context()
	require.NoError(t, s.candyRedis.ZAdd(ctx, candyDue, redis.Z{Score: 1, Member: 1}).Err())
	require.NoError(t, s.doCandy(ctx, 1, p, "auto"))
}

func TestCandyReviewAfterQuotaSeparatesGroupRecovery(t *testing.T) {
	s, a, up := candyReviewFixture(t, "21", "21", "21")
	ctx := t.Context()
	p := defaultCandySettings()
	p.GroupRouting.Normal = []int64{42}
	require.NoError(t, s.UpdateCandySettings(ctx, p))
	candyRecord(t, s, CandyCheck{Status: "calculation", Answer: "29", At: time.Now().Unix(), Model: candyModel})
	g := s.openaiGatewayService
	g.BlockAccountScheduling(a, time.Now().Add(-time.Second), "429")
	require.Error(t, g.checkCandyReview(ctx, a))
	for i := 1; i <= 3; i++ {
		if i == 1 {
			s.tickCandyReviews(time.Now())
		} else {
			runDueReview(t, s, p)
		}
		require.Len(t, up.requests, i)
		d, err := s.CandyDetail(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, i, d.State.Passed)
		require.False(t, d.State.ReviewPending)
		require.NoError(t, g.checkCandyReview(ctx, a))
		if i < 3 {
			require.Equal(t, "recovering", d.State.Status)
			require.Empty(t, s.accountRepo.(*candyRepo).assignments)
		}
	}
	require.NoError(t, g.checkCandyReview(ctx, a))
	require.Zero(t, s.candyRedis.ZCard(ctx, candyReviews).Val())
	require.Equal(t, [][]int64{{42}}, s.accountRepo.(*candyRepo).assignments)
}

func TestCandyReviewTransientLeaseAndWrongAnswer(t *testing.T) {
	for _, answer := range []string{"21", "29", "31"} {
		t.Run(answer, func(t *testing.T) {
			s, a, _ := candyReviewFixture(t, answer)
			ctx := t.Context()
			for range 3 {
				candyRecord(t, s, CandyCheck{Status: "passed", Answer: "21", At: time.Now().Unix(), Model: candyModel})
			}
			g := s.openaiGatewayService
			cache := &candyManualRecoveryCache{stubConcurrencyCacheForTest: stubConcurrencyCacheForTest{acquireResult: true}}
			g.concurrencyService = NewConcurrencyService(cache)
			g.scheduleCandyReview(a, time.Now(), false)
			s.tickCandyReviews(time.Now())
			require.Equal(t, 1, cache.accepted, "transport recovered")
			st, err := s.candyState(ctx, 1)
			require.NoError(t, err)
			require.NoError(t, g.checkCandyReview(ctx, a))
			require.False(t, st.ReviewPending)
			if answer == "21" {
				require.Equal(t, "normal", st.Status)
			} else {
				require.Zero(t, st.Passed)
				require.Equal(t, answer == "29", st.Since != 0)
			}
		})
	}
}

func TestCandyReviewNewLimitRejectsOlderResult(t *testing.T) {
	s, a, _ := candyReviewFixture(t)
	g := s.openaiGatewayService
	ctx := t.Context()
	g.scheduleCandyReview(a, time.Now(), false)
	st, err := s.candyState(ctx, 1)
	require.NoError(t, err)
	require.NoError(t, s.candyRedis.Set(ctx, candyKey("lock", 1), "owner", time.Minute).Err())
	reset := time.Now().Add(time.Hour)
	g.scheduleCandyReview(a, reset, true)
	g.scheduleCandyReview(a, time.Now(), false)
	require.ErrorIs(t, s.commitCandy(ctx, 1, "owner", st, &CandyCheck{Status: "passed", Answer: "21", At: time.Now().Unix()}, defaultCandySettings()), errCandyBusy)
	require.EqualValues(t, reset.Unix(), s.candyRedis.ZScore(ctx, candyReviews, "1").Val())
	require.Zero(t, s.candyRedis.ZCard(ctx, candyKey("events", 1)).Val())
	require.Error(t, g.checkCandyReview(ctx, a))
}

func TestCandyReviewPreservesHealthyScheduling(t *testing.T) {
	for _, mode := range []string{"default", "load-aware", "advanced"} {
		t.Run(mode, func(t *testing.T) {
			resetOpenAIAdvancedSchedulerSettingCacheForTest()
			t.Cleanup(resetOpenAIAdvancedSchedulerSettingCacheForTest)
			s, a, _ := candyReviewFixture(t)
			g := s.openaiGatewayService
			ctx := t.Context()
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
			attempt, _, err := g.concurrencyService.BeginOpenAI429Attempt(ctx, a.ID, "")
			require.NoError(t, err)
			source := *a
			source.OpenAI429Attempt = attempt
			g.markOpenAIOAuth429RateLimited(ctx, &source, nil, nil)
			cache.attempts = nil
			require.Error(t, g.checkCandyReview(ctx, a))
			selection, _, err := g.SelectAccountWithScheduler(ctx, nil, "", "", candyModel, nil, OpenAIUpstreamTransportAny, false)
			require.NoError(t, err)
			require.Equal(t, b.ID, selection.Account.ID)
			require.NotContains(t, cache.attempts, a.ID)
			selection.ReleaseFunc()
			selection, _, err = g.SelectAccountWithScheduler(ctx, nil, "", "", "gpt-5.1", map[int64]struct{}{2: {}}, OpenAIUpstreamTransportAny, false)
			require.NoError(t, err)
			require.Equal(t, a.ID, selection.Account.ID)
			selection.ReleaseFunc()
			queued := &AccountSelectionResult{Account: a, Acquired: true, candyReviewRequired: true}
			require.Error(t, g.AdmitOpenAI429Selection(ctx, queued))
			p := defaultCandySettings()
			p.Enabled = false
			require.NoError(t, s.UpdateCandySettings(ctx, p))
			require.NoError(t, g.AdmitOpenAI429Selection(ctx, queued))
			queued.ReleaseFunc()
		})
	}
}

func TestCandyReviewRespectsRetryAndIdle(t *testing.T) {
	s, a, up := candyReviewFixture(t)
	ctx := t.Context()
	g := s.openaiGatewayService
	a.LastUsedAt = new(time.Now().Add(-4 * time.Hour))
	candyRecord(t, s, CandyCheck{Status: "calculation", Answer: "29", Model: candyModel, At: time.Now().Unix()})
	cache := &selectionRecoveryTestCache{deferred: map[int64]time.Duration{1: 8 * time.Second}}
	g.concurrencyService = NewConcurrencyService(cache)
	g.scheduleCandyReview(a, time.Now(), false)
	s.tickCandyReviews(time.Now())
	require.Empty(t, up.requests)
	require.Error(t, g.checkCandyReview(ctx, a))
	st, err := s.candyState(ctx, a.ID)
	require.NoError(t, err)
	require.NotZero(t, st.Since)
	require.False(t, st.Idle)
	require.InDelta(t, time.Now().Unix()+8, st.NextAt, 2)
	require.EqualValues(t, st.NextAt, s.candyRedis.ZScore(ctx, candyReviews, "1").Val())
	cache.deferred = nil
	resp := newJSONResponse(http.StatusTooManyRequests, `{"error":{"code":"usage_limit_reached"}}`)
	resp.Header.Set("Retry-After", "120")
	up.responses = []*http.Response{resp}
	runDueReview(t, s, defaultCandySettings())
	st, err = s.candyState(ctx, 1)
	require.NoError(t, err)
	require.InDelta(t, time.Now().Unix()+120, st.NextAt, 2)
	require.Error(t, g.checkCandyReview(ctx, a))
	require.NotZero(t, st.Since)
}

func TestCandyReviewExplicitResetAndStaleProbe(t *testing.T) {
	s, a, up := candyReviewFixture(t, "21")
	ctx := t.Context()
	g := s.openaiGatewayService
	g.BlockAccountScheduling(a, time.Now().Add(time.Hour), "429")
	s.tickCandyReviews(time.Now())
	require.Empty(t, up.requests)
	g.ClearAccountSchedulingBlock(a.ID)
	require.Error(t, g.checkCandyReview(ctx, a))
	s.tickCandyReviews(time.Now())
	require.Len(t, up.requests, 1)
	st, err := s.candyState(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, 1, st.Passed)
	require.NoError(t, g.checkCandyReview(ctx, a))
	g.scheduleCandyReview(a, time.Now(), false)
	d, err := s.CandyDetail(ctx, a.ID)
	require.NoError(t, err)
	require.Equal(t, 1, d.State.Passed, "a new transport incident preserves the quality streak")
	require.True(t, d.State.ReviewPending)
	require.Empty(t, d.State.ReviewID)
}

func TestCandyReviewPreservesPriorIsolationAndSuspectFallback(t *testing.T) {
	now := time.Now()
	accounts := []Account{}
	states := map[int64]CandyState{}
	for i := int64(1); i <= 5; i++ {
		accounts = append(accounts, Account{ID: i, Status: StatusActive, Schedulable: true, Platform: PlatformOpenAI, Type: AccountTypeAPIKey})
		states[i] = CandyState{Model: candyModel, Status: "normal"}
	}
	states[1] = CandyState{Model: candyModel, Since: now.Unix() - 60, Status: "degraded"}
	states[2] = CandyState{Model: candyModel, Status: "suspect"}
	p := defaultCandySettings()
	p.Mode = "isolate"
	before := buildCandyPolicy(accounts, states, p, nil, false, now.Unix())
	accounts[0].RateLimitResetAt = new(now.Add(time.Hour))
	during := buildCandyPolicy(accounts, states, p, before, false, now.Unix())
	require.Equal(t, before.Groups, during.Groups)
	g := &OpenAIGatewayService{}
	g.candyPolicy.Store(during)
	hard, soft := g.candyGroupExclusions(nil)
	require.Equal(t, map[int64]struct{}{1: {}}, hard)
	require.Equal(t, map[int64]struct{}{2: {}}, soft)
}

func TestCandyReviewSettingsPreserveExplicitIntervals(t *testing.T) {
	s, _ := candyFixture(t)
	ctx := t.Context()
	require.NoError(t, s.settingService.settingRepo.Set(ctx, candySettingsKey, `{"normal_minutes":3,"max_minutes":18,"mode":"demote"}`))
	p, err := s.CandySettings(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, p.NormalMinutes)
	require.Equal(t, 5, p.MaxMinutes)
	require.Equal(t, "demote", p.Mode)
	p.NormalMinutes, p.MaxMinutes = 3, 18
	require.NoError(t, s.UpdateCandySettings(ctx, p))
	got, err := s.CandySettings(ctx)
	require.NoError(t, err)
	require.Equal(t, p, got)
}

func TestCandyReviewRepairsUnmarkedTransportProbe(t *testing.T) {
	s, a, _ := candyReviewFixture(t)
	ctx := t.Context()
	g := s.openaiGatewayService
	cache := &candyManualRecoveryCache{stubConcurrencyCacheForTest: stubConcurrencyCacheForTest{acquireResult: true}}
	g.concurrencyService = NewConcurrencyService(cache)
	selection := &AccountSelectionResult{Account: a, Acquired: true, candyReviewRequired: true}
	var cooldown *OpenAI429CooldownError
	require.ErrorAs(t, g.AdmitOpenAI429Selection(ctx, selection), &cooldown)
	require.Nil(t, selection.Account.OpenAI429Attempt)
	require.Equal(t, 1, cache.claimed)
	require.Equal(t, 0, cache.accepted)
	require.Error(t, g.checkCandyReview(ctx, a))
	require.ErrorAs(t, g.AdmitOpenAI429Selection(ctx, selection), &cooldown)
	require.Equal(t, 1, cache.claimed, "a marked account must not consume another transport probe")
	p := defaultCandySettings()
	p.Enabled = false
	require.NoError(t, s.UpdateCandySettings(ctx, p))
	require.NoError(t, g.AdmitOpenAI429Selection(ctx, selection))
	require.True(t, selection.Account.OpenAI429Attempt.Probe())
	selection.ReleaseFunc()
}

func TestCandyReviewCustomCadenceCanComplete(t *testing.T) {
	p := defaultCandySettings()
	p.NormalMinutes, p.MaxMinutes, p.Recovery = 10, 12, 5
	st := CandyState{}
	now := time.Now().Unix()
	for i := 1; i <= p.Recovery; i++ {
		st.advance(CandyCheck{At: now, Status: "passed", Model: candyModel}, p, now+1)
		require.Equal(t, i, st.Passed)
		now = st.NextAt
	}
	require.Equal(t, "normal", st.Status)
}
