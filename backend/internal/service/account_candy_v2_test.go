//go:build unit

package service

import (
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestCandyTransitions(t *testing.T) {
	st := CandyState{}
	now := time.Now().Unix() - 3600
	p := defaultCandySettings()
	check := func(status, want string, delay int64) {
		t.Helper()
		st.advance(CandyCheck{At: now, Status: status, Model: candyModel}, p, now)
		require.Equal(t, want, st.Status)
		require.Equal(t, delay, st.NextAt-now)
		now += delay
	}
	for _, delay := range []int64{180, 180, 600, 600, 600, 1080} {
		check("passed", "normal", delay)
	}
	check("calculation", "suspect", 30)
	check("format", "suspect", 60)
	check("calculation", "degraded", 300)
	since := st.Since
	check("failed", "degraded", 60)
	check("failed", "degraded", 60)
	check("failed", "degraded", 1080)
	require.Equal(t, 3, st.Failures)
	require.Equal(t, since, st.Since)
	check("passed", "recovering", 60)
	check("skipped", "recovering", 180)
	require.EqualValues(t, 1740, now-since)
	check("format", "degraded", 300)
	check("format", "degraded", 600)
	check("passed", "recovering", 60)
	check("passed", "recovering", 60)
	check("passed", "normal", 180)
	require.Zero(t, st.Since)
	check("format", "suspect", 30)
	check("passed", "normal", 180)
	check("calculation", "suspect", 30)
	now += 900
	check("calculation", "suspect", 60)
	now += 900
	check("format", "suspect", 60)
	require.Equal(t, 2, st.Wrong)
	st.advance(CandyCheck{At: now, Status: "format", Model: "new-map"}, p, now)
	require.Equal(t, 1, st.Wrong)
	st.expire(now + 1801)
	require.Equal(t, "unknown", st.Status)
}

func candyFixture(t *testing.T) (*AccountTestService, *Account) {
	t.Helper()
	r := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = r.Close() })
	a := &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, CreatedAt: time.Now(), Schedulable: true, Status: StatusActive, Concurrency: 1}
	repo := &candyRepo{accounts: []Account{*a}}
	repo.accountsByID = map[int64]*Account{1: a}
	s := &AccountTestService{candyRedis: r, accountRepo: repo, settingService: NewSettingService(&panelRateLimitSettingRepo{}, &config.Config{}), openaiGatewayService: &OpenAIGatewayService{concurrencyService: NewConcurrencyService(&stubConcurrencyCacheForTest{acquireResult: true})}}
	return s, a
}

func TestCandySettingsAndQueue(t *testing.T) {
	s, a := candyFixture(t)
	ctx := t.Context()
	p, err := s.CandySettings(ctx)
	require.NoError(t, err)
	require.Equal(t, "monitor", p.Mode)
	p.MaxPercent = 0
	require.Error(t, s.UpdateCandySettings(ctx, p))
	p.MaxPercent = 30
	p.Enabled = false
	p.Mode = "isolate"
	require.NoError(t, s.UpdateCandySettings(ctx, p))
	saved, err := s.CandySettings(ctx)
	require.NoError(t, err)
	require.Equal(t, p, saved)
	ScheduleNewCandy(ctx, s.candyRedis, a)
	s.tickCandy(time.Now())
	require.EqualValues(t, 1, s.candyRedis.ZCard(ctx, candyDue).Val())
	require.Nil(t, s.openaiGatewayService.candyPolicy.Load())
	a.Schedulable = false
	a.RateLimitResetAt = new(time.Now().Add(time.Hour))
	round := time.Now().Unix() / 180
	require.NoError(t, s.candyRedis.Set(ctx, candyKey("round", round), "v2", time.Minute).Err())
	require.NoError(t, s.CandyAction(ctx, 1, "manual"))
	require.ErrorIs(t, s.CandyAction(ctx, 1, "manual"), errCandyBusy)
	d, err := s.CandyDetail(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, "limited", d.Events[0].Reason)
	require.True(t, d.Events[0].Diagnostic)
	require.True(t, d.Events[0].Manual)
	require.Empty(t, d.Valid)
	require.NoError(t, s.doCandy(ctx, 1, p, "auto"), "diagnostics leave an already due check in place")
	d, err = s.CandyDetail(ctx, 1)
	require.NoError(t, err)
	require.Len(t, d.Events, 2)
	require.Condition(t, func() bool {
		for _, c := range d.Events {
			if !c.Manual && c.Reason == "paused" {
				return true
			}
		}
		return false
	})
	require.Error(t, s.CandyAction(ctx, 1, "release"))
}

func TestCandySharedLease(t *testing.T) {
	s, _ := candyFixture(t)
	r := s.candyRedis
	ctx := t.Context()
	var wg sync.WaitGroup
	var wins atomic.Int32
	keys := []string{candyKey("lock", 1), candyLeases, candyDue, candyKey("manual", 1), candyRetry}
	r.ZAdd(ctx, candyDue, redis.Z{Score: 1, Member: 1})
	for i := range 40 {
		wg.Go(func() {
			op := "auto"
			if i%2 == 0 {
				op = "manual"
			}
			got, err := claimCandy.Run(ctx, r, keys, time.Now().Unix(), 1, "owner", op).Int()
			if err != nil {
				t.Error(err)
			}
			wins.Add(int32(got))
		})
	}
	wg.Wait()
	require.EqualValues(t, 1, wins.Load())
	require.ErrorIs(t, s.commitCandy(ctx, 1, "old", CandyState{}, CandyCheck{Status: "passed"}, defaultCandySettings()), errCandyBusy)
	require.NoError(t, dropCandy.Run(ctx, r, keys[:2], "old", 1).Err())
	require.Equal(t, "owner", r.Get(ctx, keys[0]).Val())
	for i := 2; i <= 30; i++ {
		r.ZAdd(ctx, candyLeases, redis.Z{Score: float64(time.Now().Unix() + 75), Member: i})
	}
	require.ErrorIs(t, s.CandyAction(ctx, 31, "manual"), errCandyBusy)
}

func candyRecord(t *testing.T, s *AccountTestService, c CandyCheck) {
	t.Helper()
	ctx := t.Context()
	st, err := s.candyState(ctx, 1)
	require.NoError(t, err)
	lock := candyKey("lock", 1)
	require.NoError(t, s.candyRedis.Set(ctx, lock, "owner", time.Minute).Err())
	require.NoError(t, s.commitCandy(ctx, 1, "owner", st, c, defaultCandySettings()))
	s.candyRedis.Del(ctx, lock)
}

func TestCandyHistoryWindowFilterAndRecovery(t *testing.T) {
	s, a := candyFixture(t)
	ctx := t.Context()
	now := time.Now().Unix()
	for i := range 205 {
		candyRecord(t, s, CandyCheck{At: now - 300 + int64(i), Model: candyModel, Exit: "proxy:11", Status: "passed", Answer: "21"})
	}
	for i := range 3 {
		candyRecord(t, s, CandyCheck{At: now - 80 + int64(i), Model: candyModel, Exit: "route:5", Status: "calculation", Answer: "29"})
	}
	d, err := s.CandyDetail(ctx, 1)
	require.NoError(t, err)
	require.Len(t, d.Valid, 60)
	require.Len(t, d.Events, 200)
	require.Equal(t, "degraded", d.State.Status)
	stats, err := s.CandyStats(ctx, 1, candyModel)
	require.NoError(t, err)
	require.Equal(t, 1, stats.Counts.Degraded)
	require.Len(t, stats.Exits, 2)
	require.Equal(t, 1, stats.Exits[0].Normal)
	require.Equal(t, 1, stats.Exits[1].Degraded)
	for _, tt := range []struct {
		state, exit string
		count       int
	}{
		{"degraded", "proxy:11", 1}, {"normal", "", 0}, {"", "direct", 0}, {"", "route:5", 1},
	} {
		filtered, err := s.CandyFilter(ctx, tt.state, tt.exit, candyModel, 1, 0)
		require.NoError(t, err)
		ids, ok := CandyListIDs(filtered)
		require.True(t, ok)
		require.Len(t, ids, tt.count)
	}
	_, err = s.CandyFilter(ctx, "bad", "", "", 1, 0)
	require.Error(t, err)
	_, err = s.CandyStats(ctx, 100000, "")
	require.Error(t, err)
	a.CreatedAt = time.Now().Add(-3 * time.Hour)
	a.Schedulable = false
	s.candyRedis.ZAdd(ctx, candyDue, redis.Z{Score: 1, Member: 1})
	require.NoError(t, s.doCandy(ctx, 1, defaultCandySettings(), "auto"))
	st, err := s.candyState(ctx, 1)
	require.NoError(t, err)
	require.False(t, st.Idle)
	require.NoError(t, s.CandyAction(ctx, 1, "release"))
	require.False(t, a.Schedulable)
	st, err = s.candyState(ctx, 1)
	require.NoError(t, err)
	require.Zero(t, st.Since)
	require.Zero(t, st.Wrong)
	s.candyRedis.ZAdd(ctx, candyDue, redis.Z{Score: 1, Member: 1})
	require.NoError(t, s.doCandy(ctx, 1, defaultCandySettings(), "auto"))
	require.True(t, s.candyRedis.SIsMember(ctx, candyIdle, 1).Val())
	WakeIdleCandy(ctx, s.candyRedis, map[int64]time.Time{1: time.Now()})
	require.False(t, s.candyRedis.SIsMember(ctx, candyIdle, 1).Val())
	require.LessOrEqual(t, s.candyRedis.ZScore(ctx, candyDue, "1").Val(), float64(time.Now().Unix()))
}

func TestCandyProtectionLimitsAndBurst(t *testing.T) {
	p := defaultCandySettings()
	states := map[int64]CandyState{}
	var accounts []Account
	now := time.Now().Unix()
	for i := int64(1); i <= 10; i++ {
		a := Account{ID: i, GroupIDs: []int64{7}, Status: StatusActive, Schedulable: true, Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
		if i == 1 {
			a.GroupIDs = append(a.GroupIDs, 8)
		}
		accounts = append(accounts, a)
		st := CandyState{Model: candyModel}
		if i < 5 {
			st.Since = now - 120
		}
		states[i] = st
	}
	build := func(prev *candyPolicy) *candyPolicy { return buildCandyPolicy(accounts, states, p, prev, false, now) }
	require.Empty(t, build(nil).Groups)
	p.Mode = "isolate"
	burst := build(nil)
	require.Equal(t, []int64{7}, burst.Alerts)
	require.Empty(t, burst.Groups)
	p.BurstGuard = false
	protected := build(nil)
	require.Len(t, protected.Groups[7], 3)
	require.Empty(t, protected.Groups[8])
	p.BurstGuard = true
	require.Equal(t, protected.Groups, build(protected).Groups)
	p.MinAvailable = 9
	require.Len(t, build(protected).Groups[7], 1)
	p.Mode = "demote"
	require.Len(t, build(nil).Groups[7], 4)
	p.Enabled = false
	require.Empty(t, build(nil).Groups)
}

func TestCandyScheduling(t *testing.T) {
	resetOpenAIAdvancedSchedulerSettingCacheForTest()
	accounts := []Account{
		{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 1},
		{ID: 2, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 1, Priority: 5},
	}
	g := &OpenAIGatewayService{accountRepo: schedulerTestOpenAIAccountRepo{accounts: accounts}, cfg: &config.Config{}, concurrencyService: NewConcurrencyService(schedulerTestConcurrencyCache{})}
	p := &candyPolicy{Mode: "isolate", Until: time.Now().Unix() + 60, Groups: map[int64]map[int64]int64{0: {1: 1}}}
	g.candyPolicy.Store(p)
	ctx := t.Context()
	for _, tc := range []struct {
		model, previous string
		want            int
	}{
		{candyModel, "", 1}, {"gpt-5.6-sol", "", 0}, {candyModel, "pinned", 0},
	} {
		ids, _ := g.candyExclusions(ctx, nil, tc.model, PlatformOpenAI, tc.previous, false, "", "")
		require.Len(t, ids, tc.want)
	}
	ids, _ := g.candyExclusions(WithOpenAIImageSizeRouting(ctx, "auto"), nil, candyModel, PlatformOpenAI, "", false, OpenAIEndpointCapabilityResponses, "")
	require.Empty(t, ids)
	ids, _ = g.candyExclusions(ctx, nil, candyModel, PlatformOpenAI, "", false, OpenAIEndpointCapabilityEmbeddings, "")
	require.Empty(t, ids)
	selectID := func(excluded map[int64]struct{}) int64 {
		result, _, err := g.SelectAccountWithScheduler(ctx, nil, "", "", candyModel, excluded, OpenAIUpstreamTransportAny, false)
		if err != nil {
			require.ErrorIs(t, err, ErrNoAvailableAccounts)
			return 0
		}
		if result.ReleaseFunc != nil {
			result.ReleaseFunc()
		}
		return result.Account.ID
	}
	require.EqualValues(t, 2, selectID(nil))
	excluded := map[int64]struct{}{2: {}}
	require.Zero(t, selectID(excluded))
	require.Len(t, excluded, 1)
	p.Mode = "demote"
	require.EqualValues(t, 1, selectID(excluded))
	p.Until = 1
	require.EqualValues(t, 1, selectID(excluded))
}

func TestCandyPolicyRefresh(t *testing.T) {
	s, _ := candyFixture(t)
	ctx := t.Context()
	p := candyPolicy{Mode: "isolate", Until: time.Now().Unix() + 60}
	data, err := json.Marshal(p)
	require.NoError(t, err)
	require.NoError(t, s.candyRedis.Set(ctx, candyPolicyKey, data, time.Minute).Err())
	s.refreshCandyPolicy(ctx)
	require.NotNil(t, s.openaiGatewayService.candyPolicy.Load())
	s.candyRedis.Del(ctx, candyPolicyKey)
	s.refreshCandyPolicy(ctx)
	require.Nil(t, s.openaiGatewayService.candyPolicy.Load())
}

func TestCandyExpiredLeasesDoNotBlockAndRetriesWin(t *testing.T) {
	s, a := candyFixture(t)
	ctx := t.Context()
	a.Schedulable = false
	now := time.Now()
	r := s.candyRedis
	for i := range 30 {
		require.NoError(t, r.ZAdd(ctx, candyLeases, redis.Z{Score: 1, Member: i + 100}).Err())
		require.NoError(t, r.ZAdd(ctx, candyDue, redis.Z{Score: 1, Member: i + 100}).Err())
	}
	// Leave just one live slot free so the retry must precede every old entry.
	for i := range 29 {
		require.NoError(t, r.ZAdd(ctx, candyLeases, redis.Z{Score: float64(now.Unix() + 70), Member: i + 200}).Err())
	}
	for _, key := range []string{candyRetry, candyDue} {
		require.NoError(t, r.ZAdd(ctx, key, redis.Z{Score: 2, Member: 1}).Err())
	}
	require.NoError(t, s.dispatchCandy(ctx, now))
	d, err := s.CandyDetail(ctx, 1)
	require.NoError(t, err)
	require.Len(t, d.Events, 1)
	require.Equal(t, "paused", d.Events[0].Reason)
	require.EqualValues(t, 29, r.ZCard(ctx, candyLeases).Val())
}

func TestCandyLegacyRoundHandoff(t *testing.T) {
	s, _ := candyFixture(t)
	ctx := t.Context()
	now := time.Now().Truncate(3 * time.Minute).Add(120 * time.Second)
	round := now.Unix() / 180
	key, next := candyKey("round", round), candyKey("round", round+1)
	for _, claim := range []string{"1", "running"} {
		require.NoError(t, s.candyRedis.Set(ctx, key, claim, time.Minute).Err())
		require.NoError(t, s.candyRedis.Set(ctx, next, "reserved", time.Minute).Err())
		owned, err := s.ownsCandyRound(ctx, now)
		require.NoError(t, err)
		require.False(t, owned)
		require.Equal(t, claim, s.candyRedis.Get(ctx, key).Val())
		require.ErrorIs(t, s.CandyAction(ctx, 1, "manual"), errCandyBusy)
		require.Equal(t, "v3", s.candyRedis.Get(ctx, next).Val())
		owned, err = s.ownsCandyRound(ctx, now.Add(time.Minute))
		require.NoError(t, err)
		require.True(t, owned)
	}
}

func TestCandyMixedVersionRound(t *testing.T) {
	s, _ := candyFixture(t)
	ctx := t.Context()
	now := time.Now().Truncate(3 * time.Minute).Add(170 * time.Second)
	r := s.candyRedis
	round := now.Unix() / 180
	for _, id := range []int64{round, round + 1} {
		require.NoError(t, r.Set(ctx, candyKey("round", id), "v2", 6*time.Minute).Err())
	}
	require.NoError(t, r.Set(ctx, candyKey("tick", now.Unix()/10), 1, 20*time.Second).Err())
	require.NoError(t, s.dispatchCandy(ctx, now))
	for _, id := range []int64{round, round + 1} {
		key := candyKey("round", id)
		require.Equal(t, "v3", r.Get(ctx, key).Val())
		require.Positive(t, r.TTL(ctx, key).Val())
		require.LessOrEqual(t, r.TTL(ctx, key).Val(), 40*time.Second)
	}
	active, err := s.legacyCandyRoundActive(ctx, now)
	require.NoError(t, err)
	require.False(t, active)
	owned, err := s.ownsCandyRound(ctx, now.Add(10*time.Second))
	require.NoError(t, err)
	require.True(t, owned)
}

func TestCandyConfirmedInterval(t *testing.T) {
	p := defaultCandySettings()
	now := time.Now().Unix()
	for _, since := range []int64{0, now - 60, now - 3600} {
		st := CandyState{Since: since}
		st.advance(CandyCheck{At: now, Status: "calculation", Answer: " 29\n"}, p, now)
		require.Equal(t, now+1800, st.NextAt)
		st.advance(CandyCheck{At: now + 40, Manual: true, Status: "failed", HTTPStatus: 429}, p, now+40)
		require.Equal(t, now+1800, st.NextAt)
		st.advance(CandyCheck{At: now + 80, Manual: true, Status: "skipped", Reason: "busy"}, p, now+80)
		require.Equal(t, now+1800, st.NextAt)
		st.advance(CandyCheck{At: now + 120, Manual: true, Status: "passed", Answer: "21"}, p, now+120)
		require.Equal(t, "normal", st.LastResult)
		require.Less(t, st.NextAt, now+1800)
	}
	st := CandyState{}
	st.advance(CandyCheck{At: now, Status: "calculation", Answer: "129"}, p, now)
	require.Equal(t, now+30, st.NextAt)
}

func TestCandyLegacyConfirmedDeadline(t *testing.T) {
	s, a := candyFixture(t)
	a.Type = AccountTypeOAuth
	a.Schedulable = false
	r := s.candyRedis
	ctx := t.Context()
	at := time.Now().Unix() - 610
	state := CandyState{Status: "degraded", ValidAt: at, LastAt: at, NextAt: at + 600, Since: at - 3600, Wrong: 4}
	raw, err := json.Marshal(state)
	require.NoError(t, err)
	require.NoError(t, r.Set(ctx, candyKey("state", a.ID), raw, candyLifetime).Err())
	sample := CandyCheck{At: at, Status: "calculation", Answer: "29"}
	for _, kind := range []string{"valid", "bars"} {
		c := sample
		if kind == "bars" {
			c = c.summary()
		}
		data, err := json.Marshal(c)
		require.NoError(t, err)
		require.NoError(t, r.ZAdd(ctx, candyKey(kind, a.ID), redis.Z{Score: float64(at), Member: data}).Err())
	}
	for _, key := range []string{candyDue, candyRetry} {
		require.NoError(t, r.ZAdd(ctx, key, redis.Z{Score: float64(at + 600), Member: a.ID}).Err())
	}
	d, err := s.CandyDetail(ctx, a.ID)
	require.NoError(t, err)
	require.Equal(t, at+1800, d.State.NextAt)
	_, states := s.CandyList(ctx, []Account{*a}, 0)
	require.Equal(t, at+1800, states[a.ID].NextAt)
	require.NoError(t, s.doCandy(ctx, a.ID, defaultCandySettings(), "auto"))
	require.Equal(t, float64(at+1800), r.ZScore(ctx, candyDue, "1").Val())
	require.Zero(t, r.ZCard(ctx, candyRetry).Val())
	require.Zero(t, r.ZCard(ctx, candyKey("events", a.ID)).Val())
	require.Empty(t, s.accountRepo.(*candyRepo).assignments)
	require.NoError(t, s.CandyAction(ctx, a.ID, "manual"))
	require.EqualValues(t, 1, r.ZCard(ctx, candyKey("events", a.ID)).Val())
	require.Equal(t, float64(at+1800), r.ZScore(ctx, candyDue, "1").Val())
}

func TestCandyExistingSettingsDefaultGroups(t *testing.T) {
	s, _ := candyFixture(t)
	ctx := t.Context()
	require.NoError(t, s.settingService.settingRepo.Set(ctx, candySettingsKey, `{"mode":"isolate","wrong":4,"degraded_minutes":10}`))
	p, err := s.CandySettings(ctx)
	require.NoError(t, err)
	require.Equal(t, 4, p.Wrong)
	require.True(t, p.GroupRouting.Enabled)
	require.Equal(t, []int64{13}, p.GroupRouting.Degraded)
	require.Empty(t, p.GroupRouting.Normal)
	require.Empty(t, p.GroupRouting.Suspect)
}
