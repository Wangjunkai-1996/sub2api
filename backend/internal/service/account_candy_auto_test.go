//go:build unit

package service

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

type candyAutoRepo struct {
	*candyRepo
	writes int
}

func (r *candyAutoRepo) BulkUpdate(ctx context.Context, ids []int64, u AccountBulkUpdate) (int64, error) {
	r.writes++
	for _, id := range ids {
		a := r.accountsByID[id]
		if a.Extra == nil {
			a.Extra = map[string]any{}
		}
		for k, v := range u.Extra {
			a.Extra[k] = v
		}
	}
	return r.candyRepo.BulkUpdate(ctx, ids, u)
}

func TestCandyAutoStopAndResume(t *testing.T) {
	s, a := candyFixture(t)
	ctx, r := t.Context(), s.candyRedis
	repo := &candyAutoRepo{candyRepo: s.accountRepo.(*candyRepo)}
	s.accountRepo = repo
	a.Extra = map[string]any{"other": "keep"}
	repo.accounts[0] = *a
	repo.accountsByID[2] = &Account{ID: 2, Platform: PlatformAnthropic, Type: AccountTypeAPIKey}
	repo.accountsByID[3] = &Account{ID: 3, Platform: PlatformOpenAI, Type: AccountTypeOAuth}
	p := defaultCandySettings()
	now := time.Now()
	st := CandyState{Status: "recovering", Since: now.Unix() - 90, NextAt: now.Unix() + 60, ValidAt: now.Unix() - 5, Passed: 1}
	raw, err := json.Marshal(st)
	require.NoError(t, err)
	require.NoError(t, r.Set(ctx, candyKey("state", 1), raw, time.Hour).Err())
	for _, key := range []string{candyDue, candyRetry} {
		require.NoError(t, r.ZAdd(ctx, key, redis.Z{Score: 1, Member: 1}).Err())
	}
	require.NoError(t, r.SAdd(ctx, candyIdle, 1).Err())
	require.NoError(t, r.Set(ctx, candyKey("lock", 3), "worker", time.Minute).Err())
	_, err = s.SetCandyAuto(adminaccess.WithPrincipal(ctx, &adminaccess.Principal{}), []int64{1}, false)
	require.Error(t, err)
	require.Zero(t, repo.writes)
	result, err := s.SetCandyAuto(ctx, []int64{1, 2, 3, 4}, false)
	require.NoError(t, err)
	require.Equal(t, CandyAutoResult{UpdatedIDs: []int64{1}, BusyIDs: []int64{3}, SkippedIDs: []int64{2, 4}}, result)
	require.Equal(t, "worker", r.Get(ctx, candyKey("lock", 3)).Val())
	require.Equal(t, AccountBulkUpdate{Extra: map[string]any{candyAutoStoppedKey: true}}, repo.bulkUpdatedPayload)
	require.Equal(t, []int64{1}, repo.bulkUpdatedIDs)
	require.True(t, a.Schedulable)
	require.Equal(t, "keep", a.Extra["other"])
	require.Zero(t, r.ZCard(ctx, candyRetry).Val())
	require.False(t, r.SIsMember(ctx, candyIdle, 1).Val())
	ScheduleNewCandy(ctx, r, a)
	WakeIdleCandy(ctx, r, map[int64]time.Time{1: now})
	// An already selected candidate is rechecked against the current account before sending.
	stale := *a
	stale.Extra = nil
	require.Equal(t, "stopped", s.checkCandy(ctx, &stale, false).Reason)
	require.NoError(t, s.syncCandy(ctx, now, p))
	require.EqualValues(t, candyParked, r.ZScore(ctx, candyDue, "1").Val())
	require.ErrorIs(t, s.doCandy(ctx, 1, p, "auto"), errCandyBusy)
	// A stale queue entry must not send a request or add a skipped result.
	require.NoError(t, r.ZAdd(ctx, candyDue, redis.Z{Score: 1, Member: 1}).Err())
	require.NoError(t, s.doCandy(ctx, 1, p, "auto"))
	require.EqualValues(t, candyParked, r.ZScore(ctx, candyDue, "1").Val())
	require.Equal(t, string(raw), r.Get(ctx, candyKey("state", 1)).Val())
	d, err := s.CandyDetail(ctx, 1)
	require.NoError(t, err)
	require.True(t, d.State.AutoStopped)
	require.False(t, d.Paused)
	require.Equal(t, st.Since, d.State.Since)
	require.Zero(t, d.State.NextAt)
	require.Empty(t, d.Events)
	filter, err := s.CandyFilter(ctx, "stopped", "", "", 24, 0)
	require.NoError(t, err)
	ids, ok := CandyListIDs(filter)
	require.True(t, ok)
	require.Equal(t, []int64{1}, ids)
	// Simulate losing queue data and recreating it from the account.
	require.NoError(t, r.Del(ctx, candyDue).Err())
	require.NoError(t, s.syncCandy(ctx, now, p))
	require.EqualValues(t, candyParked, r.ZScore(ctx, candyDue, "1").Val())
	_, err = s.SetCandyAuto(ctx, []int64{1}, false)
	require.NoError(t, err)
	require.Equal(t, 1, repo.writes)
	_, err = s.SetCandyAuto(ctx, []int64{1}, true)
	require.NoError(t, err)
	require.False(t, a.getExtraBool(candyAutoStoppedKey))
	require.NoError(t, s.syncCandy(ctx, now, p))
	require.EqualValues(t, st.NextAt, r.ZScore(ctx, candyDue, "1").Val())
	require.ErrorIs(t, s.CandyAction(ctx, 1, "diagnostic"), errCandyBusy)
	_, err = s.SetCandyAuto(ctx, []int64{1}, true)
	require.NoError(t, err)
	require.Equal(t, 2, repo.writes)
	require.EqualValues(t, st.NextAt, r.ZScore(ctx, candyDue, "1").Val())
}

func TestCandyAutoStoppedManual(t *testing.T) {
	for _, op := range []string{"manual", "diagnostic"} {
		t.Run(op, func(t *testing.T) {
			s, a := candyFixture(t)
			ctx, r := t.Context(), s.candyRedis
			a.Extra = map[string]any{candyAutoStoppedKey: true}
			a.Type = AccountTypeOAuth
			a.Credentials = map[string]any{"access_token": "fake"}
			cache := &candyManualRecoveryCache{stubConcurrencyCacheForTest: stubConcurrencyCacheForTest{acquireResult: true}}
			s.openaiGatewayService.concurrencyService = NewConcurrencyService(cache)
			up := &queuedHTTPUpstream{responses: []*http.Response{newJSONResponse(200, `data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"29"}]}]}}`)}}
			s.httpUpstream = up
			require.NoError(t, s.CandyAction(ctx, 1, op))
			require.Len(t, up.requests, 1)
			require.Zero(t, cache.claimed)
			require.Empty(t, s.accountRepo.(*candyRepo).assignments)
			d, err := s.CandyDetail(ctx, 1)
			require.NoError(t, err)
			require.Len(t, d.Events, 1)
			require.True(t, d.Events[0].Diagnostic)
			require.Empty(t, d.Valid)
			require.Zero(t, r.Exists(ctx, candyKey("state", 1), candyDue, candyRetry, candyDirty).Val())
			require.NoError(t, r.Set(ctx, candyKey("state", 1), `{"status":"degraded","since":12,"wrong":3}`, time.Minute).Err())
			require.NoError(t, s.CandyAction(ctx, 1, "release"))
			require.EqualValues(t, candyParked, r.ZScore(ctx, candyDue, "1").Val())
		})
	}
}
