//go:build unit

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestOpenAIConcurrencyStatsLeasesAndWindow(t *testing.T) {
	c, r := newOpenAI429RecoveryTest(t)
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	const id = 42
	add := func(key string, score int64, member string) {
		require.NoError(t, c.rdb.ZAdd(ctx, key, redis.Z{Score: float64(score), Member: member}).Err())
	}
	add(accountEgressTotalKey(id), now.UnixMilli(), "active")
	add(accountEgressTotalKey(id), now.Add(-service.AccountEgressLeaseTTL).UnixMilli(), "expired")
	add(accountEgressLegacyRegularKey(id), now.Unix(), "regular")
	add(accountEgressLegacyLiveKey(id), now.Unix(), "live")
	add(accountEgressLegacyLiveKey(id), now.Unix()-60, "old")
	observe := func(s service.OpenAIConcurrencySample) int {
		n, err := c.ObserveOpenAIConcurrency(ctx, id, s)
		require.NoError(t, err)
		return n
	}
	start := service.OpenAIConcurrencySample{Kind: "start"}
	require.Equal(t, 3, observe(start))
	require.EqualValues(t, 2, c.rdb.ZCard(ctx, accountEgressTotalKey(id)).Val(), "must not clean up scheduling keys")
	require.NoError(t, c.rdb.ZRem(ctx, accountEgressTotalKey(id), "active").Err())
	r.SetTime(now.Add(time.Second))
	require.Equal(t, 2, observe(start))
	require.Equal(t, 2, observe(service.OpenAIConcurrencySample{Kind: "transient", Start: 3, Model: "model-a", RetryAfterMS: 3000}))
	other := NewConcurrencyCache(c.rdb, 15, 900).(*concurrencyCache)
	read := func() *service.OpenAIConcurrencyStats {
		m, err := other.GetOpenAIConcurrencyStatsBatch(ctx, []int64{id, id + 1})
		require.NoError(t, err)
		require.Nil(t, m[id+1])
		return m[id]
	}
	s := read()
	require.NotNil(t, s)
	require.Equal(t, &service.OpenAIConcurrencyLimit{Current: 2, Start: 3, Peak10s: 3, Starts60s: 2, Reason: "transient", Model: "model-a", RetryAfterMS: 3000, AtMS: now.Add(time.Second).UnixMilli()}, s.Last)
	require.Equal(t, 1, s.Samples)
	r.SetTime(now.Add(12 * time.Second))
	observe(service.OpenAIConcurrencySample{Kind: "transient", Start: 2, Probe: true})
	s = read()
	require.True(t, s.Last.Probe)
	require.Equal(t, 2, s.Last.Peak10s)
	require.Equal(t, 2, s.Last.Starts60s)
	r.SetTime(now.Add(61 * time.Second))
	observe(service.OpenAIConcurrencySample{Kind: "quota_5h", Start: 2})
	s = read()
	require.Equal(t, 0, s.Last.Starts60s)
	require.Equal(t, 1, s.Last.Current)
	require.Equal(t, 3, s.Limits)
	require.InDelta(t, 5.0/3, s.Average, 0.001)
	require.Equal(t, 1, s.Samples)
	require.Zero(t, s.Recommended)
	r.SetTime(now.Add(24 * time.Hour))
	require.Nil(t, read())
	observe(service.OpenAIConcurrencySample{Kind: "quota_reset", Start: 1})
	s = read()
	require.NotNil(t, s)
	require.Equal(t, 1, s.Limits)
	require.Zero(t, s.Samples)
	require.Positive(t, r.TTL(openAIConcurrencyStatsKey(id)))
}

func TestOpenAIConcurrencyStatsAdvice(t *testing.T) {
	c, r := newOpenAI429RecoveryTest(t)
	ctx := context.Background()
	record := func(kind string, load, n int) {
		for range n {
			_, err := c.ObserveOpenAIConcurrency(ctx, 1, service.OpenAIConcurrencySample{Kind: kind, Start: load})
			require.NoError(t, err)
		}
	}
	read := func() *service.OpenAIConcurrencyStats {
		stats, err := c.GetOpenAIConcurrencyStatsBatch(ctx, []int64{1})
		require.NoError(t, err)
		require.NotNil(t, stats[1])
		return stats[1]
	}
	record("success", 37, 98)
	record("transient", 40, 1)
	require.Zero(t, read().Recommended)
	r.SetTime(time.Unix(1700000000, 0).Add(time.Hour))
	record("success", 39, 1)
	s := read()
	require.Equal(t, 39, s.Recommended, "never round up to an unobserved value")
	require.Equal(t, 100, s.RecommendedSamples)
	require.Equal(t, 1, s.RecommendedLimits)
	record("transient", 43, 3)
	record("success", 49, 100)
	require.Equal(t, 39, read().Recommended)
	record("transient", 36, 1)
	require.Zero(t, read().Recommended)
}

func TestOpenAIConcurrencyStatsFailureLeavesAdmissionIntact(t *testing.T) {
	cache, server := newOpenAI429RecoveryTest(t)
	ctx := context.Background()
	const id = 1
	require.NoError(t, server.Set(openAIConcurrencyStatsKey(id)+":starts", "unreadable"))
	require.NoError(t, cache.rdb.ZAdd(ctx, accountEgressTotalKey(id), redis.Z{Score: 1700000000000, Member: "active"}).Err())
	svc := service.NewConcurrencyService(cache)
	first, wait, err := svc.BeginOpenAI429Attempt(ctx, id, "")
	require.NoError(t, err)
	require.NotNil(t, first)
	require.Zero(t, wait)
	applied, err := first.RateLimited(ctx, 0)
	require.NoError(t, err)
	require.True(t, applied)
	blocked, wait, err := svc.BeginOpenAI429Attempt(ctx, id, "")
	require.NoError(t, err)
	require.Nil(t, blocked)
	require.Equal(t, time.Second, wait)
}
