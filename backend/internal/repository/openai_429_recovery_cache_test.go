//go:build unit

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func newOpenAI429RecoveryTest(t *testing.T) (*concurrencyCache, *miniredis.Miniredis) {
	t.Helper()
	server := miniredis.RunT(t)
	server.SetTime(time.Unix(1700000000, 0))
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	return NewConcurrencyCache(client, 15, 900).(*concurrencyCache), server
}

func TestOpenAI429RecoveryRoundsRejectStaleFailures(t *testing.T) {
	cache, server := newOpenAI429RecoveryTest(t)
	ctx := context.Background()
	now := time.Unix(1700000000, 0)
	initial, err := cache.AcquireOpenAI429Attempt(ctx, 1, "", "initial", 30*time.Second)
	require.NoError(t, err)
	require.True(t, initial.Allowed)
	late, err := cache.AcquireOpenAI429Attempt(ctx, 1, "", "late", 30*time.Second)
	require.NoError(t, err)
	require.Equal(t, initial.Generation, late.Generation)
	applied, err := cache.FailOpenAI429Attempt(ctx, 1, "", initial.Generation, "initial", "round-1", 0)
	require.NoError(t, err)
	require.True(t, applied)

	for index, delay := range []time.Duration{1, 2, 4, 8, 8} {
		pending, err := cache.AcquireOpenAI429Attempt(ctx, 1, "", "waiting", 30*time.Second)
		require.NoError(t, err)
		require.False(t, pending.Allowed)
		assert.Equal(t, delay*time.Second, pending.RetryAfter)
		now = now.Add(500 * time.Millisecond)
		server.SetTime(now)
		applied, err = cache.FailOpenAI429Attempt(ctx, 1, "", late.Generation, "late", "stale", 90*time.Second)
		require.NoError(t, err)
		assert.False(t, applied, "old in-flight failures must not extend or advance a newer round")
		pending, err = cache.AcquireOpenAI429Attempt(ctx, 1, "", "waiting", 30*time.Second)
		require.NoError(t, err)
		assert.Equal(t, delay*time.Second-500*time.Millisecond, pending.RetryAfter)
		now = now.Add(delay*time.Second - 500*time.Millisecond)
		server.SetTime(now)
		probe, err := cache.AcquireOpenAI429Attempt(ctx, 1, "", "probe", 30*time.Second)
		require.NoError(t, err)
		require.True(t, probe.Allowed)
		require.True(t, probe.Probe)
		if index < 4 {
			applied, err = cache.FailOpenAI429Attempt(ctx, 1, "", probe.Generation, "probe", probe.Generation+"-next", 0)
			require.NoError(t, err)
			require.True(t, applied)
		}
	}
}

func TestOpenAI429RecoverySharesOneProbeAndFencesExpiredOwner(t *testing.T) {
	cache, server := newOpenAI429RecoveryTest(t)
	otherClient := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = otherClient.Close() })
	other := NewConcurrencyCache(otherClient, 15, 900).(*concurrencyCache)
	ctx := context.Background()
	initial, err := cache.AcquireOpenAI429Attempt(ctx, 1, "", "initial", 30*time.Second)
	require.NoError(t, err)
	applied, err := cache.FailOpenAI429Attempt(ctx, 1, "", initial.Generation, "initial", "cooldown", 0)
	require.NoError(t, err)
	require.True(t, applied)
	server.SetTime(time.Unix(1700000002, 0))
	first, err := cache.AcquireOpenAI429Attempt(ctx, 1, "", "first", 30*time.Second)
	require.NoError(t, err)
	require.True(t, first.Probe)
	blocked, err := other.AcquireOpenAI429Attempt(ctx, 1, "", "second", 30*time.Second)
	require.NoError(t, err)
	assert.False(t, blocked.Allowed)
	assert.Equal(t, 30*time.Second, blocked.RetryAfter)

	server.SetTime(time.Unix(1700000033, 0))
	second, err := other.AcquireOpenAI429Attempt(ctx, 1, "", "second", 30*time.Second)
	require.NoError(t, err)
	require.True(t, second.Probe)
	accepted, err := cache.AcceptOpenAI429Attempt(ctx, 1, "", first.Generation, "first", "stale-success")
	require.NoError(t, err)
	assert.False(t, accepted)
	released, err := cache.ReleaseOpenAI429Probe(ctx, 1, "", first.Generation, "first")
	require.NoError(t, err)
	assert.False(t, released)
	refreshed, err := cache.RefreshOpenAI429Probe(ctx, 1, "", first.Generation, "first", 30*time.Second)
	require.NoError(t, err)
	assert.False(t, refreshed)
	refreshed, err = other.RefreshOpenAI429Probe(ctx, 1, "", second.Generation, "second", 30*time.Second)
	require.NoError(t, err)
	assert.True(t, refreshed)
	released, err = other.ReleaseOpenAI429Probe(ctx, 1, "", second.Generation, "second")
	require.NoError(t, err)
	assert.True(t, released)
	third, err := cache.AcquireOpenAI429Attempt(ctx, 1, "", "third", 30*time.Second)
	require.NoError(t, err)
	assert.True(t, third.Probe)
}

func TestOpenAI429RecoveryHonorsRetryAfterAndScope(t *testing.T) {
	cache, _ := newOpenAI429RecoveryTest(t)
	ctx := context.Background()
	initial, err := cache.AcquireOpenAI429Attempt(ctx, 1, "limited-model", "initial", 30*time.Second)
	require.NoError(t, err)
	applied, err := cache.FailOpenAI429Attempt(ctx, 1, "limited-model", initial.Generation, "initial", "cooldown", 90*time.Second)
	require.NoError(t, err)
	require.True(t, applied)
	blocked, err := cache.AcquireOpenAI429Attempt(ctx, 1, "limited-model", "waiting", 30*time.Second)
	require.NoError(t, err)
	assert.False(t, blocked.Allowed)
	assert.Equal(t, 90*time.Second, blocked.RetryAfter, "Retry-After is a lower bound, not an eight-second cap")
	otherModel, err := cache.AcquireOpenAI429Attempt(ctx, 1, "other-model", "other-model", 30*time.Second)
	require.NoError(t, err)
	assert.True(t, otherModel.Allowed)
	otherAccount, err := cache.AcquireOpenAI429Attempt(ctx, 2, "limited-model", "other-account", 30*time.Second)
	require.NoError(t, err)
	assert.True(t, otherAccount.Allowed)
}

func TestOpenAI429RecoveryConcurrentInstancesAdmitOneProbe(t *testing.T) {
	cache, server := newOpenAI429RecoveryTest(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	peer := NewConcurrencyCache(client, 15, 900).(*concurrencyCache)
	ctx := context.Background()
	initial, err := cache.AcquireOpenAI429Attempt(ctx, 17, "", "initial", 30*time.Second)
	require.NoError(t, err)
	applied, err := cache.FailOpenAI429Attempt(ctx, 17, "", initial.Generation, "initial", "cooling", 0)
	require.NoError(t, err)
	require.True(t, applied)
	server.SetTime(time.Unix(1700000002, 0))
	type result struct {
		admission service.OpenAI429Admission
		err       error
	}
	start := make(chan struct{})
	results := make(chan result, 2)
	for token, instance := range map[string]*concurrencyCache{"instance-a": cache, "instance-b": peer} {
		go func() {
			<-start
			admission, err := instance.AcquireOpenAI429Attempt(ctx, 17, "", token, 30*time.Second)
			results <- result{admission: admission, err: err}
		}()
	}
	close(start)
	admitted := 0
	for range 2 {
		result := <-results
		require.NoError(t, result.err)
		if result.admission.Allowed {
			admitted++
			assert.True(t, result.admission.Probe)
		} else {
			assert.Equal(t, 30*time.Second, result.admission.RetryAfter)
		}
	}
	assert.Equal(t, 1, admitted)
}

func TestOpenAI429RecoveryAcceptancePreservesGeneratingContext(t *testing.T) {
	cache, server := newOpenAI429RecoveryTest(t)
	svc := service.NewConcurrencyService(cache)
	ctx := context.Background()
	initial, _, err := svc.BeginOpenAI429Attempt(ctx, 1, "")
	require.NoError(t, err)
	require.NotNil(t, initial)
	defer initial.Release()
	applied, err := initial.RateLimited(ctx, 0)
	require.NoError(t, err)
	require.True(t, applied)
	server.SetTime(time.Unix(1700000002, 0))
	probe, _, err := svc.BeginOpenAI429Attempt(ctx, 1, "")
	require.NoError(t, err)
	require.NotNil(t, probe)
	defer probe.Release()
	require.True(t, probe.Probe())
	applied, err = probe.Accepted(ctx)
	require.NoError(t, err)
	require.True(t, applied)
	assert.NoError(t, probe.Context().Err(), "acceptance must not interrupt a long-running generation")
	next, _, err := svc.BeginOpenAI429Attempt(ctx, 1, "")
	require.NoError(t, err)
	require.NotNil(t, next)
	defer next.Release()
	assert.False(t, next.Probe(), "remaining capacity is restored on valid generation, not only response completion")
	applied, err = next.RateLimited(ctx, 0)
	require.NoError(t, err)
	require.True(t, applied)
	applied, err = probe.Accepted(ctx)
	require.NoError(t, err)
	assert.False(t, applied, "old successful probes must not clear newer cooldowns")
	blocked, remaining, err := svc.BeginOpenAI429Attempt(ctx, 1, "")
	require.NoError(t, err)
	assert.Nil(t, blocked)
	assert.Equal(t, time.Second, remaining)
	probe.Release()
	require.NoError(t, cache.rdb.Close())
	applied, err = probe.Accepted(ctx)
	assert.NoError(t, err, "later output events must not repeat recovery writes")
	assert.False(t, applied)
}

func TestOpenAI429RecoveryCancellationReleasesProbeAndRedisFailureDeniesAdmission(t *testing.T) {
	cache, server := newOpenAI429RecoveryTest(t)
	svc := service.NewConcurrencyService(cache)
	ctx := context.Background()
	initial, _, err := svc.BeginOpenAI429Attempt(ctx, 1, "")
	require.NoError(t, err)
	_, err = initial.RateLimited(ctx, 0)
	require.NoError(t, err)
	server.SetTime(time.Unix(1700000002, 0))
	probeCtx, cancel := context.WithCancel(ctx)
	probe, _, err := svc.BeginOpenAI429Attempt(probeCtx, 1, "")
	require.NoError(t, err)
	require.NotNil(t, probe)
	cancel()
	probe.Release()
	next, _, err := svc.BeginOpenAI429Attempt(ctx, 1, "")
	require.NoError(t, err)
	require.NotNil(t, next)
	require.True(t, next.Probe())
	next.Release()
	require.NoError(t, cache.rdb.Close())
	denied, _, err := svc.BeginOpenAI429Attempt(ctx, 1, "")
	assert.Nil(t, denied)
	assert.ErrorIs(t, err, service.ErrOpenAI429RecoveryUnavailable)
}

func TestOpenAI429EarlyProbeAndPacedRecovery(t *testing.T) {
	cache, server := newOpenAI429RecoveryTest(t)
	ctx := context.Background()
	start := time.Unix(1700000000, 0)
	acquire := func(id int64, token string) service.OpenAI429Admission {
		t.Helper()
		a, err := cache.AcquireOpenAI429Attempt(ctx, id, "", token, 30*time.Second)
		require.NoError(t, err)
		return a
	}
	status := func(phase string, until int64) {
		t.Helper()
		batch, err := cache.GetOpenAI429RecoveryBatch(ctx, []int64{1, 99})
		require.NoError(t, err)
		if phase == "" {
			require.Empty(t, batch)
			return
		}
		require.Len(t, batch, 1)
		require.Equal(t, &service.OpenAI429Status{Phase: phase, UntilMS: until}, batch[1])
	}
	for id, hint := range map[int64]time.Duration{1: 47, 2: 37, 3: 60, 4: 61, 5: 47} {
		a := acquire(id, "first")
		ok, err := cache.FailOpenAI429Attempt(ctx, id, "", a.Generation, "first", "cool", hint*time.Second)
		require.NoError(t, err)
		require.True(t, ok)
	}
	status("cooldown", start.Add(10*time.Second).UnixMilli())
	require.Equal(t, 10*time.Second, acquire(1, "blocked").RetryAfter)
	require.Equal(t, 61*time.Second, acquire(4, "long").RetryAfter)
	server.SetTime(start.Add(10 * time.Second))
	status("pending", 0)
	for _, id := range []int64{1, 2, 3, 5} {
		require.True(t, acquire(id, "probe").Probe)
		require.False(t, acquire(id, "second").Allowed)
	}
	status("probing", start.Add(40*time.Second).UnixMilli())
	ok, err := cache.FailOpenAI429Attempt(ctx, 2, "", "cool", "probe", "failed", 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 27*time.Second, acquire(2, "blocked").RetryAfter)
	ok, err = cache.ReleaseOpenAI429Probe(ctx, 3, "", "cool", "probe")
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 50*time.Second, acquire(3, "blocked").RetryAfter)
	ok, err = cache.FailOpenAI429Attempt(ctx, 5, "", "cool", "probe", "failed", 55*time.Second)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, 55*time.Second, acquire(5, "blocked").RetryAfter)
	ok, err = cache.AcceptOpenAI429Attempt(ctx, 1, "", "cool", "probe", "accepted")
	require.NoError(t, err)
	require.True(t, ok)
	status("ramping", start.Add(25*time.Second).UnixMilli())
	require.True(t, acquire(1, "a").Allowed)
	require.Equal(t, time.Second, acquire(1, "b").RetryAfter)
	server.SetTime(start.Add(15 * time.Second))
	require.True(t, acquire(1, "c").Allowed)
	require.Equal(t, 500*time.Millisecond, acquire(1, "d").RetryAfter)
	server.SetTime(start.Add(25 * time.Second))
	status("", 0)
	require.True(t, acquire(1, "e").Allowed)
	require.True(t, acquire(1, "f").Allowed)
}

func TestOpenAI429EarlyProbeIgnoresReplacedDeadline(t *testing.T) {
	cache, server := newOpenAI429RecoveryTest(t)
	ctx := context.Background()
	start := time.Unix(1700000000, 0)
	first, err := cache.AcquireOpenAI429Attempt(ctx, 1, "", "initial", 30*time.Second)
	require.NoError(t, err)
	ok, err := cache.FailOpenAI429Attempt(ctx, 1, "", first.Generation, "initial", "cool", 47*time.Second)
	require.NoError(t, err)
	require.True(t, ok)
	server.SetTime(start.Add(47 * time.Second))
	// A previous-version worker took the regular probe and received a new 90s limit.
	deadline := start.Add(137 * time.Second).UnixMilli()
	require.NoError(t, cache.rdb.HSet(ctx, openAI429RecoveryKey(1, ""), "generation", "legacy", "round", 2, "until", deadline).Err())
	status, err := cache.GetOpenAI429RecoveryBatch(ctx, []int64{1})
	require.NoError(t, err)
	require.Equal(t, deadline, status[1].UntilMS)
	blocked, err := cache.AcquireOpenAI429Attempt(ctx, 1, "", "late", 30*time.Second)
	require.NoError(t, err)
	require.False(t, blocked.Allowed)
	require.Equal(t, 90*time.Second, blocked.RetryAfter)
}

// A successful readiness read is not a reservation. Force a 429 between
// readiness and the scheduler, then exercise the actual atomic acquire path.
func TestSkydiveAtomicProbeAdmission(t *testing.T) {
	cache, server := newOpenAI429RecoveryTest(t)
	ctx := t.Context()
	media := service.WithSkydiveLeaseAdmission(ctx)
	start := time.Unix(1700000000, 0)
	acquire := func(c context.Context, token string) service.OpenAI429Admission {
		t.Helper()
		result, err := cache.AcquireOpenAI429Attempt(c, 1, "", token, 30*time.Second)
		require.NoError(t, err)
		return result
	}
	blocked := func(seconds int) {
		t.Helper()
		want := time.Duration(seconds) * time.Second
		delay, err := cache.GetSkydiveRetryAfter(ctx, 1)
		require.NoError(t, err)
		require.Equal(t, want, delay)
		attempt := acquire(media, "blocked")
		require.False(t, attempt.Allowed)
		require.Equal(t, want, attempt.RetryAfter)
	}
	delay, err := cache.GetSkydiveRetryAfter(ctx, 1)
	require.NoError(t, err)
	require.Zero(t, delay)
	require.Empty(t, server.Keys())
	first := acquire(ctx, "initial")
	ok, err := cache.FailOpenAI429Attempt(ctx, 1, "", first.Generation, "initial", "cool", 60*time.Second)
	require.NoError(t, err)
	require.True(t, ok)
	server.SetTime(start.Add(10 * time.Second))
	blocked(50)
	probe := acquire(ctx, "text")
	require.True(t, probe.Probe, "media must leave the single early opportunity for text")
	blocked(50)
	server.SetTime(start.Add(35 * time.Second))
	ok, err = cache.RefreshOpenAI429Probe(ctx, 1, "", probe.Generation, "text", 30*time.Second)
	require.NoError(t, err)
	require.True(t, ok)
	blocked(30)
	ok, err = cache.ReleaseOpenAI429Probe(ctx, 1, "", probe.Generation, "text")
	require.NoError(t, err)
	require.True(t, ok)
	blocked(25)
	server.SetTime(start.Add(60 * time.Second))
	require.True(t, acquire(media, "media").Probe)
	blocked(30)
	server.SetTime(start.Add(90 * time.Second))
	require.True(t, acquire(ctx, "after-expiry").Probe)
}

func TestSkydiveOverlappingTextCooldowns(t *testing.T) {
	for _, tc := range []struct {
		name              string
		second, remaining time.Duration
	}{
		{"short without early probe", 3, 20},
		{"short with early probe", 12, 20},
		{"long with early probe", 45, 45},
		{"long without early probe", 90, 90},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, server := newOpenAI429RecoveryTest(t)
			ctx := t.Context()
			start := time.Unix(1700000000, 0)
			limit := func(token string, d time.Duration) {
				t.Helper()
				first, err := cache.AcquireOpenAI429Attempt(ctx, 1, "", token, 30*time.Second)
				require.NoError(t, err)
				require.True(t, first.Allowed)
				ok, err := cache.FailOpenAI429Attempt(ctx, 1, "", first.Generation, token, token+"-cool", d*time.Second)
				require.NoError(t, err)
				require.True(t, ok)
			}
			recoverText := func(seconds time.Duration) {
				t.Helper()
				server.SetTime(start.Add(seconds * time.Second))
				probe, err := cache.AcquireOpenAI429Attempt(ctx, 1, "", "text", 30*time.Second)
				require.NoError(t, err)
				require.True(t, probe.Probe)
				ok, err := cache.AcceptOpenAI429Attempt(ctx, 1, "", probe.Generation, "text", probe.Generation+"-ok")
				require.NoError(t, err)
				require.True(t, ok)
			}
			limit("first", 30)
			recoverText(10)
			limit("second", tc.second)
			wait, err := cache.GetSkydiveRetryAfter(ctx, 1)
			require.NoError(t, err)
			require.Equal(t, tc.remaining*time.Second, wait)
			if tc.second == 12 || tc.second == 45 {
				recoverText(20)
				denied, err := cache.AcquireOpenAI429Attempt(service.WithSkydiveLeaseAdmission(ctx), 1, "", "late", 30*time.Second)
				require.NoError(t, err)
				require.False(t, denied.Allowed)
				require.Equal(t, (tc.remaining-10)*time.Second, denied.RetryAfter)
			}
		})
	}
}

func TestSkydiveDeadlineOutlivesSharedRetention(t *testing.T) {
	cache, server := newOpenAI429RecoveryTest(t)
	ctx := t.Context()
	media := service.WithSkydiveLeaseAdmission(ctx)
	start := time.Unix(1700000000, 0)
	acquire := func(c context.Context, token string) service.OpenAI429Admission {
		t.Helper()
		result, err := cache.AcquireOpenAI429Attempt(c, 1, "", token, 30*time.Second)
		require.NoError(t, err)
		return result
	}
	first := acquire(ctx, "first")
	late := acquire(media, "late")
	require.Equal(t, first.Generation, late.Generation)
	ok, err := cache.FailOpenAI429Attempt(ctx, 1, "", first.Generation, "first", "cool", 2*time.Second)
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, cache.RecordSkydiveRetryAfter(ctx, 1, 26*time.Hour))
	ok, err = cache.FailOpenAI429Attempt(media, 1, "", late.Generation, "late", "stale", 26*time.Hour)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, 2*time.Second, acquire(ctx, "ordinary").RetryAfter)
	server.SetTime(start.Add(2 * time.Second))
	probe := acquire(ctx, "probe")
	ok, err = cache.AcceptOpenAI429Attempt(ctx, 1, "", probe.Generation, "probe", "ok")
	require.NoError(t, err)
	require.True(t, ok)
	require.NoError(t, cache.RecordSkydiveRetryAfter(ctx, 1, 15*time.Second))
	server.FastForward(25 * time.Hour)
	server.SetTime(start.Add(25 * time.Hour))
	require.False(t, server.Exists(openAI429RecoveryKey(1, "")))
	require.Equal(t, time.Hour, acquire(media, "denied").RetryAfter)
	require.False(t, server.Exists(openAI429RecoveryKey(1, "")), "denied media may not create a text generation")
	require.True(t, acquire(ctx, "ordinary").Allowed)
	require.NoError(t, cache.RecordSkydiveRetryAfter(ctx, 1, 3*time.Hour))
	require.Equal(t, 3*time.Hour, acquire(media, "extended").RetryAfter)
	server.FastForward(3 * time.Hour)
	server.SetTime(start.Add(28 * time.Hour))
	require.False(t, server.Exists(openAI429RecoveryKeys(1, "")[1]))
	require.True(t, acquire(media, "ready").Allowed)
}

func TestSkydiveInvalidDeadlineIsolatedFromTextRecovery(t *testing.T) {
	cache, server := newOpenAI429RecoveryTest(t)
	ctx := t.Context()
	require.NoError(t, cache.rdb.HSet(ctx, openAI429RecoveryKeys(1, "")[1], "unexpected", "type").Err())
	_, err := cache.GetSkydiveRetryAfter(ctx, 1)
	require.Error(t, err)
	_, err = cache.AcquireOpenAI429Attempt(service.WithSkydiveLeaseAdmission(ctx), 1, "", "media", 30*time.Second)
	require.Error(t, err)
	first, err := cache.AcquireOpenAI429Attempt(ctx, 1, "", "first", 30*time.Second)
	require.NoError(t, err)
	ok, err := cache.FailOpenAI429Attempt(ctx, 1, "", first.Generation, "first", "cool", 30*time.Second)
	require.NoError(t, err)
	require.True(t, ok)
	server.SetTime(time.Unix(1700000010, 0))
	probe, err := cache.AcquireOpenAI429Attempt(ctx, 1, "", "probe", 30*time.Second)
	require.NoError(t, err)
	require.True(t, probe.Probe)
	ok, err = cache.AcceptOpenAI429Attempt(ctx, 1, "", probe.Generation, "probe", "ok")
	require.NoError(t, err)
	require.True(t, ok)
}

func TestSkydiveRetainsHintFromLegacyTextRound(t *testing.T) {
	cache, server := newOpenAI429RecoveryTest(t)
	ctx := t.Context()
	start := time.Unix(1700000000, 0)
	key := openAI429RecoveryKey(1, "")
	// A previous slot opened a 30s round without the dedicated deadline.
	require.NoError(t, cache.rdb.HSet(ctx, key, "generation", "legacy", "round", 1,
		"until", start.Add(30*time.Second).UnixMilli(), "early_at", start.Add(10*time.Second).UnixMilli(),
		"early_for", start.Add(30*time.Second).UnixMilli()).Err())
	server.SetTime(start.Add(10 * time.Second))
	probe, err := cache.AcquireOpenAI429Attempt(ctx, 1, "", "probe", 30*time.Second)
	require.NoError(t, err)
	require.True(t, probe.Probe)
	ok, err := cache.AcceptOpenAI429Attempt(ctx, 1, "", probe.Generation, "probe", "accepted")
	require.NoError(t, err)
	require.True(t, ok)
	wait, err := cache.GetSkydiveRetryAfter(ctx, 1)
	require.NoError(t, err)
	require.Equal(t, 20*time.Second, wait)
}
