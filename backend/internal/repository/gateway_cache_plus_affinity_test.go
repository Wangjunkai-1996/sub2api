package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestOpenAIPlusAffinityRedis(t *testing.T) {
	mr := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	cache := NewGatewayCache(client).(service.OpenAIPlusAffinityCache)
	ctx := context.Background()
	remember := func(session string, id int64) {
		t.Helper()
		require.NoError(t, cache.RememberOpenAIPlusAccount(ctx, session, id))
	}
	load := func(g int64, session string) service.OpenAIPlusAffinity {
		t.Helper()
		prefs, err := cache.LoadOpenAIPlusAffinity(ctx, g, session, []int64{1, 2, 3, 4})
		require.NoError(t, err)
		return prefs
	}
	remember("A", 1)
	require.Empty(t, load(10, "A").Protected)
	require.True(t, load(20, "B").Protected[1])
	require.True(t, load(10, "").Protected[1])
	mr.FastForward(14 * time.Second)
	require.True(t, load(10, "B").Protected[1])
	remember("A", 1)
	mr.FastForward(14 * time.Second)
	require.True(t, load(10, "B").Protected[1])
	mr.FastForward(time.Second)
	require.Empty(t, load(10, "B").Protected)
	require.Equal(t, []int64{1}, load(10, "A").Recent)

	// Borrowed account must keep B's new protection when A changes accounts.
	remember("B", 1)
	remember("A", 2)
	require.Equal(t, map[int64]bool{1: true}, load(10, "A").Protected)
	remember("A", 3)
	remember("A", 4)
	remember("A", 2)
	require.Equal(t, []int64{2, 4, 3}, load(10, "A").Recent)
	require.Equal(t, map[int64]bool{2: true}, load(10, "B").Protected)
	require.NoError(t, cache.PauseOpenAIPlusProtection(ctx, 10))
	require.Empty(t, load(10, "B").Protected)
	require.True(t, load(20, "B").Protected[2])
	require.Equal(t, []int64{1}, load(10, "B").Recent)
	mr.FastForward(29 * time.Second)
	remember("A", 2)
	require.Empty(t, load(10, "B").Protected)
	mr.FastForward(time.Second)
	require.True(t, load(10, "B").Protected[2])

	// Refreshing a different account must not extend an old member's 5 min window.
	require.NoError(t, client.ZAdd(ctx, plusRecentPrefix+"A", redis.Z{Member: "3", Score: float64(time.Now().Add(-5 * time.Minute).UnixMicro())}).Err())
	require.Equal(t, []int64{2, 4}, load(10, "A").Recent)
	mr.FastForward(5 * time.Minute)
	require.Empty(t, load(10, "A").Recent)
}
