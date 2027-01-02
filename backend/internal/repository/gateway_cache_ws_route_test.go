package repository

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestWSReconnectRedisAtomicRoute(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	c := NewGatewayCache(rdb).(service.OpenAIWSSessionRouteCache)
	k := service.OpenAIWSSessionRouteKeys{Account: "a", Route: "r", Revision: "v", OwnerWindow: "scope"}
	const group = 7
	require.NoError(t, rdb.Set(ctx, buildOpenAIResponsesSessionWindowKey(group, k.OwnerWindow), "owner-1", time.Hour).Err())
	// Upgrade an unversioned pair, preserving IDs outside Lua's exact integer range.
	a := service.OpenAIWSSessionRoute{AccountID: 9007199254740993, RouteID: 71, Owner: "owner-1"}
	require.NoError(t, rdb.Set(ctx, buildSessionKey(group, k.Account), a.AccountID, time.Hour).Err())
	require.NoError(t, rdb.Set(ctx, buildSessionKey(group, k.Route), a.RouteID, time.Hour).Err())
	read := func() service.OpenAIWSSessionRoute {
		r, err := c.ReadOpenAIWSSessionRoute(ctx, group, k)
		require.NoError(t, err)
		return r
	}
	require.Equal(t, a, read())
	var wg sync.WaitGroup
	var won [2]bool
	var errs [2]error
	for i, id := range []string{"B", "C"} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			claimed := a
			claimed.Owner = id
			won[i], errs[i] = c.CompareAndSwapOpenAIWSSessionRoute(ctx, group, k, a, claimed, time.Minute)
		}()
	}
	wg.Wait()
	require.NoError(t, errs[0])
	require.NoError(t, errs[1])
	require.NotEqual(t, won[0], won[1])
	p := read()
	require.Contains(t, []string{"B", "C"}, p.Owner)
	require.Equal(t, a.AccountID, p.AccountID)
	b := service.OpenAIWSSessionRoute{AccountID: 2, RouteID: 8, Revision: "native/2:8/success", Owner: p.Owner}
	require.NoError(t, rdb.Set(ctx, buildOpenAIResponsesSessionWindowKey(group, k.OwnerWindow), "new-owner", time.Hour).Err())
	ok, err := c.CompareAndSwapOpenAIWSSessionRoute(ctx, group, k, p, b, time.Minute)
	require.NoError(t, err)
	require.False(t, ok)
	p.Owner = "new-owner"
	b.Owner = p.Owner
	require.Equal(t, p, read())
	ok, err = c.CompareAndSwapOpenAIWSSessionRoute(ctx, group, k, p, b, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	require.Equal(t, b, read())
	ok, err = c.CompareAndSwapOpenAIWSSessionRoute(ctx, group, k, p, a, time.Minute)
	require.NoError(t, err)
	require.False(t, ok)
	require.Equal(t, b, read())
	empty, err := c.ReadOpenAIWSSessionRoute(ctx, group+1, k)
	require.NoError(t, err)
	require.Zero(t, empty)
	mr.FastForward(service.OpenAIWSRouteOwnerTTL + time.Second)
	b.Owner = ""
	require.Equal(t, b, read(), "owner expiry must not erase the last successful binding")
	mr.FastForward(2 * time.Minute)
	require.Zero(t, read())
	require.NoError(t, rdb.Set(ctx, buildSessionKey(group, k.Account), "2", time.Minute).Err())
	_, err = c.ReadOpenAIWSSessionRoute(ctx, group, k)
	require.Error(t, err)
	mr.SetError("ERR unavailable")
	_, err = c.ReadOpenAIWSSessionRoute(ctx, group, k)
	require.Error(t, err)
}

func TestWSReconnectStaleWriterAndExpiry(t *testing.T) {
	ctx := context.Background()
	mr := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: mr.Addr()})
	defer rdb.Close()
	first := NewGatewayCache(rdb).(service.OpenAIWSSessionRouteCache)
	second := NewGatewayCache(rdb).(service.OpenAIWSSessionRouteCache)
	k := service.OpenAIWSSessionRouteKeys{Account: "a", Route: "r", Revision: "v", OwnerWindow: "thread"}
	var empty service.OpenAIWSSessionRoute
	a := service.OpenAIWSSessionRoute{Owner: "A"}
	swap := func(c service.OpenAIWSSessionRouteCache, old, next service.OpenAIWSSessionRoute, want bool) {
		ok, err := c.CompareAndSwapOpenAIWSSessionRoute(ctx, 7, k, old, next, time.Minute)
		require.NoError(t, err)
		require.Equal(t, want, ok)
	}
	swap(first, empty, a, true)
	swap(second, empty, service.OpenAIWSSessionRoute{Owner: "B"}, false)
	success := service.OpenAIWSSessionRoute{AccountID: 1, RouteID: 2, Revision: "native/1:2/first", Owner: "A"}
	swap(first, a, success, true)
	unknown := success
	unknown.Revision = "unconfirmed/second"
	swap(first, success, unknown, true)
	mr.FastForward(service.OpenAIWSRouteOwnerTTL + time.Second)
	swap(first, unknown, success, false)
	observed, err := second.ReadOpenAIWSSessionRoute(ctx, 7, k)
	require.NoError(t, err)
	unknown.Owner = ""
	require.Equal(t, unknown, observed)
	next := observed
	next.Owner = "replacement"
	swap(second, observed, next, true)
	swap(first, success, success, false)
	ok, err := first.CompareAndDeleteOpenAIResponsesSessionWindow(ctx, 7, k.OwnerWindow, []byte("A"))
	require.NoError(t, err)
	require.False(t, ok)
	current, err := second.ReadOpenAIWSSessionRoute(ctx, 7, k)
	require.NoError(t, err)
	require.Equal(t, next, current)
}
