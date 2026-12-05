package repository

import (
	"context"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestCodexReceiptsAndFallbackAcrossInstances(t *testing.T) {
	server := miniredis.RunT(t)
	instance := func() *gatewayCache {
		client := redis.NewClient(&redis.Options{Addr: server.Addr()})
		t.Cleanup(func() { _ = client.Close() })
		return &gatewayCache{rdb: client}
	}
	a, b := instance(), instance()
	ctx := context.Background()
	const ttl = time.Hour
	require.NoError(t, a.CommitCodexState(ctx, "resp:A", "a", "head", "", "A", ttl))
	start := make(chan struct{})
	done := make(chan error, 2)
	go func() { <-start; done <- a.CommitCodexState(ctx, "resp:B", "b", "head", "A", "B", ttl) }()
	go func() { <-start; done <- b.CommitCodexState(ctx, "resp:C", "c", "head", "A", "C", ttl) }()
	close(start)
	require.NoError(t, <-done)
	require.NoError(t, <-done)
	for key, expected := range map[string]string{"resp:A": "a", "resp:B": "b", "resp:C": "c", "head": "!"} {
		value, err := a.ReadCodexState(ctx, key)
		require.NoError(t, err)
		require.Equal(t, expected, value)
	}
	server.FastForward(time.Minute)
	require.NoError(t, b.CommitCodexState(ctx, "resp:B", "b", "head", "A", "B", ttl))
	require.Error(t, b.CommitCodexState(ctx, "resp:B", "other-owner", "head", "A", "B", ttl))
	require.Equal(t, ttl-time.Minute, server.TTL(codexStatePrefix+"resp:B"))
	active, err := a.CodexHTTPFallback(ctx, "thread:1", true, ttl)
	require.NoError(t, err)
	require.True(t, active)
	active, err = b.CodexHTTPFallback(ctx, "thread:1", false, ttl)
	require.NoError(t, err)
	require.True(t, active)
	active, err = b.CodexHTTPFallback(ctx, "thread:2", false, ttl)
	require.NoError(t, err)
	require.False(t, active)
	server.FastForward(ttl)
	active, err = b.CodexHTTPFallback(ctx, "thread:1", false, ttl)
	require.NoError(t, err)
	require.False(t, active)
}
