//go:build unit

package service

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type observationTestCache struct {
	selectionRecoveryTestCache
	samples   []OpenAIConcurrencySample
	failStats bool
}

func (c *observationTestCache) ObserveOpenAIConcurrency(_ context.Context, _ int64, s OpenAIConcurrencySample) (int, error) {
	c.samples = append(c.samples, s)
	if c.failStats {
		return 0, errors.New("stats unavailable")
	}
	return 41, nil
}

func TestOpenAIConcurrencyUsageLimitWithoutReset(t *testing.T) {
	c := &observationTestCache{}
	a, _, err := NewConcurrencyService(c).BeginOpenAI429Attempt(t.Context(), 1, "")
	require.NoError(t, err)
	require.NotNil(t, a)
	defer a.Release()
	account := &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeOAuth, OpenAI429Attempt: a}
	(&OpenAIGatewayService{}).handleOpenAIAccountUpstreamError(t.Context(), account, http.StatusTooManyRequests, nil, []byte(`{"error":{"code":"usage_limit_reached"}}`), "model-a")
	require.Len(t, c.samples, 2)
	require.Equal(t, OpenAIConcurrencySample{Kind: "quota_reset", Start: 41, Model: "model-a"}, c.samples[1])
}

func TestOpenAIConcurrencyObservation(t *testing.T) {
	c := &observationTestCache{}
	svc := NewConcurrencyService(c)
	ctx := context.Background()
	begin := func() *OpenAI429Attempt {
		a, delay, err := svc.BeginOpenAI429Attempt(ctx, 1, "")
		require.NoError(t, err)
		require.Zero(t, delay)
		require.NotNil(t, a)
		return a
	}
	a := begin()
	a.ObserveSuccess(&OpenAIForwardResult{ClientDisconnect: true}, nil)
	a.ObserveSuccess(&OpenAIForwardResult{UpstreamTerminalEvent: "response.failed"}, nil)
	a.ObserveSuccess(&OpenAIForwardResult{}, errors.New("upstream"))
	require.Len(t, c.samples, 1)
	a.ObserveSuccess(&OpenAIForwardResult{}, nil)
	a.ObserveSuccess(&OpenAIForwardResult{}, nil)
	require.Len(t, c.samples, 2)
	require.Equal(t, OpenAIConcurrencySample{Kind: "success", Start: 41}, c.samples[1])
	a = begin()
	account := &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeOAuth, OpenAI429Attempt: a, Concurrency: 50}
	gateway := &OpenAIGatewayService{}
	gateway.handleOpenAIAccountUpstreamError(ctx, account, http.StatusTooManyRequests, http.Header{"Retry-After": {"15"}}, nil, "model-a")
	a.ObserveSuccess(&OpenAIForwardResult{}, nil)
	require.Len(t, c.samples, 4)
	require.Equal(t, OpenAIConcurrencySample{Kind: "transient", Start: 41, Model: "model-a", RetryAfterMS: 15000}, c.samples[3])
	require.Equal(t, 50, account.Concurrency)
	c.failStats = true
	a = begin()
	require.Zero(t, a.startConcurrency)
	c.deferred = map[int64]time.Duration{1: time.Second}
	denied, _, err := svc.BeginOpenAI429Attempt(ctx, 1, "")
	require.NoError(t, err)
	require.Nil(t, denied)
	require.Len(t, c.samples, 5)
}

func TestOpenAIConcurrencyWSObservesEachTurnOnce(t *testing.T) {
	c := &observationTestCache{}
	gateway := &OpenAIGatewayService{concurrencyService: NewConcurrencyService(c)}
	account := &Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeOAuth}
	_, hooks, release, err := gateway.withOpenAIWS429Recovery(context.Background(), account, nil)
	require.NoError(t, err)
	defer release()
	hooks.AfterTurn(1, &OpenAIForwardResult{}, nil)
	require.NoError(t, hooks.BeforeTurn(2))
	hooks.AfterTurn(1, &OpenAIForwardResult{}, nil)
	hooks.AfterTurn(2, &OpenAIForwardResult{UpstreamTerminalEvent: "response.failed"}, nil)
	require.Len(t, c.samples, 3)
	require.Equal(t, "start", c.samples[0].Kind)
	require.Equal(t, "success", c.samples[1].Kind)
	require.Equal(t, "start", c.samples[2].Kind)
}
