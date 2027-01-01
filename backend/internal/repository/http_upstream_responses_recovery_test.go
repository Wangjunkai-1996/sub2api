package repository

import (
	"io"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestResponsesProxyBurstRecovery(t *testing.T) {
	cfg := newOpenAIHTTP2BodyFallbackTestService(2).resolveOpenAIHTTP2Settings()
	state := new(openAIHTTP2FallbackState)
	now := time.Unix(1800000000, 0)
	for i := range 8 {
		if i == 1 {
			state.settle(now, cfg, 0, true, false)
		}
		event, _ := state.settle(now, cfg, 0, false, true)
		require.Equal(t, i == 1, event == "fallback")
	}
	for i, want := range []int{600, 1200, 2400, 4800, 4800} {
		// Simulate the two observed bursts without real-time waits. Even after
		// the deadline a full concurrent batch receives only one H2 permit.
		require.Equal(t, now.Add(time.Duration(want)*time.Second), state.fallbackUntil)
		mode, _ := state.admit(state.fallbackUntil.Add(-time.Millisecond))
		require.Equal(t, upstreamProtocolModeOpenAIH1Fallback, mode)
		now = state.fallbackUntil.Add(20 * time.Second)
		var wg sync.WaitGroup
		var probes atomic.Int32
		for range 64 {
			wg.Go(func() {
				mode, _ := state.admit(now)
				if mode == upstreamProtocolModeOpenAIProbe {
					probes.Add(1)
				} else if mode != upstreamProtocolModeOpenAIH1Fallback {
					t.Error(mode)
				}
			})
		}
		wg.Wait()
		require.EqualValues(t, 1, probes.Load())
		state.settle(now, cfg, uint64(i), true, false)
		require.Equal(t, 1, state.recovery.active)
		event, _ := state.settle(now, cfg, uint64(i+1), false, true)
		require.Equal(t, "fallback", event)
	}
}

func TestResponsesProxyRecoveryStages(t *testing.T) {
	cfg := newOpenAIHTTP2BodyFallbackTestService(1).resolveOpenAIHTTP2Settings()
	state := new(openAIHTTP2FallbackState)
	now := time.Now()
	_, now = state.settle(now, cfg, 0, false, true)
	for _, limit := range []int{1, 2, 4} {
		require.Equal(t, limit, state.recovery.limit)
		for range 2 * limit {
			mode, epoch := state.admit(now)
			require.Equal(t, upstreamProtocolModeOpenAIProbe, mode)
			state.settle(now, cfg, epoch, true, false)
		}
		require.Equal(t, limit, state.recovery.limit, "success count cannot bypass soak time")
		for range limit {
			mode, _ := state.admit(now)
			require.Equal(t, upstreamProtocolModeOpenAIProbe, mode)
		}
		now = now.Add(30 * time.Second)
		for range limit {
			mode, _ := state.admit(now)
			require.Equal(t, upstreamProtocolModeOpenAIH1Fallback, mode)
			state.settle(now, cfg, 1, true, false)
		}
	}
	mode, epoch := state.admit(now)
	require.Equal(t, upstreamProtocolModeOpenAIH2, mode)
	event, until := state.settle(now, cfg, epoch, false, true)
	require.Equal(t, "fallback", event)
	require.Equal(t, now.Add(2*cfg.fallbackTTL), until)
}

func TestResponsesProxyPolicyIsolation(t *testing.T) {
	svc := newOpenAIHTTP2BodyFallbackTestService(1)
	cfg := &svc.cfg.Gateway.OpenAIHTTP2
	cfg.HTTP1RouteIDs = []int64{1}
	cfg.RecoveryRouteIDs = []int64{2}
	const proxy = "http://proxy.test:8080"
	const h2 = upstreamProtocolModeOpenAIH2
	const h1 = upstreamProtocolModeOpenAIH1Fallback
	test := func(id int64, proxy, want string) *service.ResponsesAttempt {
		p := &service.ResponsesAttempt{RouteID: id}
		_, parsed, err := normalizeProxyURL(proxy)
		if proxy == "direct" {
			parsed = nil
		} else {
			require.NoError(t, err)
		}
		require.Equal(t, want, svc.protocolForAttempt(service.HTTPUpstreamProfileOpenAI, proxy, parsed, p))
		return p
	}
	test(1, proxy, h1)
	test(1, "direct", h2)
	test(1, "socks5://proxy", h2)
	p := test(2, proxy, h2)
	p.Report("", io.ErrUnexpectedEOF)

	test(2, proxy, h1)
	test(3, proxy, h2)
	test(2, "http://other", h2)
	state := svc.getOrCreateOpenAIHTTP2FallbackState("responses:" + proxy)
	state.fallbackUntil = time.Now().Add(-time.Second)
	p = test(2, proxy, upstreamProtocolModeOpenAIProbe)
	test(2, proxy, h1)
	p.Report("", nil)

	require.Zero(t, state.recovery.successes)
	require.Zero(t, state.recovery.active)
	// A cancelled read above releases its slot. A clean but truncated
	// probe below immediately restarts cooldown instead of flooding H2.
	p = test(2, proxy, upstreamProtocolModeOpenAIProbe)
	p.Report("missing", nil)
	test(2, proxy, h1)
	require.Equal(t, 2, state.recovery.penalty)
	require.NotEqual(t, buildCacheKey("", proxy, 2, h2), buildCacheKey("", proxy, 2, upstreamProtocolModeOpenAIProbe))
}
