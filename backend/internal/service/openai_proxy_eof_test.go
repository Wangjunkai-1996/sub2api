//go:build unit

package service

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestOpenAIProxyEOFWindow(t *testing.T) {
	var c proxyEOFCircuit
	base := time.Now()
	for i := range 10 {
		require.False(t, c.record(71, int64(1+i%2), base))
	}
	now := base.Add(6 * time.Second)
	for _, id := range []int64{3, 4, 4, 5} {
		require.False(t, c.record(71, id, now))
	}
	require.True(t, c.record(71, 3, now))
	require.False(t, c.blocked(72, now))
	require.True(t, c.blocked(71, now))
	require.False(t, c.record(71, 6, now.Add(9*time.Second)))
	require.False(t, c.blocked(71, now.Add(10*time.Second)))
	for id := range int64(proxyEOFMaxEntries + 2) {
		c.record(id+1, 1, now)
	}
	require.LessOrEqual(t, len(c.entries), proxyEOFMaxEntries)
	c.record(12345, 1, now.Add(time.Minute))
	require.Contains(t, c.entries, int64(12345))
}

func TestOpenAIProxyEOFActualRouteAndNoHTTPStatus(t *testing.T) {
	g := &OpenAIGatewayService{}
	ctx := t.Context()
	primary, selected := int64(7), int64(92)
	a := &Account{Platform: PlatformOpenAI, ProxyID: &primary, SelectedEgress: &ResolvedAccountEgress{BindingID: "x", RouteID: 8},
		EgressBindings: []AccountEgressBinding{{BindingID: "x", RouteID: 8, Route: &EgressRoute{Kind: EgressRouteKindProxy, ProxyID: &selected}}}}
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	for id := int64(1); id <= 6; id++ {
		a.ID = id
		g.observeProxyEOF(canceled, a, io.ErrUnexpectedEOF)
		g.observeProxyEOF(ctx, a, io.EOF)
		g.observeProxyEOF(ctx, a, context.DeadlineExceeded)
		g.observeProxyEOF(ctx, a, fmt.Errorf("429"))
	}
	circuit := &g.getOpenAIProxyStreamCircuit().sharedEOF
	require.Empty(t, circuit.entries)
	for id := int64(1); id <= 5; id++ {
		a.ID = id
		g.observeProxyEOF(ctx, a, fmt.Errorf("POST: %w", io.ErrUnexpectedEOF))
	}
	require.True(t, circuit.blocked(selected, time.Now()))
	require.False(t, circuit.blocked(primary, time.Now()))
}

type proxyEOFUpstream struct{ queuedHTTPUpstream }

func (*proxyEOFUpstream) Do(*http.Request, string, int64, int) (*http.Response, error) {
	return nil, io.ErrUnexpectedEOF
}

func TestOpenAIProxyEOFPreferenceAndLastResort(t *testing.T) {
	resetOpenAIAdvancedSchedulerSettingCacheForTest()
	t.Cleanup(resetOpenAIAdvancedSchedulerSettingCacheForTest)
	makeAccount := func(id, proxy int64, priority int) Account {
		return Account{ID: id, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 1, Priority: priority, ProxyID: &proxy, Proxy: &Proxy{ID: proxy, Status: StatusActive, Protocol: "http", Host: "example.invalid", Port: 3128}}
	}
	a, b := makeAccount(1, 333, 1), makeAccount(2, 555, 5)
	g := &OpenAIGatewayService{cfg: &config.Config{}, httpUpstream: &proxyEOFUpstream{}, accountRepo: schedulerTestOpenAIAccountRepo{accounts: []Account{a, b}}, concurrencyService: NewConcurrencyService(schedulerTestConcurrencyCache{})}
	ctx := WithOpenAIModelDispatchBudget(t.Context())
	for id := int64(10); id <= 14; id++ {
		failed := makeAccount(id, 333, 1)
		req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://example.invalid", nil)
		require.NoError(t, err)
		_, err = g.doOpenAIUpstream(req, "http://example.invalid:3128", &failed)
		require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	}
	require.True(t, g.getOpenAIProxyStreamCircuit().sharedEOF.blocked(333, time.Now()))
	require.False(t, g.isOpenAIProxyStreamQuarantined(t.Context(), &a), "background review unaffected")
	pick := func(c context.Context, excluded map[int64]struct{}) int64 {
		sel, _, err := g.SelectAccountWithScheduler(c, nil, "", "", "gpt-5.1", excluded, OpenAIUpstreamTransportAny, false)
		if err != nil {
			require.ErrorIs(t, err, ErrNoAvailableAccounts)
			return 0
		}
		defer sel.ReleaseFunc()
		return sel.Account.ID
	}
	require.EqualValues(t, 2, pick(ctx, nil))
	require.Zero(t, pick(ctx, map[int64]struct{}{2: {}}), "no repeat failover on the same broken proxy")
	require.EqualValues(t, 1, pick(WithOpenAIModelDispatchBudget(t.Context()), map[int64]struct{}{2: {}}))
}

func TestOpenAIProxyEOFRecoveryRamp(t *testing.T) {
	var c proxyEOFCircuit
	now := time.Now()
	for id := int64(1); id <= 5; id++ {
		c.record(8, id, now)
	}
	for _, tt := range []struct {
		offset  time.Duration
		allowed int
	}{{0, 0}, {10 * time.Second, 1}, {15 * time.Second, 4}, {20 * time.Second, 8}} {
		count := 0
		for ticket := range uint64(8) {
			if !c.withhold(8, now.Add(tt.offset), ticket) {
				count++
			}
		}
		require.Equal(t, tt.allowed, count)
	}
	require.True(t, c.record(8, 10, now.Add(11*time.Second)))
	require.True(t, c.blocked(8, now.Add(20*time.Second)))
}

func TestOpenAIProxyEOFRequestIsolation(t *testing.T) {
	resetOpenAIAdvancedSchedulerSettingCacheForTest()
	t.Cleanup(resetOpenAIAdvancedSchedulerSettingCacheForTest)
	a := openAISchedulerEgressOverflowAccount(40001, 120)
	b := openAISchedulerEgressOverflowAccount(40002, 120)
	second := b.EgressBindings[0]
	second.IsPrimary = false
	second.Position = 1
	second.AccountID = a.ID
	second.BindingID = StableAccountEgressBindingID(a.ID, second.RouteID)
	a.EgressBindings = append(a.EgressBindings, second)
	primary := a.EgressBindings[0]
	g, cache := newOpenAISchedulerEgressOverflowService(t, []Account{a}, 1, func(ctx context.Context, r AccountEgressCacheAcquireRequest, i int) (AccountEgressAcquireResult, error) {
		require.True(t, r.ExcludedBindingIDs[primary.BindingID])
		require.False(t, r.ExcludedBindingIDs[second.BindingID])
		c := r.Config.Candidates[1]
		return AccountEgressAcquireResult{Status: AccountEgressStatusAcquired, BindingID: c.BindingID, RouteID: c.RouteID, IdentityID: c.IdentityID, ConfigVersion: r.Config.Version, AuthorityRevision: r.Config.AuthorityRevision, LeaseID: r.LeaseID, ActiveTotal: 1, EffectiveCapacity: 2}, nil
	})
	c := &g.getOpenAIProxyStreamCircuit().sharedEOF
	ctx := WithOpenAIModelDispatchBudget(t.Context())
	g.observeProxyEOF(ctx, &a, io.ErrUnexpectedEOF)
	require.False(t, c.blocked(*a.ProxyID, time.Now()))
	p := proxySelectionFrom(c.selectionContext(ctx))
	require.True(t, p.avoid(*a.ProxyID, a.Proxy, false))
	require.False(t, p.avoid(*a.ProxyID, a.Proxy, true))
	require.Nil(t, proxySelectionFrom(c.selectionContext(t.Context())))
	require.Empty(t, excludedProxyBindings(c.selectionContext(ctx), &a, primary.BindingID))
	for i := 0; i < 2; i++ {
		if i == 1 {
			for id := int64(1); id <= 5; id++ {
				c.record(*a.ProxyID, id, time.Now())
			}
			ctx = WithOpenAIModelDispatchBudget(t.Context())
		}
		sel, _, err := g.SelectAccountWithScheduler(WithPreferredAccountEgressBinding(ctx, primary.BindingID), nil, "", "", "gpt-5.1", nil, OpenAIUpstreamTransportAny, false)
		require.NoError(t, err)
		require.Equal(t, second.BindingID, sel.Account.SelectedEgress.BindingID)
		sel.ReleaseFunc()
	}
	n, _, _, _ := cache.counts()
	require.EqualValues(t, 2, n)
}

func TestOpenAIProxyEOFChatNoDispatchChanges(t *testing.T) {
	ctx := WithOpenAIProxyEOFTracking(t.Context())
	require.False(t, HasOpenAIModelDispatchBudget(ctx))
	g := &OpenAIGatewayService{}
	c := &g.getOpenAIProxyStreamCircuit().sharedEOF
	a := openAISchedulerEgressOverflowAccount(40001, 120)
	for _, id := range []int64{1, 1, 2, 2, 3} {
		a.ID = id
		g.observeProxyEOF(ctx, &a, io.ErrUnexpectedEOF)
		policy := proxySelectionFrom(c.selectionContext(WithOpenAIProxyEOFTracking(ctx)))
		require.True(t, policy.avoid(*a.ProxyID, a.Proxy, false))
		require.False(t, policy.avoid(*a.ProxyID+1, a.Proxy, false))
		require.Equal(t, id == 3, policy.avoid(*a.ProxyID, a.Proxy, true))
	}
	require.True(t, c.blocked(*a.ProxyID, time.Now()))
}
