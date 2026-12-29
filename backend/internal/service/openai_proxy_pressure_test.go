//go:build unit

package service

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

func TestOpenAIProxyPressureSnapshot(t *testing.T) {
	path := filepath.Join(t.TempDir(), "snapshot.json")
	now := time.Now()
	require.NoError(t, os.WriteFile(path, []byte(fmt.Sprintf(`{"version":1,"timestamp":%d,"gateways":[{"host":"shared","ports":[32205,32215],"pressure":true},{"host":"other","ports":[32205],"pressure":false}]}`, now.Unix())), 0600))
	var c proxyEOFCircuit
	c.pressure.latest.Store(readGatewayPressure(path))
	require.Nil(t, c.pressure.active(now))
	c.pressure.path = path
	c.pressure.next.Store(now.Unix() + 60)
	p := proxySelectionFrom(c.selectionContext(t.Context()))
	require.NotNil(t, p)
	for _, port := range []int{32205, 32215} {
		proxy := &Proxy{Host: "SHARED", Port: port}
		require.True(t, p.avoid(77, proxy, false))
		require.False(t, p.avoid(77, proxy, true))
		require.False(t, p.avoid(78, &Proxy{Host: "other", Port: port}, false))
	}
	require.Nil(t, c.pressure.active(now.Add(31*time.Second)))
	require.Nil(t, c.pressure.active(now.Add(-2*time.Second)))
	for _, bad := range []string{"bad", "{}", `{"version":1,"gateways":[{"pressure":true,"host":"shared","ports":[0]}]}`} {
		require.NoError(t, os.WriteFile(path, []byte(bad), 0600))
		require.Nil(t, readGatewayPressure(path))
	}
}

func TestOpenAIProxyEOFFailoverBeforeThreshold(t *testing.T) {
	resetOpenAIAdvancedSchedulerSettingCacheForTest()
	t.Cleanup(resetOpenAIAdvancedSchedulerSettingCacheForTest)
	makeAccount := func(id, proxy int64, priority int) Account {
		return Account{ID: id, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 1, Priority: priority, ProxyID: &proxy, Proxy: &Proxy{ID: proxy, Status: StatusActive, Protocol: "http", Host: "example.invalid", Port: int(proxy)}}
	}
	a, b, d := makeAccount(1, 333, 1), makeAccount(2, 333, 1), makeAccount(3, 555, 5)
	g := &OpenAIGatewayService{cfg: &config.Config{}, accountRepo: schedulerTestOpenAIAccountRepo{accounts: []Account{a, b, d}}, concurrencyService: NewConcurrencyService(schedulerTestConcurrencyCache{})}
	ctx := WithOpenAIModelDispatchBudget(t.Context())
	g.observeProxyEOF(ctx, &a, io.ErrUnexpectedEOF)
	c := &g.getOpenAIProxyStreamCircuit().sharedEOF
	require.False(t, c.blocked(333, time.Now()))
	pick := func(ctx context.Context, exclude map[int64]struct{}) int64 {
		sel, _, err := g.SelectAccountWithScheduler(ctx, nil, "", "", "gpt-5.1", exclude, OpenAIUpstreamTransportAny, false)
		if err != nil {
			require.ErrorIs(t, err, ErrNoAvailableAccounts)
			return 0
		}
		defer sel.ReleaseFunc()
		return sel.Account.ID
	}
	require.EqualValues(t, 3, pick(ctx, map[int64]struct{}{1: {}}))
	require.EqualValues(t, 2, pick(ctx, map[int64]struct{}{1: {}, 3: {}}), "only remaining exit, below threshold")
	for _, id := range []int64{4, 5} {
		next := makeAccount(id, 333, 1)
		g.observeProxyEOF(ctx, &next, io.ErrUnexpectedEOF)
	}
	require.False(t, c.blocked(333, time.Now()))
	require.Zero(t, pick(ctx, map[int64]struct{}{1: {}, 3: {}}), "three failed accounts on one exit, stop")
	require.EqualValues(t, 2, pick(t.Context(), map[int64]struct{}{1: {}, 3: {}}))
	now := time.Now().Unix()
	c.pressure.path = "test"
	c.pressure.next.Store(now + 60)
	c.pressure.latest.Store(&pressureSnapshot{timestamp: now, endpoints: map[string]bool{"example.invalid:333": true}})
	require.EqualValues(t, 3, pick(t.Context(), map[int64]struct{}{1: {}}))
	require.EqualValues(t, 2, pick(t.Context(), map[int64]struct{}{1: {}, 3: {}}))
	require.False(t, g.isOpenAIProxyStreamQuarantined(t.Context(), &a))
}

func TestOpenAIProxyEOFExplicitRecoveryIsIndependent(t *testing.T) {
	g := &OpenAIGatewayService{}
	a := openAISchedulerEgressOverflowAccount(40001, 120)
	recovery := &openAIWS429Recovery{accountID: a.ID}
	recovery.current.Store(&openAIWS429RecoveryTurn{attempt: &OpenAI429Attempt{probe: true}})
	ctx := context.WithValue(WithOpenAIModelDispatchBudget(t.Context()), openAIWS429RecoveryContextKey{}, recovery)
	g.observeProxyEOF(ctx, &a, io.ErrUnexpectedEOF)
	c := &g.getOpenAIProxyStreamCircuit().sharedEOF
	require.Empty(t, c.entries)
	require.Nil(t, proxySelectionFrom(c.selectionContext(ctx)))
}

func TestOpenAIProxyPressureRefreshAndDeletion(t *testing.T) {
	file := filepath.Join(t.TempDir(), "pressure.json")
	now := time.Now()
	require.NoError(t, os.WriteFile(file, []byte(fmt.Sprintf(`{"version":1,"timestamp":%d,"gateways":[{"host":"local","ports":[32101],"pressure":true}]}`, now.Unix())), 0600))
	p := &gatewayPressure{path: file}
	for range 20 {
		go p.active(now)
	}
	require.Eventually(t, func() bool { return p.active(now)["local:32101"] }, time.Second, time.Millisecond)
	require.NoError(t, os.Remove(file))
	require.Eventually(t, func() bool { return len(p.active(now.Add(5*time.Second))) == 0 }, time.Second, time.Millisecond)
}
