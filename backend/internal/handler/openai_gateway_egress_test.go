package handler

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestShouldHoldOpenAIWSPoolLeaseUsesActualSelectionLease(t *testing.T) {
	release := func() {}
	require.False(t, shouldHoldOpenAIWSPoolLease(nil, release))
	require.False(t, shouldHoldOpenAIWSPoolLease(&service.AccountSelectionResult{}, release))
	require.False(t, shouldHoldOpenAIWSPoolLease(&service.AccountSelectionResult{
		Egress: &service.ResolvedAccountEgress{},
	}, release))
	require.False(t, shouldHoldOpenAIWSPoolLease(&service.AccountSelectionResult{
		Egress: &service.ResolvedAccountEgress{Lease: &service.AccountEgressLease{}},
	}, nil))
	require.True(t, shouldHoldOpenAIWSPoolLease(&service.AccountSelectionResult{
		Egress: &service.ResolvedAccountEgress{Lease: &service.AccountEgressLease{}},
	}, release))
}

func TestOpenAIWSAccountSlotWaitPlanUsesSelectedIdentity(t *testing.T) {
	cache := &countTokensLegacyEgressCacheStub{helperConcurrencyCacheStub: &helperConcurrencyCacheStub{accountSeq: []bool{true, true}}}
	h := &OpenAIGatewayHandler{
		concurrencyHelper: NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Millisecond),
	}
	admission := &service.LegacyAccountEgressAdmission{AccountID: 101, IdentityID: "301"}
	selection := &service.AccountSelectionResult{
		Account:  &service.Account{ID: 101, Concurrency: 1, LegacyEgressAdmission: admission},
		WaitPlan: &service.AccountWaitPlan{AccountID: 101, MaxConcurrency: 1},
	}

	ctx, err := h.acquireOpenAIWSAccountSlot(context.Background(), selection)
	require.NoError(t, err)
	require.True(t, selection.Acquired)
	require.NotNil(t, admission.Lease)
	require.NotNil(t, selection.ReleaseFunc)
	selection.ReleaseFunc()

	release, acquired, err := h.concurrencyHelper.TryAcquireAccountSlot(ctx, selection.Account.ID, 1)
	require.NoError(t, err)
	require.True(t, acquired)
	release()
	cache.mu.Lock()
	defer cache.mu.Unlock()
	require.Equal(t, []string{"301", "301"}, cache.legacyIdentityIDs)
	require.Equal(t, 2, cache.legacyReleaseCalls)
	require.Zero(t, cache.accountAcquireCalls)
}
