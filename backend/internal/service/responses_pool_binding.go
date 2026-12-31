package service

import (
	"context"
	"net/http"
	"slices"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

// RequiresOpenAIResponsesBinding distinguishes an admitted continuation from
// an independent POST that merely owns the thread for this request.
func RequiresOpenAIResponsesBinding(ctx context.Context) bool {
	r := openAIHTTPRoute(ctx)
	return r != nil && r.requiresBoundSelection()
}

// CheckForeignResponsesRoute checks the same admission snapshot even if a
// platform decision removed OpenAI. Do not claim a writer for unrelated work.
func (s *OpenAIGatewayService) CheckForeignResponsesRoute(ctx context.Context, c *gin.Context, frame []byte) error {
	if c == nil || c.Request == nil || c.Request.Method != http.MethodPost ||
		c.Request.URL.Path != openAIResponsesEndpoint || gjson.GetBytes(frame, "stream").Type != gjson.True {
		return nil
	}
	checked, err := s.withResponsesRoute(ctx, c, frame, true)
	if err != nil {
		return err
	}
	if RequiresOpenAIResponsesBinding(checked) {
		return ErrOpenAIWSReconnectRejected
	}
	return nil
}

func foreignResponsesBlocked(ctx context.Context, c *gin.Context) bool {
	return RequiresOpenAIResponsesBinding(ctx) ||
		(c != nil && c.Request != nil && RequiresOpenAIResponsesBinding(c.Request.Context()))
}

// A selection-local constraint. Ordinary composite requests and unrelated
// OpenAI API-key fallbacks must retain their existing candidate set.
type boundResponsesPoolKey struct{}

func isBoundResponsesCandidate(ctx context.Context, account *Account) bool {
	if ctx == nil || ctx.Value(boundResponsesPoolKey{}) == nil {
		return true
	}
	return account != nil && account.IsOpenAIOAuth() && account.EgressMode == EgressModePool &&
		accountSupportsEgressPoolRuntime(account)
}

func boundResponsesPlatformAllowed(ctx context.Context) bool {
	if compositePoolPlatformDenied(ctx, PlatformOpenAI) {
		return false
	}
	if forced, _ := ctx.Value(ctxkey.ForcePlatform).(string); forced != "" && forced != PlatformOpenAI {
		return false
	}
	candidates := CompositeCandidatePlatformsFromContext(ctx)
	if len(candidates) > 0 && !slices.Contains(candidates, PlatformOpenAI) {
		return false
	}
	if target, resolved := ResolvedTargetPlatformFromContext(ctx); resolved {
		return target == PlatformOpenAI
	}
	return len(candidates) > 0
}

// SelectBoundResponsesForPool uses the OpenAI scheduler's required-binding
// wait and admission, never a generic account slot followed by a second lease.
func (s *GatewayService) SelectBoundResponsesForPool(ctx context.Context, openAI *OpenAIGatewayService, groupID *int64, model string, excluded map[int64]struct{}) (*AccountSelectionResult, error) {
	r := openAIHTTPRoute(ctx)
	if openAI == nil || r == nil || !r.requiresBoundSelection() || r.pin.bindingID() == "" ||
		derefGroupID(groupID) != r.key.groupID || !boundResponsesPlatformAllowed(ctx) {
		return nil, ErrOpenAIWSReconnectRejected
	}
	group, effective, err := s.checkClaudeCodeRestriction(ctx, groupID)
	if err != nil {
		return nil, err
	}
	// A receipt is scoped to the original group. Do not carry its authority
	// through Claude Code fallback, even if both groups expose this model.
	if derefGroupID(effective) != r.key.groupID || (group != nil && group.ID != r.key.groupID) {
		return nil, ErrOpenAIWSReconnectRejected
	}
	ctx = s.withGatewayProfitControlGate(s.withGroupContext(ctx, group), groupID)
	denied := CompositePoolDeniedPlatformsFromContext(ctx)
	for _, p := range CompositeCandidatePlatformsFromContext(ctx) {
		if p != PlatformOpenAI {
			denied = append(denied, p)
		}
	}
	ctx = WithCompositePoolDeniedPlatforms(ctx, denied)
	ctx = context.WithValue(ctx, boundResponsesPoolKey{}, struct{}{})
	ctx = context.WithValue(ctx, openAISelectionPreserveStickyBindingCtxKey{}, true)
	sel, _, err := openAI.SelectAccountWithSchedulerForCapability(ctx, groupID, "", "", model, excluded,
		OpenAIUpstreamTransportAny, OpenAIEndpointCapabilityResponses, false, false, true, PlatformOpenAI)
	if err == nil {
		err = openAI.checkPoolResponsesSelection(ctx, groupID, model, sel)
		if err != nil && sel != nil && sel.Account != nil && sel.Account.ID == r.pin.AccountID {
			err = openAI.boundResponsesFailure(ctx, r, err)
		}
	}
	if err != nil {
		if sel != nil && sel.ReleaseFunc != nil {
			sel.ReleaseFunc()
		}
		return nil, err
	}
	return markPreserveStickyBinding(sel, true), nil
}

func (s *OpenAIGatewayService) checkPoolResponsesSelection(ctx context.Context, groupID *int64, model string, sel *AccountSelectionResult) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	r := openAIHTTPRoute(ctx)
	if r == nil || !r.requiresBoundSelection() || r.key.groupID != derefGroupID(groupID) ||
		!boundResponsesPlatformAllowed(ctx) || sel == nil || sel.Account == nil ||
		(sel.EffectiveGroup != nil && sel.EffectiveGroup.ID != r.key.groupID) {
		return ErrOpenAIWSReconnectRejected
	}
	a, e := sel.Account, sel.Egress
	if !sel.Acquired || sel.ReleaseFunc == nil || e == nil || e.Lease == nil || a.SelectedEgress == nil {
		logOpenAIWSModeInfo("responses_route outcome=missing_pool_egress attempt=%s", r.attempt)
		return ErrAccountEgressUnavailable
	}
	lease := e.Lease.ref()
	if e != a.SelectedEgress || e.BindingID != StableAccountEgressBindingID(a.ID, e.RouteID) ||
		!r.allowsTarget(e.BindingID) || lease.ID == "" || lease.AccountID != a.ID || lease.BindingID != e.BindingID ||
		lease.RouteID != e.RouteID || lease.IdentityID != e.IdentityID || lease.ConfigVersion != e.ConfigVersion {
		logOpenAIWSModeInfo("responses_route outcome=pool_egress_mismatch attempt=%s", r.attempt)
		return ErrAccountEgressConfigStale
	}
	if e.Lease.phaseSnapshot() != accountEgressLeasePhaseActive || e.Lease.terminalError() != nil || e.Lease.Context().Err() != nil {
		return ErrAccountEgressLeaseLost
	}
	if !a.IsOpenAIOAuth() || !accountUsesEnforcedEgressPool(ctx, s.settingService, a) ||
		!s.openAIAccountMatchesSchedulingGroup(a, groupID) ||
		!isOpenAICompatibleAccountEligibleForRequestBeforeProfit(ctx, a, PlatformOpenAI, model, false, OpenAIEndpointCapabilityResponses) ||
		(s.openAIGroupRequiresPrivacySet(ctx, groupID) && !a.IsPrivacySet()) ||
		s.isOpenAIAccountRequestRuntimeBlocked(a, model, false) || s.isOpenAIProxyStreamQuarantined(ctx, a) {
		return ErrNoAvailableAccounts
	}
	_, err := resolvedAccountEgressBinding(a, e, true)
	return err
}

// RecheckBoundResponsesForPool runs after generic policy and profit checks.
// The lease and recovery admission belong to the original selection, not a
// refreshed scheduler projection. A changed model mapping requires reselection.
func (s *OpenAIGatewayService) RecheckBoundResponsesForPool(ctx context.Context, groupID *int64, model string, sel *AccountSelectionResult, latest *Account) (err error) {
	if latest == nil || sel == nil || sel.Account == nil || s.accountRepo == nil {
		return ErrNoAvailableAccounts
	}
	original := sel.Account
	if latest.ID != original.ID || resolveOpenAIAccountUpstreamModelForRequest(original, model, false) != resolveOpenAIAccountUpstreamModelForRequest(latest, model, false) {
		return ErrOpenAIWSReconnectRejected
	}
	if r := openAIHTTPRoute(ctx); r != nil && original.ID == r.pin.AccountID && original.SelectedEgress != nil &&
		original.SelectedEgress.BindingID == r.pin.bindingID() {
		defer func() { err = s.boundResponsesFailure(ctx, r, err) }()
	}
	sel.Account = latest
	if err := s.checkPoolResponsesSelection(ctx, groupID, model, sel); err != nil {
		return err
	}
	current, err := s.accountRepo.GetByID(ctx, original.ID)
	if err != nil {
		return err
	}
	if current == nil || current.ID != original.ID || !current.UpdatedAt.Equal(latest.UpdatedAt) ||
		resolveOpenAIAccountUpstreamModelForRequest(current, model, false) != resolveOpenAIAccountUpstreamModelForRequest(original, model, false) {
		return ErrNoAvailableAccounts
	}
	sel.Account, err = WithResolvedAccountEgress(current, sel.Egress)
	if err != nil {
		return err
	}
	sel.Account.OpenAI429Attempt = original.OpenAI429Attempt
	if err := s.checkPoolResponsesSelection(ctx, groupID, model, sel); err != nil {
		return err
	}
	if err := s.RecheckOpenAICyberAccountCooldown(ctx, sel.Account); err != nil {
		return err
	}
	return s.AdmitOpenAI429Selection(ctx, sel)
}
