package service

import (
	"context"
	"os"
	"strconv"

	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

// SkydiveGroupAppender has no fallback to BindGroups, which replaces priorities.
type SkydiveGroupAppender interface {
	AppendSkydiveGroup(ctx context.Context, accountID, groupID int64) (bool, error)
}

var _ SkydiveGroupAppender = (*adminServiceImpl)(nil)

func (s *adminServiceImpl) AppendSkydiveGroup(ctx context.Context, accountID, groupID int64) (bool, error) {
	if adminaccess.RestrictedFromContext(ctx) != nil {
		return false, infraerrors.Forbidden("SKYDIVE_GROUP_SCOPE", "Full admin access required")
	}
	if accountID <= 0 || groupID <= 0 {
		return false, infraerrors.BadRequest("SKYDIVE_GROUP_IDS", "Expected one account and one group")
	}
	repo, ok := s.accountRepo.(SkydiveGroupAppender)
	if !ok || s.cfg == nil || s.cfg.UsesSharedSimpleModePool() {
		return false, infraerrors.Forbidden("SKYDIVE_GROUP_ISOLATION", "Isolated group binding required")
	}
	// A pool may be prepared before the service is enabled. Never supersede a configured pin.
	if raw := os.Getenv("KKAI_SKYDIVE_GROUP_ID"); raw != "" && raw != strconv.FormatInt(groupID, 10) {
		return false, infraerrors.Forbidden("SKYDIVE_GROUP_SCOPE", "Group outside configured scope")
	}
	if raw := os.Getenv("KKAI_SKYDIVE_ACCOUNT_ID"); raw != "" && raw != strconv.FormatInt(accountID, 10) {
		return false, infraerrors.Forbidden("SKYDIVE_ACCOUNT_SCOPE", "Account outside configured scope")
	}
	groups := []int64{groupID}
	if err := s.validateGroupIDsExist(ctx, groups); err != nil {
		return false, err
	}
	if err := s.ValidateAccountGroupBindings(ctx, groups); err != nil {
		return false, err
	}
	if err := s.checkMixedChannelRisk(ctx, accountID, PlatformOpenAI, groups); err != nil {
		return false, err
	}
	changed, err := repo.AppendSkydiveGroup(ctx, accountID, groupID)
	if err == nil && changed {
		s.invalidateOpenAIVideoOptInCache()
	}
	return changed, err
}

// ValidateSkydiveGroupBinding runs against locked rows. It cannot grant an
// account the separate skydive_enabled opt-in or change any routing settings.
func ValidateSkydiveGroupBinding(a *Account, g *Group) error {
	if !IsSkydiveGroup(g) {
		return infraerrors.BadRequest("SKYDIVE_GROUP_INVALID", "Expected an exclusive standard OpenAI group restricted to skydive")
	}
	if a == nil || !a.IsOpenAIOAuth() || !a.IsActive() || !a.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilitySkydive) ||
		!a.IsModelSupported("skydive") || (g.RequirePrivacySet && !a.IsPrivacySet()) {
		return infraerrors.BadRequest("SKYDIVE_ACCOUNT_INVALID", "Expected an eligible OpenAI OAuth account with Skydive enabled")
	}
	return nil
}
