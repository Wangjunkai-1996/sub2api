package service

import (
	"context"
	"slices"

	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
)

type CandyGroupRepository interface {
	ValidateCandyGroups(ctx context.Context, ids []int64) error
	ApplyCandyGroups(ctx context.Context, id int64, targets []int64) (bool, error)
}

type CandyGroupRouting struct {
	Enabled  bool    `json:"enabled"`
	Normal   []int64 `json:"normal"`
	Suspect  []int64 `json:"suspect"`
	Degraded []int64 `json:"degraded"`
}

func (s *AccountTestService) validateCandyGroups(ctx context.Context, routing CandyGroupRouting) error {
	if adminaccess.RestrictedFromContext(ctx) != nil {
		return infraerrors.Forbidden("CANDY_GROUP_SCOPE", "Full admin access required")
	}
	if !routing.Enabled {
		return nil
	}
	var ids []int64
	for _, targets := range [][]int64{routing.Normal, routing.Suspect, routing.Degraded} {
		for i, id := range targets {
			if id <= 0 || slices.Contains(targets[:i], id) {
				return infraerrors.BadRequest("INVALID_CANDY_GROUPS", "Invalid or duplicate group")
			}
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return infraerrors.BadRequest("INVALID_CANDY_GROUPS", "Select at least one group")
	}
	repo, ok := s.accountRepo.(CandyGroupRepository)
	if !ok {
		return errCandyUnavailable
	}
	return repo.ValidateCandyGroups(ctx, ids)
}

func (r CandyGroupRouting) targets(c CandyCheck) []int64 {
	if !r.Enabled {
		return nil
	}
	switch c.answerResult() {
	case "normal":
		if c.State != "normal" {
			return nil
		}
		return r.Normal
	case "degraded":
		return r.Degraded
	case "suspect":
		return r.Suspect
	}
	return nil
}

// Only the account lease holder calls this, after committing a fresh check.
// Never replay historical samples or apply a rule edited during an upstream call.
func (s *AccountTestService) applyCandyGroups(ctx context.Context, a *Account, c CandyCheck, routing CandyGroupRouting) error {
	if !a.IsOpenAIOAuth() || adminaccess.RestrictedFromContext(ctx) != nil {
		return nil
	}
	targets := routing.targets(c)
	if len(targets) == 0 {
		return nil
	}
	current, err := s.CandySettings(ctx)
	if err != nil {
		return err
	}
	if !slices.Equal(targets, current.GroupRouting.targets(c)) {
		return nil
	}
	repo, ok := s.accountRepo.(CandyGroupRepository)
	if !ok {
		return errCandyUnavailable
	}
	changed, err := repo.ApplyCandyGroups(ctx, a.ID, targets)
	if err != nil {
		return err
	}
	if changed {
		logger.LegacyPrintf("service.account_candy", "account=%d manual=%t groups=%v -> %v", a.ID, c.Manual, a.GroupIDs, targets)
		if err := s.candyRedis.Set(ctx, candyDirty, 1, candyLifetime).Err(); err != nil {
			logger.LegacyPrintf("service.account_candy", "account=%d policy refresh deferred: %v", a.ID, err)
		}
	}
	return nil
}
