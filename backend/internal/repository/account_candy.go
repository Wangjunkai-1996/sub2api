package repository

import (
	"context"
	"slices"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	dbaccount "github.com/Wei-Shaw/sub2api/ent/account"
	dbaccountgroup "github.com/Wei-Shaw/sub2api/ent/accountgroup"
	dbgroup "github.com/Wei-Shaw/sub2api/ent/group"
	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

var _ service.CandyGroupRepository = (*accountRepository)(nil)

func activeCandyGroups(q *dbent.GroupQuery, ids []int64) *dbent.GroupQuery {
	return q.Where(dbgroup.IDIn(ids...), dbgroup.PlatformEQ(service.PlatformOpenAI),
		dbgroup.StatusEQ(service.StatusActive), dbgroup.DeletedAtIsNil())
}

func (r *accountRepository) ValidateCandyGroups(ctx context.Context, ids []int64) error {
	ids = uniqueSortedPositiveInt64s(ids)
	count, err := activeCandyGroups(r.client.Group.Query(), ids).Count(ctx)
	if err != nil {
		return err
	}
	if len(ids) == 0 || count != len(ids) {
		return infraerrors.BadRequest("INVALID_CANDY_GROUPS", "Select active OpenAI groups")
	}
	return nil
}

// ApplyCandyGroups replaces the membership set, preserving metadata on retained
// bindings. The scheduler must see both removed and added groups after commit.
func (r *accountRepository) ApplyCandyGroups(ctx context.Context, id int64, targets []int64) (bool, error) {
	if adminaccess.RestrictedFromContext(ctx) != nil {
		return false, infraerrors.Forbidden("CANDY_GROUP_SCOPE", "Full admin access required")
	}
	if len(targets) == 0 || len(uniqueSortedPositiveInt64s(targets)) != len(targets) {
		return false, service.ErrGroupNotFound
	}
	tx, err := r.client.Tx(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

	// Recheck the account after the upstream call and serialize with admin edits.
	_, err = tx.Account.Query().Where(
		dbaccount.IDEQ(id), dbaccount.PlatformEQ(service.PlatformOpenAI), dbaccount.TypeEQ(service.AccountTypeOAuth),
		dbaccount.DeletedAtIsNil(), dbaccount.ParentAccountIDIsNil(),
	).ForUpdate().OnlyID(ctx)
	if err != nil {
		return false, err
	}
	locked, err := activeCandyGroups(tx.Group.Query(), targets).
		Order(dbent.Asc(dbgroup.FieldID)).ForShare().IDs(ctx)
	if err != nil {
		return false, err
	}
	if len(locked) != len(targets) {
		return false, service.ErrGroupNotFound
	}
	var old []int64
	err = tx.AccountGroup.Query().Where(dbaccountgroup.AccountIDEQ(id)).
		Order(dbent.Asc(dbaccountgroup.FieldGroupID)).ForUpdate().Select(dbaccountgroup.FieldGroupID).Scan(ctx, &old)
	if err != nil {
		return false, err
	}
	if slices.Equal(old, locked) {
		return false, nil
	}
	add := make([]*dbent.AccountGroupCreate, 0, len(targets))
	for i, target := range targets {
		if !slices.Contains(old, target) {
			add = append(add, tx.AccountGroup.Create().SetAccountID(id).SetGroupID(target).SetPriority(i+1))
		}
	}
	if len(add) > 0 {
		if err := tx.AccountGroup.CreateBulk(add...).Exec(ctx); err != nil {
			return false, err
		}
	}
	if _, err := tx.AccountGroup.Delete().Where(dbaccountgroup.AccountIDEQ(id), dbaccountgroup.GroupIDNotIn(targets...)).Exec(ctx); err != nil {
		return false, err
	}
	payload := buildSchedulerGroupPayload(mergeGroupIDs(old, targets))
	if err := enqueueSchedulerOutbox(ctx, tx, service.SchedulerOutboxEventAccountGroupsChanged, &id, nil, payload); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	r.syncSchedulerAccountSnapshot(ctx, id)
	return true, nil
}
