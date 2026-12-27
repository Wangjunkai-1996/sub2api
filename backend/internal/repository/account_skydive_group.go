package repository

import (
	"context"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/ent/account"
	"github.com/Wei-Shaw/sub2api/ent/accountgroup"
	"github.com/Wei-Shaw/sub2api/ent/group"
	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

var _ service.SkydiveGroupAppender = (*accountRepository)(nil)

func (r *accountRepository) AppendSkydiveGroup(ctx context.Context, accountID, groupID int64) (bool, error) {
	if adminaccess.RestrictedFromContext(ctx) != nil {
		return false, infraerrors.Forbidden("SKYDIVE_GROUP_SCOPE", "Full admin access required")
	}
	tx, err := r.client.Tx(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()

	// Serialize account edits and competing inserts into the same empty group.
	a, err := tx.Account.Query().Where(account.IDEQ(accountID), account.DeletedAtIsNil()).ForUpdate().Only(ctx)
	if dbent.IsNotFound(err) {
		return false, service.ErrAccountNotFound
	}
	if err != nil {
		return false, err
	}
	g, err := tx.Group.Query().Where(group.IDEQ(groupID), group.DeletedAtIsNil()).ForUpdate().Only(ctx)
	if dbent.IsNotFound(err) {
		return false, service.ErrGroupNotFound
	}
	if err != nil {
		return false, err
	}
	if err := service.ValidateSkydiveGroupBinding(accountEntityToService(a), groupEntityToService(g)); err != nil {
		return false, err
	}
	bindings, err := tx.AccountGroup.Query().Where(accountgroup.GroupIDEQ(groupID)).
		Limit(2).ForUpdate().All(ctx)
	if err != nil {
		return false, err
	}
	if len(bindings) == 1 && bindings[0].AccountID == accountID {
		return false, nil
	}
	if len(bindings) != 0 {
		return false, infraerrors.Conflict("SKYDIVE_GROUP_OCCUPIED", "Target group has another member")
	}
	// Existing membership rows are never rewritten. The new row gets the schema default.
	if err := tx.AccountGroup.Create().SetAccountID(accountID).SetGroupID(groupID).Exec(ctx); err != nil {
		return false, err
	}
	payload := buildSchedulerGroupPayload([]int64{groupID})
	if err := enqueueSchedulerOutbox(ctx, tx, service.SchedulerOutboxEventAccountGroupsChanged, &accountID, nil, payload); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	r.syncSchedulerAccountSnapshot(ctx, accountID)
	return true, nil
}
