//go:build unit

package repository

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/pkg/pagination"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

type candyListRepo struct{ service.AccountRepository }

func (candyListRepo) ListAllWithFilters(context.Context, string, string, string, string, int64, string) ([]service.Account, error) {
	return []service.Account{{ID: 44, Type: service.AccountTypeOAuth, Platform: service.PlatformOpenAI}}, nil
}

func TestCandyFilterScopesBothCountAndPage(t *testing.T) {
	db, mock, client := newAccountConfigurationMock(t)
	repo := newAccountRepositoryWithSQL(client, db, nil)
	r := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = r.Close() })
	svc := service.ProvideAccountTestService(candyListRepo{}, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, r)
	params := pagination.PaginationParams{Page: 2, PageSize: 10}
	// A filter without matches must not fall through to a full account query.
	empty, err := svc.CandyFilter(t.Context(), "degraded", "", "", 24, 0)
	require.NoError(t, err)
	_, page, err := repo.ListWithFilters(empty, params, "", "", "", "", 0, "")
	require.NoError(t, err)
	require.Zero(t, page.Total)
	ctx, err := svc.CandyFilter(t.Context(), "unknown", "", "", 24, 0)
	require.NoError(t, err)
	mock.ExpectQuery(`(?i)SELECT COUNT.*WHERE .*"id" (IN|=)`).WithArgs(int64(44)).WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(1))
	mock.ExpectQuery(`SELECT .*WHERE .*"id" (IN|=).*LIMIT 10 OFFSET 10`).WithArgs(int64(44)).WillReturnRows(sqlmock.NewRows([]string{"id"}))
	_, page, err = repo.ListWithFilters(ctx, params, "", "", "", "", 0, "")
	require.NoError(t, err)
	require.EqualValues(t, 1, page.Total)
	require.NoError(t, mock.ExpectationsWereMet())
}

func TestCandyGroupTransaction(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		old, targets, available []int64
		outboxFailure           bool
		wantChange              bool
	}{
		{"move to Plus", []int64{12, 44}, []int64{13}, []int64{13}, false, true},
		{"retain Plus only", []int64{12, 13}, []int64{13}, []int64{13}, false, true},
		{"unchanged unordered", []int64{12, 44}, []int64{44, 12}, []int64{12, 44}, false, false},
		{"missing target", []int64{12}, []int64{13, 44}, []int64{13}, false, false},
		{"outbox failure", []int64{12, 44}, []int64{13}, []int64{13}, true, false},
		{"multiple targets", []int64{13}, []int64{12, 44}, []int64{12, 44}, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, client := newAccountConfigurationMock(t)
			repo := newAccountRepositoryWithSQL(client, db, nil)
			ctx := t.Context()
			mock.ExpectBegin()
			mock.ExpectQuery(`SELECT .* FROM "accounts".*"platform".*"type".*"deleted_at" IS NULL.*"parent_account_id" IS NULL.*FOR UPDATE`).
				WithArgs(int64(7), "openai", "oauth").WillReturnRows(sqlmock.NewRows([]string{"id"}).AddRow(7))
			groups := sqlmock.NewRows([]string{"id"})
			for _, id := range tc.available {
				groups.AddRow(id)
			}
			mock.ExpectQuery(`SELECT .* FROM "groups".*"platform".*"status".*"deleted_at" IS NULL.*ORDER BY.*FOR SHARE`).WillReturnRows(groups)
			missing := len(tc.available) != len(tc.targets)
			if !missing {
				old := sqlmock.NewRows([]string{"group_id"})
				for _, id := range tc.old {
					old.AddRow(id)
				}
				mock.ExpectQuery(`SELECT .* FROM "account_groups".*FOR UPDATE`).WithArgs(int64(7)).WillReturnRows(old)
			}
			if tc.wantChange || tc.outboxFailure {
				if tc.name != "retain Plus only" {
					mock.ExpectExec(`INSERT INTO "account_groups"`).WillReturnResult(sqlmock.NewResult(0, 1))
				}
				mock.ExpectExec(`DELETE FROM "account_groups".*"account_id".*"group_id"`).WillReturnResult(sqlmock.NewResult(0, 1))
				outbox := mock.ExpectExec(`INSERT INTO scheduler_outbox`).WithArgs(service.SchedulerOutboxEventAccountGroupsChanged, int64(7), nil, sqlmock.AnyArg())
				if tc.outboxFailure {
					outbox.WillReturnError(context.DeadlineExceeded)
				} else {
					outbox.WillReturnResult(sqlmock.NewResult(0, 1))
				}
			}
			if tc.wantChange {
				mock.ExpectCommit()
			} else {
				mock.ExpectRollback()
			}
			changed, err := repo.ApplyCandyGroups(ctx, 7, tc.targets)
			switch {
			case missing:
				require.ErrorIs(t, err, service.ErrGroupNotFound)
			case tc.outboxFailure:
				require.ErrorIs(t, err, context.DeadlineExceeded)
			default:
				require.NoError(t, err)
			}
			require.Equal(t, tc.wantChange, changed)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}

func TestCandyGroupValidation(t *testing.T) {
	db, mock, client := newAccountConfigurationMock(t)
	repo := newAccountRepositoryWithSQL(client, db, nil)
	ctx := t.Context()
	for _, targets := range [][]int64{nil, {0}, {13, 13}} {
		_, err := repo.ApplyCandyGroups(ctx, 7, targets)
		require.ErrorIs(t, err, service.ErrGroupNotFound)
	}
	for _, n := range []int{2, 1} {
		mock.ExpectQuery(`SELECT COUNT.*FROM "groups".*"platform".*"status".*"deleted_at" IS NULL`).WithArgs(int64(12), int64(13), "openai", "active").WillReturnRows(sqlmock.NewRows([]string{"count"}).AddRow(n))
		err := repo.ValidateCandyGroups(ctx, []int64{13, 12, 13})
		if n == 2 {
			require.NoError(t, err)
		} else {
			require.Error(t, err)
		}
	}
	require.NoError(t, mock.ExpectationsWereMet())
}
