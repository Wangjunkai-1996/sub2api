//go:build unit

package repository

import (
	"context"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestAppendSkydiveGroupTransaction(t *testing.T) {
	for _, test := range []struct {
		name               string
		members            []int64
		outboxFailure      bool
		wantAdded, wantErr bool
	}{
		{"new", nil, false, true, false},
		{"same", []int64{17}, false, false, false},
		{"occupied", []int64{18}, false, false, true},
		{"more than one", []int64{17, 18}, false, false, true},
		{"outbox failure", nil, true, false, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			db, mock, client := newAccountConfigurationMock(t)
			repo := newAccountRepositoryWithSQL(client, db, nil)
			ctx := t.Context()
			_, err := repo.AppendSkydiveGroup(adminaccess.WithPrincipal(ctx, &adminaccess.Principal{}), 17, 23)
			require.Error(t, err)
			mock.ExpectBegin()
			mock.ExpectQuery(`SELECT .* FROM "accounts".*"deleted_at" IS NULL.*FOR UPDATE`).WithArgs(int64(17)).
				WillReturnRows(sqlmock.NewRows([]string{"id", "platform", "type", "status", "concurrency", "extra", "credentials"}).
					AddRow(17, "openai", "oauth", "active", 1, []byte(`{"skydive_enabled":true}`), []byte(`{"chatgpt_account_id":"fixture"}`)))
			mock.ExpectQuery(`SELECT .* FROM "groups".*"deleted_at" IS NULL.*FOR UPDATE`).WithArgs(int64(23)).
				WillReturnRows(sqlmock.NewRows([]string{"id", "platform", "status", "is_exclusive", "allow_live", "subscription_type", "model_allowlist"}).
					AddRow(23, "openai", "active", true, true, "standard", []byte(`{"enabled":true,"models":["skydive"]}`)))
			rows := sqlmock.NewRows([]string{"account_id", "group_id"})
			for _, member := range test.members {
				rows.AddRow(member, 23)
			}
			mock.ExpectQuery(`SELECT .* FROM "account_groups".*"group_id" = \$1.*LIMIT 2 FOR UPDATE`).WithArgs(int64(23)).WillReturnRows(rows)
			if len(test.members) == 0 {
				mock.ExpectExec(`INSERT INTO "account_groups" \("priority", "created_at", "account_id", "group_id"\)`).
					WithArgs(50, sqlmock.AnyArg(), int64(17), int64(23)).WillReturnResult(sqlmock.NewResult(0, 1))
				outbox := mock.ExpectExec(`INSERT INTO scheduler_outbox`).
					WithArgs(service.SchedulerOutboxEventAccountGroupsChanged, int64(17), nil, []byte(`{"group_ids":[23]}`))
				if test.outboxFailure {
					outbox.WillReturnError(context.DeadlineExceeded)
				} else {
					outbox.WillReturnResult(sqlmock.NewResult(0, 1))
				}
			}
			if test.wantAdded {
				mock.ExpectCommit()
			} else {
				mock.ExpectRollback()
			}
			added, err := repo.AppendSkydiveGroup(ctx, 17, 23)
			if test.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, test.wantAdded, added)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
