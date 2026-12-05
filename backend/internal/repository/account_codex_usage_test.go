package repository

import (
	"context"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/stretchr/testify/require"
)

func TestCodexOAuthQuotaSamplesRespectObservationTime(t *testing.T) {
	observed, err := time.Parse(time.RFC3339Nano, "2026-01-02T03:04:05.001Z")
	require.NoError(t, err)
	for _, tt := range []struct {
		name     string
		stored   string
		expected bool
	}{
		{"late writer", "2026-01-02T11:04:05.002+08:00", false},
		{"same sample", "2026-01-02T11:04:05.001+08:00", false},
		{"newer sample", "2026-01-02T11:04:05+08:00", true},
		{"repair legacy timestamp", "unknown", true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			db, mock, client := newAccountConfigurationMock(t)
			repo := newAccountRepositoryWithSQL(client, db, nil)
			mock.ExpectBegin()
			mock.ExpectQuery("SELECT extra->>'codex_usage_updated_at'.*FOR UPDATE").
				WithArgs(int64(7)).WillReturnRows(sqlmock.NewRows([]string{"observed"}).AddRow(tt.stored))
			if tt.expected {
				mock.ExpectExec("UPDATE accounts SET extra").WithArgs(sqlmock.AnyArg(), int64(7)).
					WillReturnResult(sqlmock.NewResult(0, 1))
				mock.ExpectCommit()
			} else {
				mock.ExpectRollback()
			}
			applied, err := repo.UpdateCodexUsageIfNewer(context.Background(), 7, observed,
				map[string]any{"codex_usage_updated_at": observed.Format(time.RFC3339Nano)})
			require.NoError(t, err)
			require.Equal(t, tt.expected, applied)
			require.NoError(t, mock.ExpectationsWereMet())
		})
	}
}
