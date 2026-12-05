package repository

import (
	"context"
	"database/sql"
	"time"

	dbent "github.com/Wei-Shaw/sub2api/ent"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

// UpdateCodexUsageIfNewer compares the sample timestamp under the account row lock.
// Parse legacy RFC3339 offsets in Go so an old or malformed JSON value cannot
// cause a PostgreSQL cast error for every subsequent update.
func (r *accountRepository) UpdateCodexUsageIfNewer(ctx context.Context, id int64, observed time.Time, updates map[string]any) (bool, error) {
	tx, err := r.client.Tx(ctx)
	if err != nil {
		return false, err
	}
	defer func() { _ = tx.Rollback() }()
	rows, err := tx.Client().QueryContext(ctx, "SELECT extra->>'codex_usage_updated_at' FROM accounts WHERE id = $1 AND deleted_at IS NULL FOR UPDATE", id)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return false, err
		}
		return false, service.ErrAccountNotFound
	}
	var previous sql.NullString
	if err := rows.Scan(&previous); err != nil {
		return false, err
	}
	if err := rows.Close(); err != nil {
		return false, err
	}
	if timestamp, err := time.Parse(time.RFC3339Nano, previous.String); err == nil && !observed.After(timestamp) {
		return false, nil
	}
	if err := r.UpdateExtra(dbent.NewTxContext(ctx, tx), id, updates); err != nil {
		return false, err
	}
	if err := tx.Commit(); err != nil {
		return false, err
	}
	r.syncSchedulerAccountSnapshot(ctx, id)
	return true, nil
}
