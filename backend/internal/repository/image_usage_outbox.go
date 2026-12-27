package repository

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"go.uber.org/zap"
)

var _ service.ImageUsageRepository = (*usageBillingRepository)(nil)

func (r *usageBillingRepository) CheckImageUsageReady(ctx context.Context) error {
	var writable bool
	err := r.db.QueryRowContext(ctx, `SELECT current_setting('transaction_read_only')='off'
		AND has_table_privilege('private_image_usage_outbox','INSERT')
		AND has_table_privilege('private_image_usage_outbox','UPDATE')
		AND has_table_privilege('private_image_usage_outbox','DELETE')
		AND has_table_privilege('private_image_usage_outbox','SELECT')
		AND has_sequence_privilege(pg_get_serial_sequence('private_image_usage_outbox','id'),'USAGE')`).Scan(&writable)
	if err != nil {
		return err
	}
	if !writable {
		return errors.New("image usage outbox is not writable")
	}
	return nil
}

// Keep the original quote and usage immutable, even when the acknowledgement
// of a prior insert was lost. Lock the pending key before checking the ledger
// so a simultaneous drain cannot move the key between the two checks.
func (r *usageBillingRepository) EnqueueImageUsage(ctx context.Context, item *service.ImageUsageIntent) (int64, error) {
	if err := item.Validate(); err != nil {
		return 0, err
	}
	payload, err := json.Marshal(item)
	if err != nil {
		return 0, err
	}
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	cmd := &item.Command
	var id int64
	err = tx.QueryRowContext(ctx, `
		INSERT INTO private_image_usage_outbox (request_id, api_key_id, request_fingerprint, payload)
		VALUES ($1, $2, $3, $4)
		ON CONFLICT (request_id, api_key_id) DO UPDATE SET request_id = EXCLUDED.request_id
		WHERE private_image_usage_outbox.request_fingerprint = EXCLUDED.request_fingerprint
		RETURNING id`, cmd.RequestID, cmd.APIKeyID, cmd.RequestFingerprint, string(payload)).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) {
		return 0, service.ErrUsageBillingRequestConflict
	}
	if err != nil {
		return 0, err
	}
	var fingerprint string
	err = tx.QueryRowContext(ctx, `
		SELECT request_fingerprint FROM usage_billing_dedup WHERE request_id=$1 AND api_key_id=$2
		UNION ALL
		SELECT request_fingerprint FROM usage_billing_dedup_archive WHERE request_id=$1 AND api_key_id=$2
		LIMIT 1`, cmd.RequestID, cmd.APIKeyID).Scan(&fingerprint)
	switch {
	case err == nil:
		if fingerprint != cmd.RequestFingerprint {
			return 0, service.ErrUsageBillingRequestConflict
		}
		// Roll back the provisional insert. An identical charge already committed.
		return 0, nil
	case !errors.Is(err, sql.ErrNoRows):
		return 0, err
	}
	return id, tx.Commit()
}

// An explicit ID is the fast path from the existing worker pool. ID zero
// recovers one due job. SKIP LOCKED also fences overlapping gateway processes.
func (r *usageBillingRepository) SettleImageUsage(ctx context.Context, id int64) (item *service.ImageUsageIntent, result *service.UsageBillingApplyResult, err error) {
	tx, err := r.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback()
	query := `SELECT id, request_id, api_key_id, request_fingerprint, payload FROM private_image_usage_outbox `
	var args []any
	if id == 0 {
		query += `WHERE next_attempt_at <= NOW() ORDER BY next_attempt_at, id LIMIT 1 `
	} else {
		query += `WHERE id=$1 `
		args = append(args, id)
	}
	var raw []byte
	var requestID, fingerprint string
	var keyID int64
	err = tx.QueryRowContext(ctx, query+"FOR UPDATE SKIP LOCKED", args...).Scan(&id, &requestID, &keyID, &fingerprint, &raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil, nil, nil
	}
	if err != nil {
		return nil, nil, err
	}
	defer func() {
		if err == nil {
			return
		}
		_ = tx.Rollback()
		// A failed log insert rolls back the debit too. Back off this job only;
		// don't let one damaged row starve other users or store raw errors.
		retry, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
		defer cancel()
		_, delayErr := r.db.ExecContext(retry, `UPDATE private_image_usage_outbox
			SET attempts=attempts+1, next_attempt_at=NOW()+ INTERVAL '5 seconds' * (1 << LEAST(attempts, 6))
			WHERE id=$1`, id)
		logger.L().Error("openai.images.usage_settlement_unconfirmed",
			zap.Int64("intent_id", id), zap.Int64("api_key_id", keyID),
			zap.Bool("conflict", errors.Is(err, service.ErrUsageBillingRequestConflict)), zap.Bool("retry_delay_failed", delayErr != nil))
		err = fmt.Errorf("image usage intent %d: %w", id, errors.Join(err, delayErr))
	}()
	item = &service.ImageUsageIntent{}
	if err = json.Unmarshal(raw, item); err != nil {
		return nil, nil, err
	}
	if err = item.Validate(); err != nil {
		return nil, nil, err
	}
	cmd := &item.Command
	if requestID != cmd.RequestID || keyID != cmd.APIKeyID || fingerprint != cmd.RequestFingerprint {
		return nil, nil, service.ErrUsageBillingRequestConflict
	}
	applied, err := r.claimUsageBillingKey(ctx, tx, cmd)
	if err != nil {
		return nil, nil, err
	}
	result = &service.UsageBillingApplyResult{Applied: applied}
	if applied {
		if err = r.applyUsageBillingEffects(ctx, tx, cmd, result); err != nil {
			return nil, nil, err
		}
		inserted, insertErr := (&usageLogRepository{}).createSingle(ctx, tx, &item.Log)
		if insertErr != nil {
			return nil, nil, insertErr
		}
		if !inserted {
			return nil, nil, service.ErrUsageBillingRequestConflict
		}
	}
	if _, err = tx.ExecContext(ctx, "DELETE FROM private_image_usage_outbox WHERE id=$1", id); err != nil {
		return nil, nil, err
	}
	if err = tx.Commit(); err != nil {
		return nil, nil, err
	}
	return item, result, nil
}
