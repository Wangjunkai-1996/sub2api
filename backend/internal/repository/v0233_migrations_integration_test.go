//go:build integration

package repository

import (
	"context"
	"io/fs"
	"testing"
	"testing/fstest"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/Wei-Shaw/sub2api/migrations"
	"github.com/stretchr/testify/require"
)

func TestV0233RecoversPending8KImageAfterUpgrade(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 120*time.Second)
	defer cancel()
	db := newV0220MigrationDatabase(t, ctx)
	const added = "258_allow_8k_image_usage.sql"
	legacy := fstest.MapFS{}
	names, err := fs.Glob(migrations.FS, "*.sql")
	require.NoError(t, err)
	for _, name := range names {
		if name >= "258_" {
			continue
		}
		data, err := migrations.FS.ReadFile(name)
		require.NoError(t, err)
		legacy[name] = &fstest.MapFile{Data: data}
	}
	require.Len(t, legacy, 328)
	require.NoError(t, applyIntegrationMigrationsFS(ctx, db, legacy))
	before := readV0220MigrationLedger(t, ctx, db)
	require.Len(t, before, 328)

	cmd := service.UsageBillingCommand{
		RequestID: "v0233-before", Model: "gpt-image-2", AccountType: service.AccountTypeAPIKey,
		RequestPayloadHash: service.HashUsageRequestPayload([]byte("old image")), ImageCount: 1, BalanceCost: 1.25,
	}
	require.NoError(t, db.QueryRowContext(ctx, `INSERT INTO users (email, password_hash, balance)
        VALUES ('v0233@example.com', 'synthetic', 100) RETURNING id`).Scan(&cmd.UserID))
	require.NoError(t, db.QueryRowContext(ctx, `INSERT INTO api_keys (user_id, key, name)
        VALUES ($1, 'synthetic-v0233-key', 'v0233') RETURNING id`, cmd.UserID).Scan(&cmd.APIKeyID))
	require.NoError(t, db.QueryRowContext(ctx, `INSERT INTO accounts (name, platform, type)
        VALUES ('v0233', 'openai', 'apikey') RETURNING id`).Scan(&cmd.AccountID))
	cmd.Normalize()
	size, mode := "8K", string(service.BillingModeImage)
	item := &service.ImageUsageIntent{
		Version: 1, Platform: service.PlatformOpenAI, Command: cmd,
		Log: service.UsageLog{UserID: cmd.UserID, AccountID: cmd.AccountID, APIKeyID: cmd.APIKeyID,
			RequestID: cmd.RequestID, Model: cmd.Model, ImageCount: 1, ImageSize: &size, BillingMode: &mode,
			ActualCost: 1.25, TotalCost: 1.25, RateMultiplier: 1, CreatedAt: time.Now()},
	}
	repo := &usageBillingRepository{db: db}
	id, err := repo.EnqueueImageUsage(ctx, item)
	require.NoError(t, err)
	require.Positive(t, id)
	_, _, err = repo.SettleImageUsage(ctx, id)
	require.ErrorContains(t, err, "usage_logs_image_billing_size_check")
	check := func(balance float64, pending, settled int) {
		t.Helper()
		var b float64
		var p, n int
		require.NoError(t, db.QueryRowContext(ctx, `SELECT balance,
            (SELECT count(*) FROM private_image_usage_outbox WHERE id=$2),
            (SELECT count(*) FROM usage_logs WHERE request_id=$3 AND image_size='8K' AND actual_cost=1.25)
            FROM users WHERE id=$1`, cmd.UserID, id, cmd.RequestID).Scan(&b, &p, &n))
		require.Equal(t, balance, b)
		require.Equal(t, pending, p)
		require.Equal(t, settled, n)
	}
	check(100, 1, 0)

	target := fstest.MapFS{}
	for name, file := range legacy {
		target[name] = file
	}
	data, err := migrations.FS.ReadFile(added)
	require.NoError(t, err)
	target[added] = &fstest.MapFile{Data: data}
	done := make(chan error, 2)
	for range 2 {
		go func() { done <- applyMigrationsFS(ctx, db, target) }()
	}
	for range 2 {
		require.NoError(t, <-done)
	}
	after := readV0220MigrationLedger(t, ctx, db)
	require.Len(t, after, 329)
	require.Contains(t, after, added)
	for name, entry := range before {
		require.Equal(t, entry, after[name], name)
	}
	require.NoError(t, applyMigrationsFS(ctx, db, legacy))
	require.NoError(t, applyMigrationsFS(ctx, db, target))
	require.Equal(t, after, readV0220MigrationLedger(t, ctx, db))
	check(100, 1, 0)
	_, err = db.ExecContext(ctx, "UPDATE private_image_usage_outbox SET next_attempt_at=now() WHERE id=$1", id)
	require.NoError(t, err)
	_, result, err := repo.SettleImageUsage(ctx, 0)
	require.NoError(t, err)
	require.NotNil(t, result)
	require.True(t, result.Applied)
	duplicate, err := repo.EnqueueImageUsage(ctx, item)
	require.NoError(t, err)
	require.Zero(t, duplicate)
	check(98.75, 0, 1)
}
