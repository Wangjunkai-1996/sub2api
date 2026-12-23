//go:build integration

package repository

import (
	"context"
	"database/sql"
	"io/fs"
	"testing"
	"testing/fstest"
	"time"

	"github.com/Wei-Shaw/sub2api/migrations"
	"github.com/stretchr/testify/require"
)

func TestV0232GroupImagePriceUpgrade(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()
	db := newV0220MigrationDatabase(t, ctx)
	const added = "256_group_image_price_8k.sql"
	legacy := fstest.MapFS{}
	names, err := fs.Glob(migrations.FS, "*.sql")
	require.NoError(t, err)
	for _, name := range names {
		if name >= "256_" {
			continue
		}
		data, err := migrations.FS.ReadFile(name)
		require.NoError(t, err)
		legacy[name] = &fstest.MapFile{Data: data}
	}
	require.Len(t, legacy, 326)
	require.NoError(t, applyIntegrationMigrationsFS(ctx, db, legacy))
	before := readV0220MigrationLedger(t, ctx, db)
	require.Len(t, before, 326)
	var id int64
	require.NoError(t, db.QueryRowContext(ctx,
		"INSERT INTO groups (name, platform, image_price_4k) VALUES ('v0232', 'gemini', 1.25) RETURNING id").Scan(&id))
	data, err := migrations.FS.ReadFile(added)
	require.NoError(t, err)
	target := fstest.MapFS{added: {Data: data}}
	for name, file := range legacy {
		target[name] = file
	}
	require.NoError(t, applyMigrationsFS(ctx, db, target))
	after := readV0220MigrationLedger(t, ctx, db)
	require.Len(t, after, 327)
	require.Contains(t, after, added)
	require.Equal(t, readV0220MigrationLedger(t, ctx, integrationDB)[added].checksum, after[added].checksum)
	for name, entry := range before {
		require.Equal(t, entry, after[name], name)
	}
	var price sql.NullFloat64
	readPrice := func() {
		require.NoError(t, db.QueryRowContext(ctx, "SELECT image_price_8k FROM groups WHERE id = $1 AND image_price_4k = 1.25", id).Scan(&price))
	}
	readPrice()
	require.False(t, price.Valid)
	_, err = db.ExecContext(ctx, "UPDATE groups SET image_price_8k = 0 WHERE id = $1", id)
	require.NoError(t, err)
	require.NoError(t, applyMigrationsFS(ctx, db, legacy))
	_, err = db.ExecContext(ctx, "UPDATE groups SET name = 'v0232-legacy' WHERE id = $1", id)
	require.NoError(t, err)
	require.NoError(t, applyMigrationsFS(ctx, db, target))
	readPrice()
	require.True(t, price.Valid)
	require.Zero(t, price.Float64)
	require.Equal(t, after, readV0220MigrationLedger(t, ctx, db))
}
