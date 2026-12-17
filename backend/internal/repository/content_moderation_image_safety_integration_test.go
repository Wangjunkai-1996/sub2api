//go:build integration

package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestImageSafetyLogVerifiedIdentityFilters(t *testing.T) {
	ctx := context.Background()
	user := mustCreateUser(t, integrationEntClient, &service.User{Email: "image-safety-log@example.test"})
	repo := NewContentModerationRepository(integrationDB)
	const identity = "verified_newapi_user_id=94573"
	log := service.ContentModerationLog{
		UserID: &user.ID, RequestID: "image-safety-log", Flagged: true,
		Mode: service.ContentModerationModeRiskControlLogOnly, Action: service.ContentModerationActionImageSafety,
		Error: identity + "\nupstream_status=400",
	}
	require.NoError(t, repo.CreateLog(ctx, &log))
	t.Cleanup(func() {
		_, err := integrationDB.ExecContext(ctx, "DELETE FROM content_moderation_logs WHERE id = $1", log.ID)
		require.NoError(t, err)
		_, err = integrationDB.ExecContext(ctx, "DELETE FROM users WHERE id = $1", user.ID)
		require.NoError(t, err)
	})
	filter := service.ContentModerationLogFilter{Result: "hit", Search: identity}
	hits, _, err := repo.ListLogs(ctx, filter)
	require.NoError(t, err)
	require.Len(t, hits, 1)
	require.Equal(t, log.ID, hits[0].ID)
	filter.Result = "error"
	failures, _, err := repo.ListLogs(ctx, filter)
	require.NoError(t, err)
	require.Empty(t, failures)
	count, err := repo.CountFlaggedByUserSince(ctx, user.ID, time.Now().Add(-time.Hour), false)
	require.NoError(t, err)
	require.Zero(t, count)
}
