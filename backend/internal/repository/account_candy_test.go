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
