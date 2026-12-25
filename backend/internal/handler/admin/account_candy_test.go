//go:build unit

package admin

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type candyAdminRepo struct {
	service.AccountRepository
	a service.Account
}

func (r candyAdminRepo) GetByID(_ context.Context, id int64) (*service.Account, error) {
	if id != r.a.ID {
		return nil, service.ErrAccountNotFound
	}
	return &r.a, nil
}
func (r candyAdminRepo) ListAllWithFilters(context.Context, string, string, string, string, int64, string) ([]service.Account, error) {
	return []service.Account{r.a}, nil
}

func TestCandyAdminEndpoints(t *testing.T) {
	db := miniredis.RunT(t)
	r := redis.NewClient(&redis.Options{Addr: db.Addr()})
	t.Cleanup(func() { _ = r.Close() })
	repo := candyAdminRepo{a: service.Account{ID: 4, Platform: service.PlatformOpenAI, Type: service.AccountTypeOAuth, Status: service.StatusActive, Credentials: map[string]any{"access_token": "secret-probe-token"}}}
	checks := service.ProvideAccountTestService(repo, nil, nil, nil, nil, nil, nil, nil, &service.OpenAIGatewayService{}, nil, nil, r)
	admin := newStubAdminService()
	admin.accounts = []service.Account{repo.a}
	h := NewAccountHandler(admin, nil, nil, nil, nil, nil, nil, nil, checks, nil, nil, nil, nil, nil)
	router := gin.New()
	router.GET("/accounts", h.List)
	router.GET("/accounts/candy/settings", h.CandySettings)
	router.PUT("/accounts/candy/settings", h.UpdateCandySettings)
	router.GET("/accounts/candy/stats", h.CandyStats)
	router.GET("/accounts/:id/candy", h.CandyAccount)
	router.POST("/accounts/:id/candy/:operation", h.CandyAccount)
	request := func(method, path string, code int) gjson.Result {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, "/accounts"+path, strings.NewReader("{}"))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(rec, req)
		require.Equal(t, code, rec.Code, rec.Body.String())
		require.NotContains(t, rec.Body.String(), "secret-probe-token")
		return gjson.Get(rec.Body.String(), "data")
	}
	require.Equal(t, "monitor", request("GET", "/candy/settings", 200).Get("mode").String())
	request("PUT", "/candy/settings", 400)
	request("GET", "/candy/stats?candy_hours=12", 400)
	request("GET", "?candy_status=invalid", 400)
	request("POST", "/4/candy/unknown", 400)
	request("GET", "/0/candy", 400)
	request("GET", "/42/candy", 404)
	require.Equal(t, "unknown", request("GET", "/4/candy", 200).Get("state.status").String())
	require.Equal(t, "unknown", request("GET", "?lite=1", 200).Get("items.0.candy_state.status").String())
	require.EqualValues(t, 1, request("GET", "/candy/stats", http.StatusOK).Get("counts.unknown").Int())
	require.NoError(t, r.Set(t.Context(), "account:candy:state:4", `{"status":"degraded","since":12,"wrong":3}`, time.Minute).Err())
	require.Equal(t, "unknown", request("POST", "/4/candy/release", 200).Get("state.status").String())
	request("POST", "/4/candy/release", 409)
}
