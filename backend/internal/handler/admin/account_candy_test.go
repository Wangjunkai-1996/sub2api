//go:build unit

package admin

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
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
func (r candyAdminRepo) GetByIDs(ctx context.Context, ids []int64) ([]*service.Account, error) {
	var out []*service.Account
	for _, id := range ids {
		if a, err := r.GetByID(ctx, id); err == nil {
			out = append(out, a)
		}
	}
	return out, nil
}

func (r candyAdminRepo) BulkUpdate(_ context.Context, ids []int64, u service.AccountBulkUpdate) (int64, error) {
	for k, v := range u.Extra {
		r.a.Extra[k] = v
	}
	return int64(len(ids)), nil
}

func (r candyAdminRepo) ListAllWithFilters(context.Context, string, string, string, string, int64, string) ([]service.Account, error) {
	return []service.Account{r.a}, nil
}

func (candyAdminRepo) ValidateCandyGroups(context.Context, []int64) error { return nil }
func (candyAdminRepo) ApplyCandyGroups(context.Context, int64, []int64) (bool, error) {
	return false, nil
}

func TestCandyAdminEndpoints(t *testing.T) {
	db := miniredis.RunT(t)
	r := redis.NewClient(&redis.Options{Addr: db.Addr()})
	t.Cleanup(func() { _ = r.Close() })
	repo := candyAdminRepo{a: service.Account{ID: 4, Extra: map[string]any{}, Platform: service.PlatformOpenAI, Type: service.AccountTypeOAuth, Status: service.StatusActive, Credentials: map[string]any{"access_token": "secret-probe-token"}}}
	checks := service.ProvideAccountTestService(repo, nil, nil, nil, nil, nil, nil, nil, &service.OpenAIGatewayService{}, service.NewSettingService(newTestSettingRepo(), &config.Config{}), nil, r)
	admin := newStubAdminService()
	admin.accounts = []service.Account{repo.a}
	h := NewAccountHandler(admin, nil, nil, nil, nil, nil, nil, nil, checks, nil, nil, nil, nil, nil)
	router := gin.New()
	router.GET("/accounts", h.List)
	router.GET("/accounts/candy/settings", h.CandySettings)
	router.PUT("/accounts/candy/settings", h.UpdateCandySettings)
	router.PUT("/accounts/candy/auto", h.SetCandyAuto)
	router.GET("/accounts/candy/stats", h.CandyStats)
	router.GET("/accounts/:id/candy", h.CandyAccount)
	router.POST("/accounts/:id/candy/:operation", h.CandyAccount)
	body := "{}"
	request := func(method, path string, code int) gjson.Result {
		t.Helper()
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(method, "/accounts"+path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		router.ServeHTTP(rec, req)
		require.Equal(t, code, rec.Code, rec.Body.String())
		require.NotContains(t, rec.Body.String(), "secret-probe-token")
		return gjson.Get(rec.Body.String(), "data")
	}
	settings := request("GET", "/candy/settings", 200)
	require.Equal(t, "monitor", settings.Get("mode").String())
	require.True(t, settings.Get("group_routing.enabled").Bool())
	require.JSONEq(t, "[13]", settings.Get("group_routing.degraded").Raw)
	require.JSONEq(t, "[]", settings.Get("group_routing.normal").Raw)
	require.JSONEq(t, "[]", settings.Get("group_routing.suspect").Raw)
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

	var payload map[string]any
	require.NoError(t, json.Unmarshal([]byte(settings.Raw), &payload))
	payload["group_routing"] = service.CandyGroupRouting{Enabled: true, Normal: []int64{12, 44}, Degraded: []int64{}}
	for _, legacy := range []bool{false, true} {
		if legacy {
			delete(payload, "group_routing")
		}
		raw, err := json.Marshal(payload)
		require.NoError(t, err)
		body = string(raw)
		request("PUT", "/candy/settings", 200)
		saved := request("GET", "/candy/settings", 200)
		require.True(t, saved.Get("group_routing.enabled").Bool())
		require.JSONEq(t, "[12,44]", saved.Get("group_routing.normal").Raw)
		require.JSONEq(t, "[]", saved.Get("group_routing.degraded").Raw)
	}

	for _, body = range []string{`{}`, `{"account_ids":[4]}`, `{"account_ids":[],"enabled":false}`, `{"account_ids":[-1],"enabled":true}`, `{"account_ids":[4,4],"enabled":false}`} {
		request("PUT", "/candy/auto", 400)
	}
	body = `{"account_ids":[4,99],"enabled":false}`
	result := request("PUT", "/candy/auto", 200)
	require.JSONEq(t, "[4]", result.Get("updated_ids").Raw)
	require.JSONEq(t, "[99]", result.Get("skipped_ids").Raw)
	require.True(t, request("GET", "/4/candy", 200).Get("state.auto_stopped").Bool())
	require.True(t, request("GET", "?lite=1&candy_status=stopped", 200).Get("items.0.candy_state.auto_stopped").Bool())
	body = `{"account_ids":[4],"enabled":true}`
	request("PUT", "/candy/auto", 200)
	require.False(t, request("GET", "/4/candy", 200).Get("state.auto_stopped").Bool())
}
