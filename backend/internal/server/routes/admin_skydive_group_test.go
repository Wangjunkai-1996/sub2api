//go:build unit

package routes

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/handler"
	adminhandler "github.com/Wei-Shaw/sub2api/internal/handler/admin"
	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type appendGroupStub struct {
	service.AdminService
	calls [][2]int64
}

func (s *appendGroupStub) AppendSkydiveGroup(_ context.Context, id, groupID int64) (bool, error) {
	s.calls = append(s.calls, [2]int64{id, groupID})
	return len(s.calls) == 1, nil
}

func TestAppendSkydiveGroupRoute(t *testing.T) {
	const path = "/api/v1/admin/accounts/17/skydive-group"
	const good = `{"group_id":23}`
	stub := &appendGroupStub{}
	account := adminhandler.NewAccountHandler(stub, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	r := gin.New()
	var role string
	admin := r.Group("/api/v1/admin", func(c *gin.Context) {
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: 1})
		c.Set(string(middleware.ContextKeyUserRole), role)
	})
	registerAccountRoutes(admin, &handler.Handlers{Admin: &handler.AdminHandlers{Account: account}}, func(c *gin.Context) { c.Next() })
	send := func(endpoint, body string, principal *adminaccess.Principal) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, endpoint, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if principal != nil {
			req = req.WithContext(adminaccess.WithPrincipal(req.Context(), principal))
		}
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		return rec
	}
	role = service.RoleUser
	require.Equal(t, 403, send(path, good, nil).Code)
	role = service.RoleAdmin
	scoped := &adminaccess.Principal{Policy: adminaccess.Policy{Rules: []adminaccess.Rule{{Permissions: []string{"accounts.groups"}, AllGroups: true, AccountTypes: []string{"oauth"}}}}}
	require.False(t, adminaccess.RouteAllowed(scoped.Policy, "POST", "/api/v1/admin/accounts/:id/skydive-group"))
	require.Equal(t, 403, send(path, good, scoped).Code)
	for _, body := range []string{"", `{}`, `{"group_id":0}`, `{"group_id":"23"}`, `{"group_id":23,"group_ids":[]}`,
		`{"group_id":23,"extra":null}`, `{"group_id":23,"group_id":23}`, `{"group_id":23,"proxy_id":2}`, good + good, good + strings.Repeat(" ", 260)} {
		require.Equal(t, 400, send(path, body, nil).Code, body)
	}
	require.Equal(t, 400, send(path+"?proxy_id=1", good, nil).Code)
	require.Empty(t, stub.calls)
	require.Contains(t, send(path, good, nil).Body.String(), `"added":true`)
	require.Contains(t, send(path, good, &adminaccess.Principal{Policy: adminaccess.Policy{FullAccess: true}}).Body.String(), `"added":false`)
	require.Equal(t, [][2]int64{{17, 23}, {17, 23}}, stub.calls)
}

func TestAppendSkydiveGroupRegisteredAuthorization(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, full := range []bool{false, true} {
		policy := adminaccess.Policy{Rules: []adminaccess.Rule{{Permissions: []string{"accounts.groups"}, AllGroups: true, AccountTypes: []string{"oauth"}}}}
		if full {
			policy = adminaccess.Policy{FullAccess: true}
		}
		settings := service.NewSettingService(nil, nil)
		settings.SetScopedAdminKeyRepository(&scopedRouteKeys{})
		key, _, err := settings.CreateScopedAdminKey(t.Context(), service.ScopedAdminKeyInput{Name: "test", Enabled: true, Policy: policy, ConfirmFullAccess: full}, 9)
		require.NoError(t, err)
		users := service.NewUserService(&scopedRouteUsers{}, nil, nil, nil)
		auth := middleware.NewAdminAuthMiddleware(nil, users, settings, nil)
		stub := &appendGroupStub{}
		account := adminhandler.NewAccountHandler(stub, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
		r := gin.New()
		RegisterAdminRoutes(r.Group("/api/v1"), &handler.Handlers{Admin: &handler.AdminHandlers{Account: account}}, auth, middleware.AuditLogMiddleware(func(c *gin.Context) { c.Next() }), middleware.StepUpAuthMiddleware(func(c *gin.Context) { c.Next() }), nil, nil)
		req := httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/17/skydive-group", strings.NewReader(`{"group_id":23}`))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("x-api-key", key)
		rec := httptest.NewRecorder()
		r.ServeHTTP(rec, req)
		if full {
			require.Equal(t, http.StatusOK, rec.Code)
			require.Equal(t, [][2]int64{{17, 23}}, stub.calls)
		} else {
			require.Equal(t, http.StatusForbidden, rec.Code)
			require.Empty(t, stub.calls)
		}
	}
}
