package routes

import (
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSkydiveLeaseRouteAdmission(t *testing.T) {
	t.Setenv("KKAI_SKYDIVE_INTERNAL_KEY_ID", "301")
	for _, tc := range []struct {
		model  string
		status int
	}{{"text-only", 404}, {"skydive", 403}} {
		g := allowlistGroup(service.PlatformOpenAI, true, tc.model)
		g.AllowLive = true
		router := newGatewayRoutesTestRouterWithGroup(g)
		for _, body := range []string{`{"model":"skydive","probe":true}`, `{"model":"skydive","offer":{}}`} {
			req := httptest.NewRequest(http.MethodPost, "/backend-api/codex/skydive/lease", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			w := httptest.NewRecorder()
			router.ServeHTTP(w, req)
			require.Equal(t, tc.status, w.Code, w.Body.String())
			if tc.status == 404 {
				require.Contains(t, w.Body.String(), "model_not_found")
			}
		}
	}
}
