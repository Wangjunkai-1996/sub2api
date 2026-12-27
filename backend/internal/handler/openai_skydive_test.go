package handler

import (
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"net/http/httptest"
	"testing"
)

func TestSkydiveInternalOnly(t *testing.T) {
	for _, id := range []string{"", "101"} {
		t.Setenv("KKAI_SKYDIVE_INTERNAL_KEY_ID", id)
		w := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(w)
		c.Request = httptest.NewRequest("POST", "/backend-api/codex/skydive/lease", nil)
		new(OpenAIGatewayHandler).SkydiveLease(c)
		require.Equal(t, 403, w.Code)
	}
}
