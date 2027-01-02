package admin

import (
	"encoding/json"
	"io"
	"net/http"
	"strconv"

	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

// AppendSkydiveGroup adds one binding. Do not accept replacement or account
// fields here, including explicit nulls, duplicate keys and trailing objects.
func (h *AccountHandler) AppendSkydiveGroup(c *gin.Context) {
	ctx := c.Request.Context()
	subject, ok := middleware.GetAuthSubjectFromContext(c)
	role, _ := middleware.GetUserRoleFromContext(c)
	if !ok || subject.UserID <= 0 || role != service.RoleAdmin || adminaccess.RestrictedFromContext(ctx) != nil {
		response.Error(c, http.StatusForbidden, "Full admin access required")
		return
	}
	raw := c.Param("id")
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != raw || c.Request.URL.RawQuery != "" || c.ContentType() != "application/json" {
		response.BadRequest(c, "Expected one account and a JSON group_id")
		return
	}
	dec := json.NewDecoder(http.MaxBytesReader(c.Writer, c.Request.Body, 256))
	open, err := dec.Token()
	if err != nil || open != json.Delim('{') {
		response.BadRequest(c, "Expected one group_id")
		return
	}
	field, err := dec.Token()
	var groupID int64
	if err != nil || field != "group_id" || dec.Decode(&groupID) != nil || groupID <= 0 || dec.More() {
		response.BadRequest(c, "Expected one positive group_id")
		return
	}
	closeToken, err := dec.Token()
	if err != nil || closeToken != json.Delim('}') || dec.Decode(new(any)) != io.EOF {
		response.BadRequest(c, "Expected one group_id")
		return
	}
	api, ok := h.adminService.(service.SkydiveGroupAppender)
	if !ok {
		response.Error(c, http.StatusServiceUnavailable, "Skydive group binding unavailable")
		return
	}
	changed, err := api.AppendSkydiveGroup(ctx, id, groupID)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, gin.H{"added": changed})
}
