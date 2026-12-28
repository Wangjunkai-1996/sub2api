package admin

import (
	"strconv"

	"github.com/Wei-Shaw/sub2api/internal/pkg/response"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
)

func candyHours(c *gin.Context) int {
	n, _ := strconv.Atoi(c.DefaultQuery("candy_hours", "24"))
	return n
}

func (h *AccountHandler) CandySettings(c *gin.Context) {
	p, err := h.accountTestService.CandySettings(c.Request.Context())
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, p)
}

func (h *AccountHandler) UpdateCandySettings(c *gin.Context) {
	var input struct {
		service.CandySettings
		Routing *service.CandyGroupRouting `json:"group_routing"`
	}
	if c.ShouldBindJSON(&input) != nil {
		response.BadRequest(c, "Invalid settings")
		return
	}
	p := input.CandySettings
	if input.Routing == nil {
		// An older settings page must not implicitly disable or reset routing.
		current, err := h.accountTestService.CandySettings(c.Request.Context())
		if err != nil {
			response.ErrorFrom(c, err)
			return
		}
		p.GroupRouting = current.GroupRouting
	} else {
		p.GroupRouting = *input.Routing
	}
	if err := h.accountTestService.UpdateCandySettings(c.Request.Context(), p); err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, p)
}

func (h *AccountHandler) CandyStats(c *gin.Context) {
	stats, err := h.accountTestService.CandyStats(c.Request.Context(), candyHours(c), c.Query("candy_model"))
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, stats)
}

func (h *AccountHandler) SetCandyAuto(c *gin.Context) {
	var input struct {
		IDs     []int64 `json:"account_ids" binding:"required,min=1,max=500,dive,gt=0"`
		Enabled *bool   `json:"enabled" binding:"required"`
	}
	if c.ShouldBindJSON(&input) != nil {
		response.BadRequest(c, "Invalid candy detection settings")
		return
	}
	result, err := h.accountTestService.SetCandyAuto(c.Request.Context(), input.IDs, *input.Enabled)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, result)
}

func (h *AccountHandler) CandyAccount(c *gin.Context) {
	id, err := strconv.ParseInt(c.Param("id"), 10, 64)
	if err != nil || id <= 0 {
		response.BadRequest(c, "Invalid account ID")
		return
	}
	ctx := c.Request.Context()
	if op := c.Param("operation"); op != "" {
		if op != "manual" && op != "diagnostic" && op != "release" {
			response.BadRequest(c, "Invalid operation")
			return
		}
		if err = h.accountTestService.CandyAction(ctx, id, op); err != nil {
			response.ErrorFrom(c, err)
			return
		}
	}
	detail, err := h.accountTestService.CandyDetail(ctx, id)
	if err != nil {
		response.ErrorFrom(c, err)
		return
	}
	response.Success(c, detail)
}
