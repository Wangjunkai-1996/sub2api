package handler

import (
	"context"
	"encoding/json"
	middleware2 "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"
)

func (h *OpenAIGatewayHandler) SkydiveLease(c *gin.Context) {
	key, ok := middleware2.GetAPIKeyFromContext(c)
	subject, authed := middleware2.GetAuthSubjectFromContext(c)
	allow, err := strconv.ParseInt(os.Getenv("KKAI_SKYDIVE_INTERNAL_KEY_ID"), 10, 64)
	if err != nil || allow <= 0 || !ok || !authed || !liveEnabledForAPIKey(key) || key.ID != allow ||
		key.Group.Platform != service.PlatformOpenAI || key.GroupID == nil || key.User == nil || subject.UserID != key.User.ID {
		c.AbortWithStatus(http.StatusForbidden)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(c.Request.Body, 300<<10+1))
	var in struct {
		Probe bool            `json:"probe"`
		Model string          `json:"model"`
		Offer json.RawMessage `json:"offer"`
	}
	if err != nil || len(raw) > 300<<10 || json.Unmarshal(raw, &in) != nil || in.Model != "skydive" || (in.Probe && len(in.Offer) != 0) || (!in.Probe && !service.ValidSkydiveOffer(in.Offer)) {
		c.AbortWithStatus(400)
		return
	}
	ctx, cancel := context.WithTimeout(c.Request.Context(), 95*time.Second)
	defer cancel()
	if !in.Probe {
		if d := h.checkSecurityAudit(c, requestLogger(c, "handler.openai_gateway.skydive"), key, subject, service.ContentModerationProtocolOpenAIResponses, "skydive", in.Offer); d != nil && !d.AllowNextStage {
			h.openAISecurityAuditError(c, d)
			return
		}
	}
	sub, _ := middleware2.GetSubscriptionFromContext(c)
	if h.billingCacheService == nil || h.billingCacheService.CheckBillingEligibility(ctx, key.User, key, key.Group, sub, service.QuotaPlatform(ctx, key)) != nil {
		c.AbortWithStatus(403)
		return
	}
	if in.Probe {
		c.Header("Cache-Control", "no-store")
		if !h.gatewayService.SkydiveReady(ctx, key.GroupID) {
			c.AbortWithStatus(http.StatusServiceUnavailable)
			return
		}
		c.Header("X-KKAI-Skydive", "lease-v1")
		c.Status(http.StatusNoContent)
		return
	}
	release, acquired, err := h.concurrencyHelper.TryAcquireUserSlot(ctx, subject.UserID, subject.Concurrency)
	if err != nil || !acquired {
		c.AbortWithStatus(429)
		return
	}
	defer release()
	ctx = service.WithAccountModerationHook(ctx, func(accountID int64) error {
		if d := checkSelectedAccountModeration(c, accountID); d != nil && !d.AllowNextStage {
			return &accountModerationBlockedError{decision: d}
		}
		return nil
	})
	c.Header("X-Accel-Buffering", "no")
	c.Header("Cache-Control", "no-store")
	c.Header("Content-Type", "application/x-ndjson")
	var leased time.Time
	err = h.gatewayService.ServeSkydiveLease(ctx, key.GroupID, in.Offer, func(line []byte) error {
		if _, e := c.Writer.Write(append(line, '\n')); e != nil {
			return e
		}
		c.Writer.Flush()
		if leased.IsZero() {
			leased = time.Now()
		}
		return nil
	})
	// Signaling lifetime includes media negotiation. It is not a provider invoice.
	if !leased.IsZero() {
		requestLogger(c, "handler.openai_gateway.skydive").Info("skydive.lease.closed",
			zap.Int64("lease_ms", time.Since(leased).Milliseconds()),
			zap.String("provider_usage", "unreported"))
	}
	if err != nil && !c.Writer.Written() {
		c.AbortWithStatus(503)
	}
}
