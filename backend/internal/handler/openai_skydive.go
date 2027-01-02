package handler

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"os"
	"strconv"
	"time"

	middleware2 "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

func skydiveTarget(key *service.APIKey, userID int64) (service.SkydiveTarget, bool) {
	if !liveEnabledForAPIKey(key) || !service.IsSkydiveGroup(key.Group) ||
		key.GroupID == nil || *key.GroupID != key.Group.ID || key.Group.ID <= 0 ||
		key.User == nil || userID <= 0 || userID != key.User.ID || userID != key.UserID ||
		key.ID <= 0 || os.Getenv("KKAI_SKYDIVE_INTERNAL_KEY_ID") != strconv.FormatInt(key.ID, 10) ||
		os.Getenv("KKAI_SKYDIVE_GROUP_ID") != strconv.FormatInt(key.Group.ID, 10) {
		return service.SkydiveTarget{}, false
	}
	raw := os.Getenv("KKAI_SKYDIVE_ACCOUNT_ID")
	if raw == "auto" {
		return service.SkydiveTarget{GroupID: key.Group.ID, Auto: true}, true
	}
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != raw {
		return service.SkydiveTarget{}, false
	}
	return service.SkydiveTarget{GroupID: key.Group.ID, AccountID: id}, true
}

func skydiveUnavailable(c *gin.Context, err error) {
	failure := classifySelectionFailureError(err, noAccountErrorClassification{Status: http.StatusServiceUnavailable})
	failure.applyRetryAfter(c)
	c.AbortWithStatus(failure.Status)
}

func (h *OpenAIGatewayHandler) SkydiveLease(c *gin.Context) {
	key, ok := middleware2.GetAPIKeyFromContext(c)
	subject, authed := middleware2.GetAuthSubjectFromContext(c)
	target, allowed := skydiveTarget(key, subject.UserID)
	if !ok || !authed || !allowed {
		c.AbortWithStatus(http.StatusForbidden)
		return
	}
	raw, err := io.ReadAll(io.LimitReader(c.Request.Body, 300<<10+1))
	var in struct {
		Probe   bool            `json:"probe"`
		Model   string          `json:"model"`
		OrderID string          `json:"order_id"`
		Offer   json.RawMessage `json:"offer"`
	}
	if err != nil || len(raw) > 300<<10 || json.Unmarshal(raw, &in) != nil || in.Model != "skydive" ||
		(in.Probe && (len(in.Offer) != 0 || in.OrderID != "")) || (!in.Probe && !service.ValidSkydiveOffer(in.Offer)) {
		c.AbortWithStatus(http.StatusBadRequest)
		return
	}
	c.Header("Cache-Control", "no-store")
	ctx, cancel := context.WithTimeout(c.Request.Context(), 95*time.Second)
	defer cancel()
	var result service.SkydiveLeaseResult
	if !in.Probe {
		order, parseErr := uuid.Parse(in.OrderID)
		if parseErr != nil || order.Version() != 4 || order.String() != in.OrderID {
			c.AbortWithStatus(http.StatusBadRequest)
			return
		}
		leaseRef := uuid.NewString()
		c.Header("X-KKAI-Lease-Ref", leaseRef)
		defer func() {
			requestLogger(c, "handler.openai_gateway.skydive").Info("skydive.lease.closed",
				zap.String("order_ref", service.SkydiveReference(in.OrderID)),
				zap.String("lease_ref", leaseRef),
				zap.String("provider_session_ref", result.ProviderSessionRef),
				zap.Int64("account_id", result.AccountID),
				zap.Int64("lease_ms", result.LeaseMS),
				zap.Int("http_status", c.Writer.Status()),
				zap.Int("upstream_status", result.UpstreamStatus),
				zap.String("upstream_denial", result.UpstreamDenial),
				zap.String("upstream_denial_shape", result.UpstreamDenialShape),
				zap.String("upstream_denial_reason", result.UpstreamDenialReason),
				zap.Int("auto_pool_size", result.AutoPoolSize),
				zap.Int("candidate_count", result.CandidateCount),
				zap.Int("top_k", result.TopK),
				zap.Bool("sticky_previous_hit", result.StickyPreviousHit),
				zap.Bool("sticky_session_hit", result.StickySessionHit),
				zap.String("provider_usage", "unreported"))
		}()
		if d := h.checkSecurityAudit(c, requestLogger(c, "handler.openai_gateway.skydive"), key, subject, service.ContentModerationProtocolOpenAIResponses, "skydive", in.Offer); d != nil && !d.AllowNextStage {
			h.openAISecurityAuditError(c, d)
			return
		}
	}
	sub, _ := middleware2.GetSubscriptionFromContext(c)
	if h.billingCacheService == nil || h.billingCacheService.CheckBillingEligibility(ctx, key.User, key, key.Group, sub, service.QuotaPlatform(ctx, key)) != nil {
		c.AbortWithStatus(http.StatusForbidden)
		return
	}
	if in.Probe {
		if err := h.gatewayService.SkydiveReady(ctx, target); err != nil {
			skydiveUnavailable(c, err)
			return
		}
		c.Header("X-KKAI-Skydive", "lease-v2")
		c.Status(http.StatusNoContent)
		return
	}
	release, acquired, err := h.concurrencyHelper.TryAcquireUserSlot(ctx, subject.UserID, subject.Concurrency)
	if err != nil || !acquired {
		c.AbortWithStatus(http.StatusTooManyRequests)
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
	c.Header("Content-Type", "application/x-ndjson")
	result, err = h.gatewayService.ServeSkydiveLease(ctx, target, in.Offer, func(line []byte) error {
		if _, e := c.Writer.Write(append(line, '\n')); e != nil {
			return e
		}
		c.Writer.Flush()
		return nil
	})
	if err != nil && !c.Writer.Written() {
		skydiveUnavailable(c, err)
	}
}
