package service

import (
	"context"
	"errors"
	"math"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"go.uber.org/zap"
)

// ImageUsageIntent contains only the normalized charge and the usage row.
// Never serialize a relay input: it contains credentials and provider headers.
type ImageUsageIntent struct {
	Version  int
	Command  UsageBillingCommand
	Log      UsageLog
	Platform string
}

type ImageUsageRepository interface {
	CheckImageUsageReady(context.Context) error
	EnqueueImageUsage(context.Context, *ImageUsageIntent) (int64, error)
	// ID zero claims the oldest due retry. A nil item means no work.
	SettleImageUsage(context.Context, int64) (*ImageUsageIntent, *UsageBillingApplyResult, error)
}

var errImageUsageUnavailable = errors.New("private image usage could not be confirmed")

func (i *ImageUsageIntent) Validate() error {
	if i == nil || i.Version != 1 {
		return errImageUsageUnavailable
	}
	c, l := &i.Command, &i.Log
	if c.RequestID == "" || len(c.RequestID) > 64 || len(c.RequestFingerprint) != 64 || len(c.RequestPayloadHash) != 64 || c.Model == "" || l.CreatedAt.IsZero() ||
		c.APIKeyID <= 0 || c.AccountID <= 0 || c.UserID <= 0 || c.ImageCount <= 0 ||
		c.RequestID != l.RequestID || c.APIKeyID != l.APIKeyID || c.AccountID != l.AccountID ||
		c.UserID != l.UserID || c.Model != l.Model || c.ImageCount != l.ImageCount || c.BillingType != l.BillingType ||
		valueOrZero(c.SubscriptionID) != valueOrZero(l.SubscriptionID) ||
		l.User != nil || l.APIKey != nil || l.Account != nil || l.Group != nil || l.Subscription != nil ||
		(c.SubscriptionCost > 0 && (valueOrZero(c.SubscriptionID) <= 0 || c.BalanceCost > 0 || c.BillingType != BillingTypeSubscription)) {
		return errImageUsageUnavailable
	}
	for _, cost := range []float64{c.BalanceCost, c.SubscriptionCost, c.APIKeyQuotaCost, c.APIKeyRateLimitCost, c.AccountQuotaCost, l.ActualCost, l.TotalCost} {
		if cost < 0 || math.IsNaN(cost) || math.IsInf(cost, 0) {
			return errImageUsageUnavailable
		}
	}
	// Simple mode may consume just the rate window. Zero-priced images still
	// need a committed log and dedup key.
	actual := QuantizeUsageBillingAmount(l.ActualCost)
	charge := c.BalanceCost + c.SubscriptionCost
	if charge == 0 {
		charge = c.APIKeyRateLimitCost
	}
	if charge != actual ||
		(c.APIKeyQuotaCost > 0 && c.APIKeyQuotaCost != actual) ||
		(c.APIKeyRateLimitCost > 0 && c.APIKeyRateLimitCost != actual) {
		return errImageUsageUnavailable
	}
	return nil
}

// Avoid paying the provider when the outbox is already known to be unavailable.
// This check never substitutes for the committed insert after generation.
func (s *OpenAIGatewayService) imageUsageReady(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if s.imageUsageRepo == nil || s.imageUsageRepo.CheckImageUsageReady(ctx) != nil {
		logger.L().Error("openai.images.usage_store_unavailable")
		return false
	}
	return true
}

// PreparePrivateImageUsage persists the price and output count before the
// handler releases any JSON. The returned task only accelerates settlement.
func (s *OpenAIGatewayService) PreparePrivateImageUsage(ctx context.Context, input *OpenAIRecordUsageInput) (UsageRecordTask, error) {
	if s.imageUsageRepo == nil || input == nil || input.Result == nil || input.Result.ImageCount < 1 ||
		input.APIKey == nil || input.User == nil || input.Account == nil || !s.RequireImageUsageIntent(input.APIKey) {
		return nil, errImageUsageUnavailable
	}
	ctx, cancel := detachedBillingContext(ctx)
	defer cancel()
	var task UsageRecordTask
	err := s.recordUsage(ctx, input, &task)
	return task, err
}

func (s *OpenAIGatewayService) queueImageUsage(ctx context.Context, log *UsageLog, p *postUsageBillingParams) (UsageRecordTask, error) {
	// usage_logs.request_id is 64 characters. Preserve uniqueness for a
	// maximum-length correlation ID after adding the client/local prefix.
	if len(log.RequestID) > 64 {
		log.RequestID = HashUsageRequestPayload([]byte(log.RequestID))
	}
	cmd := buildUsageBillingCommand(log.RequestID, log, p)
	if cmd == nil {
		return nil, errImageUsageUnavailable
	}
	intent := ImageUsageIntent{Version: 1, Command: *cmd, Log: *log, Platform: p.Platform}
	// Bound client-controlled metadata to the usage_logs columns. An oversized
	// header must not cause every future settlement attempt to fail.
	if log.ImageInputSize != nil && len(*log.ImageInputSize) > 32 {
		intent.Log.ImageInputSize = nil
	}
	if log.UserAgent != nil {
		ua := truncateUTF8(strings.ToValidUTF8(*log.UserAgent, ""), 512)
		intent.Log.UserAgent = &ua
	}
	if log.IPAddress != nil && len(*log.IPAddress) > 45 {
		intent.Log.IPAddress = nil
	}
	if err := intent.Validate(); err != nil {
		return nil, err
	}
	// Retain the validated response in the handler throughout transient
	// outages. Only retry the immutable intent, never the image POST.
	id, err := s.imageUsageRepo.EnqueueImageUsage(ctx, &intent)
	for _, delay := range []time.Duration{100 * time.Millisecond, 400 * time.Millisecond, 1500 * time.Millisecond, 3 * time.Second} {
		if err == nil || errors.Is(err, ErrUsageBillingRequestConflict) {
			break
		}
		logger.L().Warn("openai.images.usage_insert_retry", zap.Int64("api_key_id", cmd.APIKeyID), zap.Duration("delay", delay))
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(delay):
		}
		id, err = s.imageUsageRepo.EnqueueImageUsage(ctx, &intent)
	}
	if err != nil || id == 0 {
		return nil, err
	}
	p.DeductionKey = balanceNotifyDeductionKey(cmd.APIKeyID, cmd.RequestID)
	return func(parent context.Context) {
		work, cancel := detachedBillingContext(parent)
		defer cancel()
		_, result, err := s.imageUsageRepo.SettleImageUsage(work, id)
		if err != nil {
			logger.L().Error("openai.images.usage_pending", zap.Int64("intent_id", id), zap.Int64("api_key_id", cmd.APIKeyID))
			return
		}
		if result != nil && result.Applied {
			finishUsageBilling(work, p, s.billingDeps(), result)
		}
	}, nil
}

func (s *OpenAIGatewayService) startImageUsageRecovery(keys *APIKeyService) {
	if s.imageUsageRepo == nil {
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	s.stopImageUsageRecovery = func() { cancel(); <-done }
	go func() {
		defer close(done)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			s.recoverImageUsageBatch(ctx, keys)
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
}

func (s *OpenAIGatewayService) recoverImageUsageBatch(ctx context.Context, keys *APIKeyService) {
	defer func() {
		if recover() != nil {
			logger.L().Error("openai.images.usage_recovery_panic")
		}
	}()
	for n := 0; n < 32 && ctx.Err() == nil; n++ {
		work, cancel := context.WithTimeout(ctx, postUsageBillingTimeout)
		item, result, err := s.imageUsageRepo.SettleImageUsage(work, 0)
		cancel()
		if err != nil {
			if ctx.Err() == nil {
				logger.L().Error("openai.images.usage_recovery_failed", zap.Bool("conflict", errors.Is(err, ErrUsageBillingRequestConflict)))
			}
			return
		}
		if item == nil {
			return
		}
		if result == nil || !result.Applied {
			continue
		}
		// No live request or raw API key is needed to reconcile the caches.
		c := &item.Command
		logger.L().Info("openai.images.usage_recovered", zap.Int64("api_key_id", c.APIKeyID), zap.Int64("account_id", c.AccountID), zap.Int("image_count", c.ImageCount))
		cacheCtx, finish := context.WithTimeout(ctx, 5*time.Second)
		if cache := s.billingCacheService; cache != nil {
			if c.BalanceCost > 0 {
				_ = cache.InvalidateUserBalance(cacheCtx, c.UserID)
				updateUsagePlatformQuota(cacheCtx, s.billingDeps(), c.UserID, item.Platform, c.BalanceCost)
			}
			if c.SubscriptionCost > 0 && item.Log.GroupID != nil {
				_ = cache.InvalidateSubscription(cacheCtx, c.UserID, *item.Log.GroupID)
			}
			if c.APIKeyRateLimitCost > 0 {
				_ = cache.InvalidateAPIKeyRateLimit(cacheCtx, c.APIKeyID)
			}
		}
		if result.APIKeyQuotaExhausted && keys != nil {
			keys.InvalidateAuthCacheByUserID(cacheCtx, c.UserID)
		}
		if s.deferredService != nil {
			s.deferredService.ScheduleLastUsedUpdate(c.AccountID)
		}
		finish()
	}
}
