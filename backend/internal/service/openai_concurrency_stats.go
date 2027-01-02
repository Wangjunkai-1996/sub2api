package service

import (
	"context"
	"log/slog"
	"net/http"
	"time"
)

// Observation is independent of admission and recovery. A failed sample must
// never block an account or turn an upstream success into a gateway error.
type OpenAIConcurrencySample struct {
	Kind         string // start, success, transient, quota_5h, quota_7d or quota_reset
	Start        int
	Probe        bool
	Model        string
	RetryAfterMS int64
}

type OpenAIConcurrencyLimit struct {
	AtMS         int64  `json:"at_ms"`
	Current      int    `json:"current"`
	Start        int    `json:"start"`
	Peak10s      int    `json:"peak_10s"`
	Starts60s    int    `json:"starts_60s"`
	Reason       string `json:"reason"`
	Model        string `json:"model,omitempty"`
	Probe        bool   `json:"probe"`
	RetryAfterMS int64  `json:"retry_after_ms,omitempty"`
}

type OpenAIConcurrencyStats struct {
	Last               *OpenAIConcurrencyLimit `json:"last,omitempty"`
	Peak               int                     `json:"peak"`
	Limits             int                     `json:"limits"`
	Average            float64                 `json:"average"`
	Samples            int                     `json:"samples"`
	Recommended        int                     `json:"recommended,omitempty"`
	RecommendedSamples int                     `json:"recommended_samples,omitempty"`
	RecommendedLimits  int                     `json:"recommended_limits,omitempty"`
}

type openAIConcurrencyObserver interface {
	ObserveOpenAIConcurrency(context.Context, int64, OpenAIConcurrencySample) (int, error)
}

func (a *OpenAI429Attempt) observeConcurrency(sample OpenAIConcurrencySample) int {
	if a == nil || a.model != "" {
		return 0
	}
	observer, ok := a.cache.(openAIConcurrencyObserver)
	if !ok {
		return 0
	}
	if sample.Kind != "start" && !a.observed.CompareAndSwap(false, true) {
		return 0
	}
	sample.Start, sample.Probe = a.startConcurrency, a.probe
	ctx, cancel := context.WithTimeout(context.Background(), 40*time.Millisecond)
	defer cancel()
	count, err := observer.ObserveOpenAIConcurrency(ctx, a.accountID, sample)
	if err != nil {
		return 0
	}
	return count
}

// Record the admission load, even when the caller already released the slot.
func (a *OpenAI429Attempt) ObserveSuccess(result *OpenAIForwardResult, err error) {
	if a == nil || a.probe || a.startConcurrency <= 0 || err != nil || result == nil || result.ClientDisconnect || result.UpstreamTerminalStatusCode >= 400 {
		return
	}
	switch result.UpstreamTerminalEvent {
	case "", "response.completed", "response.done":
		a.observeConcurrency(OpenAIConcurrencySample{Kind: "success"})
	}
}

func (s *ConcurrencyService) OpenAIConcurrencyStats(ctx context.Context, accounts []Account) map[int64]*OpenAIConcurrencyStats {
	reader, ok := s.cache.(interface {
		GetOpenAIConcurrencyStatsBatch(context.Context, []int64) (map[int64]*OpenAIConcurrencyStats, error)
	})
	if !ok {
		return nil
	}
	ids := openAIObservationIDs(accounts)
	if len(ids) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, openAI429CacheTimeout)
	defer cancel()
	stats, err := reader.GetOpenAIConcurrencyStatsBatch(ctx, ids)
	if err != nil {
		slog.Warn("openai_concurrency_stats_read_failed", "error", err)
		return nil
	}
	for i := range accounts {
		account := &accounts[i]
		stat := stats[account.ID]
		if stat == nil || stat.Recommended == 0 {
			continue
		}
		capacity := account.Concurrency
		if account.EgressMode == EgressModePool {
			config, err := AccountEgressPoolConfigForRuntime(account, 0)
			if err != nil {
				capacity = 0
			} else {
				capacity = config.EffectiveCapacity()
			}
		}
		if capacity < stat.Recommended {
			// Old samples above the new limit don't establish a safe range below it.
			stat.Recommended, stat.RecommendedSamples, stat.RecommendedLimits = 0, 0, 0
		}
	}
	return stats
}

func (a *OpenAI429Attempt) observeLimit(ctx context.Context, disposition openAIOAuth429Disposition, resetAt *time.Time, headers http.Header) {
	reason := "transient"
	switch disposition {
	case openAIOAuth429Quota5h:
		reason = "quota_5h"
	case openAIOAuth429Quota7d:
		reason = "quota_7d"
	case openAIOAuth429QuotaReset, openAIOAuth429UsageLimit:
		reason = "quota_reset"
	}
	now := time.Now()
	if resetAt == nil {
		resetAt = parseRetryAfterResetTime(headers, now)
	}
	var retryMS int64
	if resetAt != nil && resetAt.After(now) {
		retryMS = resetAt.Sub(now).Milliseconds()
	}
	model := tempUnschedulableModel(ctx, nil)
	if model == "" {
		model, _ = ResolvedUpstreamModelFromContext(ctx)
	}
	if len(model) > 128 {
		model = ""
	}
	a.observeConcurrency(OpenAIConcurrencySample{Kind: reason, Model: model, RetryAfterMS: retryMS})
}
