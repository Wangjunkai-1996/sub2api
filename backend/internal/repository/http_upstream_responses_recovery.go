package repository

import (
	"log/slog"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
)

// Kept under the existing per-proxy mutex. A generation ends only on
// fallback or full recovery. Late completions cannot reopen a new generation.
type openAIRecovery struct {
	epoch                    uint64
	limit, active, successes int
	since, reopened          time.Time
	penalty                  int
}

func (s *openAIHTTP2FallbackState) selectStream(a *service.ResponsesAttempt, cfg openAIHTTP2Settings) string {
	mode, epoch := s.admit(time.Now())
	if mode != upstreamProtocolModeOpenAIH1Fallback {
		a.Report = func(terminal string, err error) {
			broken := isOpenAIHTTP2CompatibilityError(err) || mode == upstreamProtocolModeOpenAIProbe && terminal == "missing"
			event, until := s.settle(time.Now(), cfg, epoch, terminal == "completed", broken)
			if event != "" {
				slog.Info("openai_http2_proxy_recovery", "route_id", a.RouteID, "transition", event, "fallback_until", until)
			}
		}
	}
	return mode
}

func (s *openAIHTTP2FallbackState) admit(now time.Time) (string, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := &s.recovery
	if s.fallbackUntil.IsZero() {
		return upstreamProtocolModeOpenAIH2, r.epoch
	}
	if now.Before(s.fallbackUntil) || r.active >= r.limit || (r.active > 0 && r.successes >= 2*r.limit && now.Sub(r.since) >= 30*time.Second) {
		return upstreamProtocolModeOpenAIH1Fallback, r.epoch
	}
	if r.since.IsZero() {
		r.since = now
	}
	r.active++
	return upstreamProtocolModeOpenAIProbe, r.epoch
}

func (s *openAIHTTP2FallbackState) settle(now time.Time, cfg openAIHTTP2Settings, epoch uint64, completed, broken bool) (string, time.Time) {
	s.mu.Lock()
	defer s.mu.Unlock()
	r := &s.recovery
	if epoch != r.epoch {
		return "", time.Time{}
	}
	if s.fallbackUntil.IsZero() {
		// Count failures over the configured window even when clean requests interleave.
		if !broken {
			return "", time.Time{}
		}
		if ok, _ := s.recordFailureLocked(now, cfg.fallbackErrorThreshold, cfg.fallbackWindow, cfg.fallbackTTL); !ok {
			return "", time.Time{}
		}
		if now.Sub(r.reopened) >= cfg.fallbackTTL {
			r.penalty = 0
		}
	} else {
		r.active--
		if !broken {
			if completed {
				r.successes++
			}
			// Wait for outstanding probes at the current limit. This also
			// prevents an in-flight failure being masked by promotion.
			if !completed || r.successes < 2*r.limit || now.Sub(r.since) < 30*time.Second || r.active != 0 {
				return "", time.Time{}
			}
			if r.limit < 4 {
				r.limit *= 2
				r.successes, r.since = 0, now
				return "ramp", time.Time{}
			}
			r.limit, r.reopened = 0, now
			r.epoch++
			s.fallbackUntil = time.Time{}
			return "restored", time.Time{}
		}
	}
	*r = openAIRecovery{epoch: r.epoch + 1, limit: 1, penalty: min(r.penalty+1, 4)}
	s.fallbackUntil = now.Add(cfg.fallbackTTL << (r.penalty - 1))
	return "fallback", s.fallbackUntil
}
