package service

import (
	"context"
	"errors"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"go.uber.org/zap"
)

type codexObservationKey struct{}

// Keep counters local to an attempted account. Physical sends run in sequence
// and the summary contains no prompt, session token, or provider response ID.
type codexObservation struct {
	started                     time.Time
	inbound                     OpenAIClientTransport
	stream                      bool
	transport                   OpenAIUpstreamTransport
	fallback                    string
	acquires, prewarms, creates int
	reused                      bool
	acquireTime                 time.Duration
	firstOutput                 time.Duration
}

func codexObservationFrom(ctx context.Context) *codexObservation {
	o, _ := ctx.Value(codexObservationKey{}).(*codexObservation)
	return o
}

func (o *codexObservation) finish(ctx context.Context, result *OpenAIForwardResult, err error) {
	terminal := ""
	outcome := "error"
	switch {
	case errors.Is(err, ErrCodexUpstreamExecutionUncertain):
		outcome = "execution_uncertain"
	case err == nil && result != nil:
		outcome = "response"
	}
	if result != nil {
		terminal = result.UpstreamTerminalEvent
		if o.firstOutput == 0 && terminal != "" {
			// A unary response or a terminal-only stream delivers its first
			// meaningful result when the upstream turn completes.
			o.firstOutput = result.Duration
		}
	}
	logger.FromContext(ctx).Info("openai.codex_oauth.forward",
		zap.String("inbound", string(o.inbound)), zap.Bool("stream", o.stream),
		zap.String("upstream", string(o.transport)), zap.String("http_fallback", o.fallback),
		zap.Int("ws_acquires", o.acquires), zap.Bool("connection_reused", o.reused),
		zap.Int64("acquire_ms", o.acquireTime.Milliseconds()),
		zap.Int("prewarm_writes", o.prewarms), zap.Int("business_send_attempts", o.creates),
		zap.Int64("first_output_ms", o.firstOutput.Milliseconds()), zap.String("outcome", outcome),
		zap.String("terminal", terminal), zap.Bool("partial_usage", err != nil && result.HasPartialCodexUsage()))
}
