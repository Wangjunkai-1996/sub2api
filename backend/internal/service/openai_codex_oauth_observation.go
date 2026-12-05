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
	businessWrites              int
	wsFirstFrame, wsLastFrame   string
	wsFailureStage              string
	wsAccepted                  bool
	wsCloseCode                 int
	wsClientDisconnect          string
}

func codexObservationFrom(ctx context.Context) *codexObservation {
	o, _ := ctx.Value(codexObservationKey{}).(*codexObservation)
	return o
}

func (o *codexObservation) observeWSFrame(event string) {
	switch event {
	case "codex.rate_limits", "response.created", "response.queued", "response.in_progress",
		"response.output_item.added", "response.output_item.done", "response.output_text.delta",
		"response.reasoning_summary_text.delta", "response.function_call_arguments.delta",
		"response.completed", "response.done", "response.failed", "response.incomplete", "error":
	default:
		event = "other"
	}
	if o.wsFirstFrame == "" {
		o.wsFirstFrame = event
	}
	o.wsLastFrame = event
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
		zap.Int("ws_business_writes", o.businessWrites),
		zap.String("ws_first_frame", o.wsFirstFrame), zap.String("ws_last_frame", o.wsLastFrame),
		zap.Bool("ws_accepted", o.wsAccepted), zap.String("ws_failure_stage", o.wsFailureStage),
		zap.Int("ws_close_code", o.wsCloseCode), zap.String("ws_client_disconnect", o.wsClientDisconnect),
		zap.Int64("first_output_ms", o.firstOutput.Milliseconds()), zap.String("outcome", outcome),
		zap.String("terminal", terminal), zap.Bool("partial_usage", err != nil && result.HasPartialCodexUsage()))
}
