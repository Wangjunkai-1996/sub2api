package service

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/tidwall/gjson"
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
	wsAcceptedFrame             string
	wsError                     []zap.Field
	wsCloseCode                 int
	wsClientDisconnect          string
}

func codexObservationFrom(ctx context.Context) *codexObservation {
	o, _ := ctx.Value(codexObservationKey{}).(*codexObservation)
	return o
}

func (o *codexObservation) observeWSFrame(event string, accepted bool) {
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
	if accepted && o.wsAcceptedFrame == "" {
		o.wsAcceptedFrame = event
	}
	o.wsLastFrame = event
}

func (o *codexObservation) observeWSError(payload []byte, code, errorType, message string, hasResponseRef, earlierFrame, wroteDownstream bool) {
	fields := gjson.GetManyBytes(payload, "error", "code", "error_type", "message",
		"status", "status_code", "error.status", "error.status_code")
	hasNested := fields[0].IsObject()
	hasTopLevel := fields[1].Exists() || fields[2].Exists() || fields[3].Exists()
	shape := "other"
	switch {
	case hasNested && hasTopLevel:
		shape = "mixed"
	case hasNested:
		shape = "nested"
	case hasTopLevel:
		shape = "top_level"
	}
	code = firstNonEmpty(code, fields[1].String())
	errorType = firstNonEmpty(errorType, fields[2].String())
	message = firstNonEmpty(message, fields[3].String())
	class, _ := classifyOpenAIWSErrorEventFromRaw(code, errorType, message)
	safeCode := codexWSErrorLogValue(code)
	switch {
	case safeCode == "server_is_overloaded", safeCode == "slow_down",
		isOpenAIUpstreamCapacityShedEvent(payload):
		class = "capacity_shed"
	case codexOAuthSizeRejection(safeCode):
		class = "message_too_large"
	}
	acceptance := "none"
	switch {
	case o.wsAcceptedFrame != "":
		acceptance = "response_event"
	case hasResponseRef:
		acceptance = "error_response_reference"
	case earlierFrame:
		acceptance = "earlier_frame"
	case wroteDownstream:
		acceptance = "downstream_output"
	}
	o.wsError = []zap.Field{
		zap.String("ws_error_shape", shape), zap.String("ws_error_class", class),
		zap.String("ws_error_code", safeCode), zap.String("ws_error_type", codexWSErrorLogValue(errorType)),
		zap.String("ws_error_acceptance", acceptance), zap.Bool("ws_error_has_response_reference", hasResponseRef),
	}
	for _, field := range fields[4:] {
		status, err := strconv.Atoi(field.Raw)
		if err == nil && status >= http.StatusBadRequest && status <= 599 {
			o.wsError = append(o.wsError, zap.Int("ws_error_status", status))
			break
		}
	}
}

func codexWSErrorLogValue(raw string) string {
	value := strings.ToLower(strings.TrimSpace(raw))
	switch value {
	case "", "authentication_error", "bad_request", "context_length_exceeded", "content_policy_violation",
		"forbidden", "insufficient_quota", "internal_error", "invalid_api_key", "invalid_encrypted_content",
		"invalid_request_error", "invalid_value", "model_not_found", "permission_error",
		"previous_response_not_found", "rate_limit_error", "rate_limit_exceeded", "server_error",
		"server_is_overloaded", "service_unavailable_error", "slow_down", "unauthorized",
		"unsupported_parameter", "upgrade_required", "upstream_error", "usage_limit_reached",
		"websocket_connection_limit_reached", "websocket_message_too_large",
		"websocket_not_supported", "websocket_request_too_large", "websocket_unsupported":
		return value
	default:
		return "other"
	}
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
	fields := []zap.Field{
		zap.String("inbound", string(o.inbound)), zap.Bool("stream", o.stream),
		zap.String("upstream", string(o.transport)), zap.String("http_fallback", o.fallback),
		zap.Int("ws_acquires", o.acquires), zap.Bool("connection_reused", o.reused),
		zap.Int64("acquire_ms", o.acquireTime.Milliseconds()),
		zap.Int("prewarm_writes", o.prewarms), zap.Int("business_send_attempts", o.creates),
		zap.Int("ws_business_writes", o.businessWrites),
		zap.String("ws_first_frame", o.wsFirstFrame), zap.String("ws_last_frame", o.wsLastFrame),
		zap.Bool("ws_accepted", o.wsAcceptedFrame != ""), zap.String("ws_accepted_frame", o.wsAcceptedFrame),
		zap.String("ws_failure_stage", o.wsFailureStage),
		zap.Int("ws_close_code", o.wsCloseCode), zap.String("ws_client_disconnect", o.wsClientDisconnect),
		zap.Int64("first_output_ms", o.firstOutput.Milliseconds()), zap.String("outcome", outcome),
		zap.String("terminal", terminal), zap.Bool("partial_usage", err != nil && result.HasPartialCodexUsage()),
	}
	logger.FromContext(ctx).Info("openai.codex_oauth.forward", append(fields, o.wsError...)...)
}
