package service

import (
	"cmp"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"net/http"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

type responsesAttemptKey struct{}

// One dispatch. The stream parser, not the reader goroutine, owns its outcome.
type ResponsesAttempt struct {
	Mode     string
	RouteID  int64
	Report   func(terminal string, readErr error)
	number   int
	start    time.Time
	terminal string
	readErr  error
	finished bool

	egress          *responsesRoute
	streamTruncated bool
}

func ResponsesAttemptFromContext(ctx context.Context) *ResponsesAttempt {
	a, _ := ctx.Value(responsesAttemptKey{}).(*ResponsesAttempt)
	return a
}

func beginResponsesAttempt(c *gin.Context, ctx context.Context, req *http.Request, text bool) (*ResponsesAttempt, context.Context, *http.Request) {
	if !text || c == nil || c.Request == nil || isOpenAIResponsesCompactPath(c) {
		return nil, ctx, req
	}
	const key = "responses_upstream_attempt"
	a := &ResponsesAttempt{number: c.GetInt(key) + 1, start: time.Now(), terminal: "missing"}
	c.Set(key, a.number)
	return a, context.WithValue(ctx, responsesAttemptKey{}, a), req.WithContext(context.WithValue(req.Context(), responsesAttemptKey{}, a))
}

func responsesLink(ctx context.Context) string {
	raw, _ := ctx.Value(ctxkey.ClientRequestID).(string)
	if len(raw) != 36 || uuid.Validate(raw) != nil {
		return "unknown"
	}
	v := sha256.Sum256([]byte("responses-link-v1:" + raw))
	return hex.EncodeToString(v[:16])
}

// Framing sentinels carry no completion evidence. Share the protocol
// status rules with native WS, including contradictory nested statuses.
func (a *ResponsesAttempt) observe(kind string, data []byte) {
	if a == nil || kind == "" || kind == "[DONE]" {
		return
	}
	switch kind {
	case "error", "response.error":
		a.terminal = "failed"
	default:
		terminal := normalizeOpenAIWSTerminalEvent(openAIWSTerminalTypeWithStatus(data, kind))
		a.terminal = cmp.Or(strings.TrimPrefix(terminal, "response."), "unknown")
		if a.terminal == "done" {
			a.terminal = "completed"
		}
	}
}

func (a *ResponsesAttempt) finish(c *gin.Context, resp *http.Response, output, disconnected bool, err error) {
	if a == nil || a.finished {
		return
	}
	a.finished = true
	ctx := c.Request.Context()
	cancelled := ctx.Err() != nil || errors.Is(err, context.Canceled)
	var status, protocol int
	if resp != nil {
		status, protocol = resp.StatusCode, resp.ProtoMajor
	}
	phase := "none"
	switch {
	case resp == nil && err != nil && !IsOpenAIModelDispatchStop(err) && !errors.Is(err, ErrOpenAIWSReconnectRejected):
		phase, a.readErr = "headers", err
	case a.readErr != nil && output:
		phase = "after_output"
	case a.readErr != nil:
		phase = "before_output"
	}
	if a.egress != nil {
		a.egress.active.Add(-1)
		if !cancelled && !disconnected && a.terminal == "missing" && (a.streamTruncated || isOpenAIUpstreamConnectionResetError(a.readErr)) {
			if plan, _ := ctx.Value(responsesEgressKey{}).(*responsesPlan); plan != nil {
				plan.failed.Store(a.egress)
			}
		}
	}
	if a.Report != nil {
		terminal := a.terminal
		if status != 200 || protocol != 2 || a.readErr != nil || (terminal == "completed" && (!output || err != nil)) {
			terminal = ""
		}
		if cancelled || disconnected {
			terminal, a.readErr = "", nil
		}
		a.Report(terminal, a.readErr)
	}
	logger.FromContext(ctx).Info("responses_upstream_attempt",
		zap.String("link", responsesLink(ctx)), zap.Int("attempt", a.number), zap.Int64("route_id", a.RouteID),
		zap.String("mode", a.Mode), zap.Int("http_major", protocol), zap.Int("status", status),
		zap.String("terminal", a.terminal), zap.String("read_error", phase), zap.Bool("output", output), zap.Bool("downstream_closed", disconnected),
		zap.Bool("cancelled", cancelled), zap.Bool("handler_error", err != nil), zap.Int64("elapsed_ms", time.Since(a.start).Milliseconds()))
}
