package service

import (
	"context"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
)

const codexOAuthIngressReaderKey = "openai.codex_oauth_ingress_reader"

// A hijacked HTTP connection has no reliable request-context notification when
// its peer goes away. Keep one reader per authenticated downstream socket, also
// across a safe change of upstream account, so queued requests are never stolen.
type codexOAuthIngressReader struct {
	lifetime context.Context
	messages chan openAIWSClientReadResult
}

func codexOAuthReaderFrom(c *gin.Context) *codexOAuthIngressReader {
	if c == nil {
		return nil
	}
	v, _ := c.Get(codexOAuthIngressReaderKey)
	reader, _ := v.(*codexOAuthIngressReader)
	return reader
}
func startCodexOAuthIngressReader(c *gin.Context, socket *coderws.Conn, hooks *OpenAIWSIngressHooks) *codexOAuthIngressReader {
	if existing := codexOAuthReaderFrom(c); existing != nil {
		return existing
	}
	ctx := c.Request.Context()
	if hooks != nil && hooks.ClientLifecycleContext != nil {
		ctx = hooks.ClientLifecycleContext
	}
	ctx, stop := context.WithCancelCause(ctx)
	r := &codexOAuthIngressReader{lifetime: ctx, messages: make(chan openAIWSClientReadResult, 1)}
	c.Set(codexOAuthIngressReaderKey, r)
	go func() {
		for {
			kind, data, err := socket.Read(ctx)
			if err != nil {
				stop(err)
				return
			}
			select {
			case r.messages <- openAIWSClientReadResult{messageType: kind, payload: data}:
			default:
				stop(NewOpenAIWSClientCloseError(coderws.StatusTryAgainLater, "websocket request queue is full", nil))
				return
			}
		}
	}()
	return r
}

func (r *codexOAuthIngressReader) read(ctx context.Context, idle time.Duration, start <-chan struct{}, active func() bool) (coderws.MessageType, []byte, error) {
	var timer *time.Timer
	var timeout <-chan time.Time
	arm := func() {
		if idle <= 0 || active != nil && !active() {
			return
		}
		if timer == nil {
			timer = time.NewTimer(idle)
		} else {
			timer.Reset(idle)
		}
		timeout = timer.C
	}
	arm()
	defer func() {
		if timer != nil {
			timer.Stop()
		}
	}()
	for {
		select {
		case <-r.lifetime.Done():
			return 0, nil, context.Cause(r.lifetime)
		case <-ctx.Done():
			return 0, nil, ctx.Err()
		case msg := <-r.messages:
			return msg.messageType, msg.payload, nil
		case <-start:
			arm()
		case <-timeout:
			if active == nil || active() {
				return 0, nil, NewOpenAIWSClientCloseError(coderws.StatusNormalClosure, "websocket idle timeout", nil)
			}
			timeout = nil
		}
	}
}
