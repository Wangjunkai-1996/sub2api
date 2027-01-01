package service

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestResponsesAttemptProtocol(t *testing.T) {
	for _, passthrough := range []bool{false, true} {
		for _, tc := range []struct {
			name, kind, status string
			good               bool
		}{
			{"clean", "response.completed", "completed", true},
			{"limit", "response.incomplete", "incomplete", false},
			{"inconsistent", "response.completed", "failed", false},
			{"only_sentinel", "", "", false},
			{"delta", "response.output_text.delta", "", false},
		} {
			t.Run(tc.name, func(t *testing.T) {
				c, _ := gin.CreateTestContext(httptest.NewRecorder())
				c.Request = httptest.NewRequest("POST", "/v1/responses", nil)
				a, ctx, req := beginResponsesAttempt(c, c.Request.Context(), c.Request, true)
				require.Same(t, a, ResponsesAttemptFromContext(req.Context()))
				var results []bool
				a.Report = func(terminal string, readErr error) {
					require.NoError(t, readErr)
					ok, missing := terminal == "completed", terminal == "missing"
					results = append(results, ok)
					require.Equal(t, tc.kind == "" || tc.kind == "response.output_text.delta", missing)
				}
				body := "data: [DONE]\n\n"
				if tc.kind != "" {
					body = "data: {\"type\":\"response.output_text.delta\",\"delta\":\"answer\"}\n\ndata: {\"type\":\"" + tc.kind + "\",\"response\":{\"id\":\"resp_1\",\"status\":\"" + tc.status + "\",\"output\":[{\"type\":\"message\",\"role\":\"assistant\",\"content\":[{\"type\":\"output_text\",\"text\":\"answer\"}]}],\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n" + body
				}
				resp := &http.Response{StatusCode: 200, ProtoMajor: 2, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}

				svc := &OpenAIGatewayService{cfg: &config.Config{}}
				acc := &Account{ID: 1, Platform: PlatformOpenAI}
				var err error
				if passthrough {
					_, err = svc.handleStreamingResponsePassthrough(ctx, resp, c, acc, time.Now(), "model", "model")
				} else {
					_, err = svc.handleStreamingResponse(ctx, resp, c, acc, time.Now(), "model", "model")
				}
				if tc.good {
					require.NoError(t, err)
					require.Equal(t, "completed", a.terminal)
					require.Positive(t, c.Writer.Size())
				}
				a.finish(c, resp, false, false, nil)
				require.Equal(t, []bool{tc.good}, results)
			})
		}
	}
}

func TestResponsesAttemptIdentity(t *testing.T) {
	ctx := context.WithValue(t.Context(), ctxkey.ClientRequestID, "59b25d89-1701-4c47-8096-7c0a666b39a1")
	require.Equal(t, "68ac738ae990944509dacef455f480af", responsesLink(ctx))
	require.Equal(t, "unknown", responsesLink(context.WithValue(ctx, ctxkey.ClientRequestID, "client-supplied")))
}
