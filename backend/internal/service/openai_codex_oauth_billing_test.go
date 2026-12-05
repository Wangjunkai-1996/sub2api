package service

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/stretchr/testify/require"
)

func TestCodexOAuthRateLimitEventSample(t *testing.T) {
	observed := time.Unix(1790000000, 210).UTC()
	s := codexQuotaEventSnapshot([]byte(`{"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":0,"window_minutes":300,"resets_at":1790000012},"secondary":{"used_percent":17.5,"reset_after_seconds":60,"window_minutes":10080}}}`), observed)
	require.NotNil(t, s)
	require.Equal(t, observed.Format(time.RFC3339Nano), s.UpdatedAt)
	require.Equal(t, 0.0, *s.PrimaryUsedPercent)
	require.Equal(t, 12, *s.PrimaryResetAfterSeconds)
	require.Equal(t, 17.5, *s.SecondaryUsedPercent)
	require.Equal(t, 60, *s.SecondaryResetAfterSeconds)
	require.Nil(t, codexQuotaEventSnapshot([]byte(`{"type":"codex.rate_limits","limit_id":"other","rate_limits":{"primary":{"used_percent":1}}}`), observed))
	require.Nil(t, codexQuotaEventSnapshot([]byte(`{"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":"bad"}}}`), observed))
}

func TestCodexOAuthBillingUsesClientTransport(t *testing.T) {
	for _, test := range []struct {
		name      string
		wsClient  bool
		stream    bool
		transport OpenAIUpstreamTransport
		requestID string
	}{
		{"HTTP JSON over WS", false, false, OpenAIUpstreamTransportResponsesWebsocketV2, "client:ingress"},
		{"HTTP SSE over WS", false, true, OpenAIUpstreamTransportResponsesWebsocketV2, "client:ingress"},
		{"WS over HTTP", true, true, OpenAIUpstreamTransportHTTPSSE, "resp_a"},
	} {
		t.Run(test.name, func(t *testing.T) {
			logs := &openAIRecordUsageLogRepoStub{}
			bills := &openAIRecordUsageBillingRepoStub{result: &UsageBillingApplyResult{Applied: true}}
			svc := newOpenAIRecordUsageServiceWithBillingRepoForTest(logs, bills, &openAIRecordUsageUserRepoStub{}, &openAIRecordUsageSubRepoStub{}, nil)
			result := &OpenAIForwardResult{RequestID: "resp_a", Model: "gpt-5.1", Stream: test.stream, OpenAIWSMode: test.wsClient, ActualUpstreamTransport: test.transport, CodexOAuthTurn: true,
				Usage: OpenAIUsage{InputTokens: 17, OutputTokens: 4}, UpstreamHeaders: http.Header{"X-Request-Id": []string{"header_id"}},
				UpstreamTerminalEvent: "response.incomplete",
			}
			require.True(t, result.HasPartialCodexUsage())
			require.False(t, result.SucceededForScheduling())
			ctx := context.WithValue(context.Background(), ctxkey.ClientRequestID, "ingress")
			in := &OpenAIRecordUsageInput{Result: result, APIKey: &APIKey{ID: 1}, User: &User{ID: 2}, Account: &Account{ID: 3}}
			require.NoError(t, svc.RecordUsage(ctx, in))
			require.Equal(t, test.requestID, bills.lastCmd.RequestID)
			require.Equal(t, RequestTypeFromLegacy(test.stream, test.wsClient), logs.lastLog.EffectiveRequestType())
			if !test.wsClient {
				require.Nil(t, logs.lastLog.UpstreamRequestID)
			}
			calls := logs.calls
			result.CodexPrewarm = true
			require.False(t, result.HasPartialCodexUsage())
			require.NoError(t, svc.RecordUsage(ctx, in))
			require.Equal(t, calls, logs.calls)
		})
	}
}
