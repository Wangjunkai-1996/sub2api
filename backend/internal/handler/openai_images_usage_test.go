//go:build unit

package handler

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	middleware2 "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type imageUsageProbe struct {
	service.UsageBillingBatchRepository
	t        *testing.T
	rec      *httptest.ResponseRecorder
	writes   [][]byte
	failures int
	conflict bool
	settled  int
}

func (p *imageUsageProbe) CheckImageUsageReady(context.Context) error {
	if p.failures < 0 {
		return errors.New("missing migration")
	}
	return nil
}

func (p *imageUsageProbe) EnqueueImageUsage(ctx context.Context, intent *service.ImageUsageIntent) (int64, error) {
	require.NoError(p.t, ctx.Err())
	require.Empty(p.t, strings.TrimSpace(p.rec.Body.String()))
	require.NoError(p.t, intent.Validate())
	payload, err := json.Marshal(intent)
	require.NoError(p.t, err)
	for _, secret := range []string{"AA==", "fixture", "private-key", "secret-token"} {
		require.NotContains(p.t, string(payload), secret)
	}
	p.writes = append(p.writes, payload)
	require.Equal(p.t, p.writes[0], payload)
	if p.conflict {
		return 0, service.ErrUsageBillingRequestConflict
	}
	if len(p.writes) <= p.failures {
		return 0, errors.New("commit acknowledgement lost")
	}
	return 42, nil
}

func (p *imageUsageProbe) SettleImageUsage(_ context.Context, id int64) (*service.ImageUsageIntent, *service.UsageBillingApplyResult, error) {
	require.EqualValues(p.t, 42, id)
	require.Contains(p.t, p.rec.Body.String(), "AA==")
	p.settled++
	return nil, nil, nil
}

func TestPrivateImageUsageResponseFence(t *testing.T) {
	for _, tc := range []struct {
		name                    string
		failures                int
		conflict, edit, partial bool
		wantStatus              int
	}{
		{name: "store not ready", failures: -1, wantStatus: 503},
		{name: "partial", partial: true, wantStatus: 200},
		{name: "edit lost acknowledgement", edit: true, failures: 1, wantStatus: 200},
		{name: "insert unavailable", failures: 100, wantStatus: 502},
		{name: "conflict", conflict: true, wantStatus: 502},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c, rec := newOpenAIResponsesFailoverTestContext(t, t.Context())
			path := "/v1/images/generations"
			if tc.edit {
				path = "/v1/images/edits"
			}
			ctx := context.WithValue(t.Context(), ctxkey.ClientRequestID, strings.Repeat("a", 64))
			c.Request = nativeImageRequest(t, path, false).WithContext(ctx)
			c.Request.Header.Set("User-Agent", strings.Repeat("A", 600))
			key, ok := middleware2.GetAPIKeyFromContext(c)
			require.True(t, ok)
			key.Key = "secret-token"
			key.Group.AllowImageGeneration = true
			key.Group.RateMultiplier = 1
			price := 1.5
			key.Group.ImagePrice1K = &price
			key.Group.ImagePrice2K = &price
			response := privateImageSuccessFixture
			if tc.partial {
				c.Request.Body = io.NopCloser(strings.NewReader(`{"model":"gpt-image-1","prompt":"fixture","n":2}`))
				c.Request.ContentLength = -1
				response = `{"created":0,"data":[{"b64_json":"AA=="}],"summary":{"outcome":"partial","requested_images":2,"response_images":1,"reason":"capacity"}}`
			}
			upstream := &imageFailureSequenceUpstream{replies: []imageFailureHTTPReply{{200, response, nil}}}
			accounts := []service.Account{{
				ID: 1, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
				Status: service.StatusActive, Schedulable: true,
				Credentials: map[string]any{"api_key": "private-key", "base_url": "http://kkai-chatgpt-web-image:8080/v2"},
			}}
			h := newOpenAIImagesFailureHandler(t, accounts, upstream)
			probe := &imageUsageProbe{t: t, rec: rec, failures: tc.failures, conflict: tc.conflict}
			lanes := service.NewUsageBillingLaneCombiner(probe)
			t.Cleanup(lanes.Stop)
			cfg := &config.Config{Security: config.SecurityConfig{URLAllowlist: config.URLAllowlistConfig{AllowInsecureHTTP: true}}}
			cfg.Default.RateMultiplier = 1
			h.gatewayService = service.NewOpenAIGatewayService(
				openAIImagesFailoverAccountRepo{accounts: accounts}, nil, service.ProvideUsageBillingRepository(lanes), nil, nil, nil, nil,
				cfg, nil, nil, service.NewBillingService(cfg, nil), nil, nil, upstream,
				nil, nil, nil, nil, nil, nil, nil, nil,
			)
			h.Images(c)
			require.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())
			if tc.failures < 0 {
				require.Empty(t, upstream.accountIDs)
				require.Empty(t, probe.writes)
				return
			}
			require.Equal(t, []int64{1}, upstream.accountIDs)
			require.NotEmpty(t, probe.writes)
			if tc.wantStatus == 200 {
				require.Len(t, probe.writes, tc.failures+1)
				require.Equal(t, 1, probe.settled)
				require.Equal(t, "AA==", gjson.GetBytes(rec.Body.Bytes(), "data.0.b64_json").String())
				var item service.ImageUsageIntent
				require.NoError(t, json.Unmarshal(probe.writes[0], &item))
				require.Equal(t, 1, item.Command.ImageCount)
				require.Len(t, item.Log.RequestID, 64)
				require.Len(t, *item.Log.UserAgent, 512)
				require.Equal(t, price, item.Command.BalanceCost)
				require.Equal(t, price, item.Log.ActualCost)
			} else {
				require.Zero(t, probe.settled)
				require.NotContains(t, rec.Body.String(), "AA==")
				require.Equal(t, "upstream_outcome_unknown", gjson.GetBytes(rec.Body.Bytes(), "error.code").String())
				require.Equal(t, "exhausted", rec.Header().Get("X-Sub2-Retry-Status"))
				if tc.conflict {
					require.Len(t, probe.writes, 1)
				}
			}
		})
	}
}
