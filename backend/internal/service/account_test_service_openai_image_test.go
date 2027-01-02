package service

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestAccountTestService_OpenAIImageOAuthHandlesOutputItemDoneFallback(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/1/test", nil)

	upstream := &httpUpstreamRecorder{
		resp: &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				"Content-Type": []string{"text/event-stream"},
			},
			Body: io.NopCloser(strings.NewReader(
				"data: {\"type\":\"response.output_item.done\",\"item\":{\"id\":\"ig_123\",\"type\":\"image_generation_call\",\"result\":\"aGVsbG8=\",\"revised_prompt\":\"draw a cat\",\"output_format\":\"png\"}}\n\n" +
					"data: {\"type\":\"response.completed\",\"response\":{\"created_at\":1710000006,\"tool_usage\":{\"image_gen\":{\"images\":1}},\"output\":[]}}\n\n" +
					"data: [DONE]\n\n",
			)),
		},
	}
	svc := &AccountTestService{httpUpstream: upstream}
	account := &Account{
		ID:       53,
		Name:     "openai-oauth",
		Platform: PlatformOpenAI,
		Type:     AccountTypeOAuth,
		Credentials: map[string]any{
			"access_token": "token-123",
		},
	}

	err := svc.testOpenAIImageOAuth(c, context.Background(), account, "gpt-image-1", "draw a cat")
	require.NoError(t, err)
	require.NotNil(t, upstream.lastReq)
	require.Equal(t, HTTPUpstreamProfileOpenAI, HTTPUpstreamProfileFromContext(upstream.lastReq.Context()))
	require.Contains(t, rec.Body.String(), "Calling Codex /responses image tool")
	require.Contains(t, rec.Body.String(), "data:image/png;base64,aGVsbG8=")
	require.Contains(t, rec.Body.String(), "\"success\":true")
}

func TestAccountTestService_OpenAIImageAPIKeyUsesConfiguredV1BaseURL(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/1/test", nil)

	upstream := &httpUpstreamRecorder{
		resp: &http.Response{
			StatusCode: http.StatusOK,
			Header: http.Header{
				"Content-Type": []string{"application/json"},
			},
			Body: io.NopCloser(strings.NewReader(`{"data":[{"b64_json":"aGVsbG8=","revised_prompt":"draw a cat"}]}`)),
		},
	}
	svc := &AccountTestService{
		httpUpstream: upstream,
		cfg:          &config.Config{},
	}
	account := &Account{
		ID:       54,
		Name:     "openai-apikey",
		Platform: PlatformOpenAI,
		Type:     AccountTypeAPIKey,
		Credentials: map[string]any{
			"api_key":  "test-api-key",
			"base_url": "https://image-upstream.example/v1",
		},
	}

	err := svc.testOpenAIImageAPIKey(c, context.Background(), account, "gpt-image-2", "draw a cat")
	require.NoError(t, err)
	require.NotNil(t, upstream.lastReq)
	require.Equal(t, HTTPUpstreamProfileOpenAI, HTTPUpstreamProfileFromContext(upstream.lastReq.Context()))
	require.Equal(t, "https://image-upstream.example/v1/images/generations", upstream.lastReq.URL.String())
	require.Equal(t, "Bearer test-api-key", upstream.lastReq.Header.Get("Authorization"))
	require.Contains(t, rec.Body.String(), "data:image/png;base64,aGVsbG8=")
	require.Contains(t, rec.Body.String(), "\"success\":true")
}

func TestAccountTestService_OpenAIImageAPIKeyOmitsUnsupportedResponseFormat(t *testing.T) {
	gin.SetMode(gin.TestMode)

	for _, model := range []string{
		"gpt-image-1",
		"gpt-image-1-mini",
		"gpt-image-1.5",
		"gpt-image-2",
		"gpt-image-2-2026-04-21",
		"gpt-image-2.5-flare",
	} {
		t.Run(model, func(t *testing.T) {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/1/test", nil)

			upstream := &httpUpstreamRecorder{
				resp: &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"data":[{"b64_json":"aGVsbG8="}]}`)),
				},
			}
			svc := &AccountTestService{httpUpstream: upstream, cfg: &config.Config{}}
			account := &Account{
				ID: 54, Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
				Credentials: map[string]any{"api_key": "test-api-key"},
			}

			err := svc.testOpenAIAccountConnection(c, account, model, "draw a cat", AccountTestModeDefault)

			require.NoError(t, err)
			require.NotNil(t, upstream.lastReq)
			require.Equal(t, "https://api.openai.com/v1/images/generations", upstream.lastReq.URL.String())
			var payload map[string]any
			require.NoError(t, json.Unmarshal(upstream.lastBody, &payload))
			require.Equal(t, model, payload["model"])
			require.Equal(t, "draw a cat", payload["prompt"])
			require.Equal(t, float64(1), payload["n"])
			// GPT Image models always return base64 images and reject this legacy parameter.
			require.NotContains(t, payload, "response_format")
			require.Contains(t, rec.Body.String(), "data:image/png;base64,aGVsbG8=")
			require.Contains(t, rec.Body.String(), `"success":true`)
		})
	}
}

func TestAccountTestService_OpenAIImagePassthroughIgnoresStaleMappingTarget(t *testing.T) {
	gin.SetMode(gin.TestMode)

	for _, tc := range []struct {
		name  string
		extra map[string]any
	}{
		{
			name:  "unfiltered passthrough",
			extra: map[string]any{"openai_passthrough": true},
		},
		{
			name:  "filtered passthrough allowlist",
			extra: map[string]any{"openai_passthrough": true, "openai_passthrough_model_filter": true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/1/test", nil)

			upstream := &httpUpstreamRecorder{
				resp: &http.Response{
					StatusCode: http.StatusOK,
					Header:     http.Header{"Content-Type": []string{"application/json"}},
					Body:       io.NopCloser(strings.NewReader(`{"data":[{"b64_json":"aGVsbG8="}]}`)),
				},
			}
			svc := &AccountTestService{httpUpstream: upstream, cfg: &config.Config{}}
			account := &Account{
				ID:       55,
				Platform: PlatformOpenAI,
				Type:     AccountTypeAPIKey,
				Credentials: map[string]any{
					"api_key":  "test-api-key",
					"base_url": "https://image-upstream.example/v1",
					"model_mapping": map[string]any{
						"gpt-image-2.6-sunburst": "stale-non-image-target",
					},
				},
				Extra: tc.extra,
			}

			err := svc.testOpenAIAccountConnection(c, account, "gpt-image-2.6-sunburst", "draw a cat", AccountTestModeDefault)
			require.NoError(t, err)
			require.NotNil(t, upstream.lastReq)
			require.Equal(t, "https://image-upstream.example/v1/images/generations", upstream.lastReq.URL.String())

			var payload map[string]any
			require.NoError(t, json.Unmarshal(upstream.lastBody, &payload))
			require.Equal(t, "gpt-image-2.6-sunburst", payload["model"])
			require.Contains(t, rec.Body.String(), `"success":true`)
		})
	}
}

func TestAccountTestService_OpenAIImageNonPassthroughResolvesTrimmedAliasTarget(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/1/test", nil)

	upstream := &httpUpstreamRecorder{
		resp: &http.Response{
			StatusCode: http.StatusOK,
			Header:     http.Header{"Content-Type": []string{"application/json"}},
			Body:       io.NopCloser(strings.NewReader(`{"data":[{"b64_json":"aGVsbG8="}]}`)),
		},
	}
	svc := &AccountTestService{httpUpstream: upstream, cfg: &config.Config{}}
	account := &Account{
		ID:       56,
		Platform: PlatformOpenAI,
		Type:     AccountTypeAPIKey,
		Credentials: map[string]any{
			"api_key":  "test-api-key",
			"base_url": "https://image-upstream.example/v1",
			"model_mapping": map[string]any{
				"paint": "  gpt-image-2.5-flare  ",
			},
		},
	}

	err := svc.testOpenAIAccountConnection(c, account, "paint", "draw a cat", AccountTestModeDefault)
	require.NoError(t, err)
	require.NotNil(t, upstream.lastReq)
	require.Equal(t, "https://image-upstream.example/v1/images/generations", upstream.lastReq.URL.String())

	var payload map[string]any
	require.NoError(t, json.Unmarshal(upstream.lastBody, &payload))
	require.Equal(t, "gpt-image-2.5-flare", payload["model"])
	require.Contains(t, rec.Body.String(), `"success":true`)
}

func TestPrivateImageProtocolAdminAccountTest(t *testing.T) {
	gin.SetMode(gin.TestMode)
	const baseURL = "http://kkai-chatgpt-web-image:8080"
	const validFailure = `{"error":{"code":"server_busy","message":"Please retry later.","param":null,"type":"server_error"},"summary":{"outcome":"failed","requested_images":1,"response_images":0,"reason":"server_busy"}}`
	for _, tc := range []struct {
		name       string
		version    string
		status     int
		body       string
		wantImage  bool
		wantErr    string
		wantHidden string
	}{
		{
			name: "complete", version: "v2", status: http.StatusOK, wantImage: true,
			body: `{"created":1710000000,"data":[{"b64_json":"aGVsbG8="}],"summary":{"outcome":"complete","requested_images":1,"response_images":1,"reason":null}}`,
		},
		{
			name: "controlled failure", version: "v2", status: http.StatusTooManyRequests,
			body: validFailure, wantErr: "API returned 429: Please retry later.",
		},
		{
			name: "contradictory error", version: "v2", status: http.StatusTooManyRequests,
			body:       strings.Replace(validFailure, `"response_images":0`, `"response_images":1`, 1),
			wantErr:    errPrivateImageV2Protocol.Error(),
			wantHidden: "Please retry later.",
		},
		{
			name: "contradictory success", version: "v2", status: http.StatusOK, wantImage: true,
			body:    `{"created":1710000000,"data":[{"b64_json":"aGVsbG8="}],"summary":{"outcome":"complete","requested_images":1,"response_images":0,"reason":null}}`,
			wantErr: errPrivateImageV2Protocol.Error(),
		},
		{
			name: "unsupported image data", version: "v2", status: http.StatusOK,
			body:    `{"created":1710000000,"data":[{"b64_json":"not valid base64"}],"summary":{"outcome":"complete","requested_images":1,"response_images":1,"reason":null}}`,
			wantErr: errPrivateImageV2Protocol.Error(),
		},
		{
			name: "retired private URL", version: "v1",
			wantErr: errPrivateImageBaseURL.Error(),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/api/v1/admin/accounts/1/test", nil)
			upstream := &httpUpstreamRecorder{resp: &http.Response{
				StatusCode: tc.status,
				Header:     http.Header{"Content-Type": {"application/json"}},
				Body:       io.NopCloser(strings.NewReader(tc.body)),
			}}
			cfg := &config.Config{}
			cfg.Security.URLAllowlist.AllowInsecureHTTP = true
			svc := &AccountTestService{httpUpstream: upstream, cfg: cfg}
			account := newCodexModelsAPIKeyTestAccount(baseURL + "/" + tc.version + "/")

			err := svc.testOpenAIAccountConnection(c, account, "gpt-image-2", "draw a cat", AccountTestModeDefault)
			if tc.version == "v1" {
				require.Empty(t, upstream.requests)
			} else {
				require.Len(t, upstream.requests, 1)
				req := upstream.requests[0]
				require.Equal(t, baseURL+"/v2/images/generations", req.URL.String())
				require.True(t, HTTPUpstreamRedirectsDisabled(req.Context()))
			}
			result := rec.Body.String()
			require.NotContains(t, result, "summary")
			require.NotContains(t, result, "requested_images")
			require.NotContains(t, result, "response_images")
			if tc.wantErr == "" {
				require.NoError(t, err)
				require.Contains(t, result, `"success":true`)
			} else {
				require.EqualError(t, err, tc.wantErr)
				require.Contains(t, result, `"type":"error"`)
				require.NotContains(t, result, `"test_complete"`)
			}
			if tc.wantImage {
				require.Contains(t, result, "data:image/png;base64,aGVsbG8=")
			} else {
				require.NotContains(t, result, "data:image/")
			}
			if tc.wantHidden != "" {
				require.NotContains(t, result, tc.wantHidden)
			}
		})
	}
}

func TestTextProbeFollowsEffectiveAccountTestModel(t *testing.T) {
	for _, passthrough := range []bool{true, false} {
		a := &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Extra: map[string]any{"openai_passthrough": passthrough},
			Credentials: map[string]any{"model_mapping": map[string]any{"gpt-image-2": "gpt-5.4", "gpt-5.4": " gpt-image-2 "}}}
		require.Equal(t, !passthrough, supportsOpenAITextProbe(a, "gpt-image-2"))
		require.Equal(t, passthrough, supportsOpenAITextProbe(a, "gpt-5.4"))
	}
}
