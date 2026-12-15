package service

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPrivateImageProtocolJSONCompatibility(t *testing.T) {
	const publicResult = `{"created":1797120000,"data":[{"b64_json":"AA=="},{"b64_json":"AQ=="}]}`
	const capacity = `{"outcome":"partial","requested_images":4,"response_images":2,"reason":"capacity"}`
	const timedOut = `{"outcome":"partial","requested_images":4,"response_images":2,"reason":"result_timeout"}`
	withSummary := func(body, summary string) string {
		return strings.TrimSuffix(body, "}") + `,"summary":` + summary + "}"
	}

	cases := []struct {
		name, basePath, payload, wantPath string
		stream, rejectedSummary           bool
		count                             int
	}{
		{"capacity_v2", "/v2", withSummary(publicResult, capacity), "/v2", false, false, 2},
		{"timeout_v2_batch_stream", "/v2/", withSummary(publicResult, timedOut), "/v2", true, false, 2},
		{"count_mismatch_preserves_images", "/v2", withSummary(publicResult, strings.Replace(capacity, `"response_images":2`, `"response_images":1`, 1)), "/v2", false, true, 2},
		{"missing_summary_preserves_images", "/v2", publicResult, "/v2", false, true, 2},
		{"unknown_summary_reason", "/v2", withSummary(publicResult, strings.Replace(capacity, "capacity", "sensitive-internal-diagnostic", 1)), "/v2", false, true, 2},
		{"invalid_base64_filters_image", "/v2", withSummary(strings.Replace(publicResult, "AQ==", "!!!!", 1), capacity), "/v2", false, true, 1},
		{"duplicate_data_cannot_count", "/v2", withSummary(strings.Replace(publicResult, `,"data"`, `,"data":[],"data"`, 1), capacity), "/v2", false, true, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			request := []byte(fmt.Sprintf(`{"model":"gpt-image-2.6-sunburst","prompt":"synthetic","n":4,"stream":%t}`, tc.stream))
			c, rec := newOpenAIImagesTestContext(t, request)
			response := openAIImagesJSONResponse()
			response.Body = io.NopCloser(strings.NewReader(tc.payload))
			upstream := &httpUpstreamRecorder{resp: response}
			svc := newOpenAIImagesTestService(upstream)
			svc.cfg.Security.URLAllowlist.AllowInsecureHTTP = true
			account := newOpenAIImagesAPIKeyAccount()
			account.Credentials["base_url"] = "http://kkai-chatgpt-web-image:8080" + tc.basePath

			parsed, err := svc.ParseOpenAIImagesRequest(c, request)
			require.NoError(t, err)
			result, err := svc.ForwardImages(context.Background(), c, account, request, parsed, "")
			require.Len(t, upstream.requests, 1)
			require.Equal(t, tc.wantPath+"/images/generations", upstream.requests[0].URL.Path)
			if tc.stream {
				require.Equal(t, "application/json", upstream.requests[0].Header.Get("Accept"))
			}
			if tc.count == 0 {
				var failure *UpstreamFailoverError
				require.ErrorAs(t, err, &failure)
				require.Equal(t, ChatGPTWebImageUncertainOutcome, failure.Reason)
				require.False(t, failure.ShouldRetryNextAccount())
				require.Nil(t, result)
				return
			}
			if tc.rejectedSummary {
				require.ErrorIs(t, err, errPrivateImageV2Protocol)
				require.True(t, parsed.hasUnprovenOutcome)
			} else {
				require.NoError(t, err)
			}
			require.NotNil(t, result)
			require.False(t, result.Stream)
			require.Equal(t, tc.count, result.ImageCount)
			require.Equal(t, http.StatusOK, rec.Code)
			want := publicResult
			if tc.count == 1 {
				want = `{"created":1797120000,"data":[{"b64_json":"AA=="}]}`
			}
			require.JSONEq(t, want, rec.Body.String())
		})
	}
}

func TestPrivateImageProtocolRejectsAmbiguousV2Failures(t *testing.T) {
	const errorBody = `{"error":{"type":"server_error","code":"image_request_timeout","message":"test","param":null}}`
	const valid = `,"summary":{"outcome":"failed","requested_images":1,"response_images":0,"reason":"image_request_timeout"}}`
	for _, tc := range []struct {
		name, payload string
		status        int
		mapped        bool
	}{
		{"recognized_502", strings.TrimSuffix(errorBody, "}") + valid, http.StatusBadGateway, true},
		{"missing_summary_429", `{"error":{"type":"invalid_request_error","code":"server_busy","message":"test","param":null}}`, http.StatusTooManyRequests, false},
		{"inconsistent_error_code", strings.TrimSuffix(errorBody, "}") + strings.Replace(valid, "image_request_timeout", "server_busy", 1), http.StatusBadGateway, false},
		{"unknown_route", `{"detail":"Not Found"}`, http.StatusNotFound, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			request := []byte(`{"model":"gpt-image-2.6-sunburst","prompt":"synthetic"}`)
			c, rec := newOpenAIImagesTestContext(t, request)
			response := openAIImagesJSONResponse()
			response.StatusCode = tc.status
			response.Body = io.NopCloser(strings.NewReader(tc.payload))
			upstream := &httpUpstreamRecorder{resp: response}
			svc := newOpenAIImagesTestService(upstream)
			svc.cfg.Security.URLAllowlist.AllowInsecureHTTP = true
			account := newOpenAIImagesAPIKeyAccount()
			account.Credentials["base_url"] = "http://kkai-chatgpt-web-image:8080/v2"
			parsed, err := svc.ParseOpenAIImagesRequest(c, request)
			require.NoError(t, err)
			result, err := svc.ForwardImages(context.Background(), c, account, request, parsed, "")
			require.Nil(t, result)
			require.Len(t, upstream.requests, 1)
			if tc.mapped {
				var mapped *OpenAIImagesUpstreamError
				require.ErrorAs(t, err, &mapped)
				require.Equal(t, "image_request_timeout", mapped.Code)
				require.Equal(t, tc.status, rec.Code)
				require.NotContains(t, rec.Body.String(), "summary")
			} else {
				var failure *UpstreamFailoverError
				require.ErrorAs(t, err, &failure)
				require.Equal(t, ChatGPTWebImageUncertainOutcome, failure.Reason)
				require.False(t, failure.ShouldRetryNextAccount())
			}
		})
	}
}

func TestPrivateImageProtocolMatchesOnlyConfiguredPrivateRoutes(t *testing.T) {
	for baseURL, want := range map[string]struct{ private, supported bool }{
		"http://kkai-chatgpt-web-image:8080/v1":     {true, false},
		"http://kkai-chatgpt-web-image:8080/v2/":    {true, true},
		"http://kkai-chatgpt-web-image:8080/v2?x=1": {true, false},
		"https://other.example/v1":                  {false, false},
		"https://other.example/v2":                  {false, false},
		"http://kkai-chatgpt-web-image:8080/v3":     {true, false},
	} {
		private, supported := privateImageBaseURL(baseURL)
		require.Equal(t, want.private, private, baseURL)
		require.Equal(t, want.supported, supported, baseURL)
	}
}
