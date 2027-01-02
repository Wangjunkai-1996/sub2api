package service

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func directImagesTestAccount() *Account {
	return &Account{ID: 35, Platform: PlatformOpenAI, Type: AccountTypeOAuth,
		Status:      StatusActive,
		Credentials: map[string]any{"access_token": "test-token", "chatgpt_account_id": "test-account"}}
}

func TestCodexDirectImagesRouting(t *testing.T) {
	for _, model := range []string{"gpt-image-1.5", "gpt-image-2", "gpt-image-2.5-flare", "gpt-image-2.5-sunburst", "gpt-image-2.5-flare-2026-09-08", "gpt-image-2.5-sunburst-2026-09-08", "gpt-image-2.6-flare", "gpt-image-2.6-sunburst"} {
		t.Run(model, func(t *testing.T) {
			body := []byte(fmt.Sprintf(`{"model":%q,"prompt":"  原样保留 prompt  ","quality":"max","size":"auto","response_format":"url","extra":{"preserve":true}}`, model))
			c, rec := newOpenAIImagesTestContext(t, body)
			upstream := &httpUpstreamRecorder{resp: openAIImagesJSONResponse()}
			svc := newOpenAIImagesTestService(upstream)
			parsed, err := svc.ParseOpenAIImagesRequest(c, body)
			require.NoError(t, err)
			ctx, cancel := context.WithCancel(context.Background())
			cancel()
			result, err := svc.ForwardImages(ctx, c, directImagesTestAccount(), body, parsed, "")
			require.NoError(t, err)
			require.Equal(t, 1, result.ImageCount)
			require.Equal(t, 20, result.Usage.ImageOutputTokens)
			require.Equal(t, model, result.UpstreamModel)
			require.Equal(t, "/backend-api/codex/images/generations", result.UpstreamEndpoint)
			require.Equal(t, "https://chatgpt.com/backend-api/codex/images/generations", upstream.lastReq.URL.String())
			require.NoError(t, upstream.lastReq.Context().Err())
			require.Equal(t, "Bearer test-token", upstream.lastReq.Header.Get("Authorization"))
			require.Equal(t, "application/json", upstream.lastReq.Header.Get("Accept"))
			require.Empty(t, upstream.lastReq.Header.Get("OpenAI-Beta"))
			require.NotEmpty(t, upstream.lastReq.Header.Get("Originator"))
			require.NotEmpty(t, upstream.lastReq.Header.Get("User-Agent"))
			require.Equal(t, model, gjson.GetBytes(upstream.lastBody, "model").String())
			require.Equal(t, "  原样保留 prompt  ", gjson.GetBytes(upstream.lastBody, "prompt").String())
			require.False(t, gjson.GetBytes(upstream.lastBody, "extra").Exists())
			for _, key := range []string{"tools", "reasoning", "instructions", "response_format", "stream"} {
				require.False(t, gjson.GetBytes(upstream.lastBody, key).Exists(), key)
			}
			require.Equal(t, "data:image/png;base64,aGVsbG8=", gjson.GetBytes(rec.Body.Bytes(), "data.0.url").String())
		})
	}
}

func TestCodexDirectImagesMappingBeforeRouting(t *testing.T) {
	for _, accountType := range []string{AccountTypeOAuth, AccountTypeSetupToken} {
		t.Run(accountType, func(t *testing.T) {
			body := []byte(`{"model":"gpt-image-1","prompt":"draw"}`)
			c, _ := newOpenAIImagesTestContext(t, body)
			upstream := &httpUpstreamRecorder{resp: openAIImagesJSONResponse()}
			svc := newOpenAIImagesTestService(upstream)
			parsed, err := svc.ParseOpenAIImagesRequest(c, body)
			require.NoError(t, err)
			account := directImagesTestAccount()
			account.Type = accountType
			account.Credentials["model_mapping"] = map[string]any{"gpt-image-2": "gpt-image-2.5-flare"}
			result, err := svc.ForwardImages(context.Background(), c, account, body, parsed, "gpt-image-2")
			require.NoError(t, err)
			require.Equal(t, "gpt-image-2.5-flare", result.UpstreamModel)
			require.Equal(t, "gpt-image-2", result.Model)
			require.Equal(t, "gpt-image-2.5-flare", gjson.GetBytes(upstream.lastBody, "model").String())
		})
	}
	for _, model := range []string{"gpt-image-1", "gpt-image-future"} {
		body, target, err := buildOpenAIImagesOAuthPayload(&OpenAIImagesRequest{Prompt: "draw"}, model)
		require.NoError(t, err)
		require.Equal(t, chatgptCodexURL, target)
		require.Equal(t, "gpt-5.6-luna", gjson.GetBytes(body, "model").String())
		require.Equal(t, model, gjson.GetBytes(body, "tools.0.model").String())
	}
}

func TestCodexDirectImagesHTTPErrorFallbacksOnlyWhenEndpointUnavailable(t *testing.T) {
	for _, tc := range []struct {
		status int
		code   string
	}{
		{400, ""}, {401, ""}, {403, ""}, {429, ""}, {500, ""}, {502, ""}, {503, ""}, {404, ""}, {405, ""},
		{404, "endpoint_not_found"}, {405, "method_not_allowed"},
	} {
		status := tc.status
		t.Run(fmt.Sprint(status, tc.code), func(t *testing.T) {
			calls := 0
			upstream := &codexModelsHTTPUpstreamStub{do: func(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
				calls++
				if calls == 1 {
					require.Equal(t, "/backend-api/codex/images/generations", req.URL.Path)
					return &http.Response{StatusCode: status, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(fmt.Sprintf(`{"error":{"type":"server_error","code":%q,"message":"image request rejected"}}`, tc.code)))}, nil
				}
				require.Contains(t, req.URL.Path, "/backend-api/codex/responses")
				return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: {\"type\":\"response.completed\",\"response\":{\"output\":[{\"type\":\"image_generation_call\",\"result\":\"aGVsbG8=\"}]}}\n\n"))}, nil
			}}
			body := []byte(`{"model":"gpt-image-2.5-sunburst","prompt":"draw"}`)
			c, _ := newOpenAIImagesTestContext(t, body)
			svc := newOpenAIImagesTestService(upstream)
			parsed, err := svc.ParseOpenAIImagesRequest(c, body)
			require.NoError(t, err)
			result, err := svc.ForwardImages(context.Background(), c, directImagesTestAccount(), body, parsed, "")
			if tc.code != "" {
				require.NoError(t, err)
				require.NotNil(t, result)
				require.Equal(t, 2, calls)
			} else {
				require.Error(t, err)
				require.Equal(t, 1, calls)
			}
		})
	}
}

func TestCodexDirectImagesStreamDeliversPlainJSON(t *testing.T) {
	body := []byte(`{"model":"gpt-image-2","prompt":"draw","stream":true}`)
	c, rec := newOpenAIImagesTestContext(t, body)
	svc := newOpenAIImagesTestService(&httpUpstreamRecorder{resp: openAIImagesJSONResponse()})
	parsed, err := svc.ParseOpenAIImagesRequest(c, body)
	require.NoError(t, err)
	result, err := svc.ForwardImages(context.Background(), c, directImagesTestAccount(), body, parsed, "")
	require.NoError(t, err)
	require.Equal(t, 1, result.ImageCount)
	require.Equal(t, 20, result.Usage.ImageOutputTokens)
	require.Equal(t, "text/event-stream", rec.Header().Get("Content-Type"))
	require.Contains(t, rec.Body.String(), "event: image_generation.completed")
	require.Contains(t, rec.Body.String(), `"b64_json":"aGVsbG8="`)
}

// The live endpoint pretty-prints its JSON; the usage copied into the
// completed event must not split the SSE data line.
func TestCodexDirectImagesStreamKeepsPrettyPrintedUsageOnOneLine(t *testing.T) {
	body := []byte(`{"model":"gpt-image-2","prompt":"draw","stream":true}`)
	c, rec := newOpenAIImagesTestContext(t, body)
	resp := openAIImagesJSONResponse()
	resp.Body = io.NopCloser(strings.NewReader("{\n  \"created\": 1710000000,\n  \"data\": [\n    {\n      \"b64_json\": \"aGVsbG8=\"\n    }\n  ],\n  \"usage\": {\n    \"input_tokens\": 10,\n    \"output_tokens\": 20\n  }\n}\n"))
	svc := newOpenAIImagesTestService(&httpUpstreamRecorder{resp: resp})
	parsed, err := svc.ParseOpenAIImagesRequest(c, body)
	require.NoError(t, err)
	_, err = svc.ForwardImages(context.Background(), c, directImagesTestAccount(), body, parsed, "")
	require.NoError(t, err)

	out := strings.TrimRight(rec.Body.String(), "\n")
	var data string
	for _, line := range strings.Split(out, "\n") {
		require.True(t, line == "" || strings.HasPrefix(line, "event: ") || strings.HasPrefix(line, "data: "), "SSE line split mid-payload: %q", line)
		if strings.HasPrefix(line, "data: ") {
			data = strings.TrimPrefix(line, "data: ")
		}
	}
	require.True(t, gjson.Valid(data), "data line is not complete JSON: %q", data)
	require.Equal(t, "aGVsbG8=", gjson.Get(data, "b64_json").String())
	require.Equal(t, int64(20), gjson.Get(data, "usage.output_tokens").Int())
}

func TestCodexDirectImagesStreamConvertsCompleteJSON(t *testing.T) {
	encoded := encodeOpenAIImageTestPNG(t, 16, 9)
	usage := `{"input_tokens":10,"output_tokens":20,"total_tokens":30,"input_tokens_details":{"image_tokens":4,"cached_tokens":3,"cached_tokens_details":{"image_tokens":2,"text_tokens":1}}}`
	responseBody := fmt.Sprintf(`{"created":1710000000,"model":"gpt-image-2-codex","size":"1024x1024","output_format":"png","data":[{"b64_json":%q}],"usage":%s}`, encoded, usage)
	for _, test := range []struct {
		name, endpoint, contentType, responseFormat, eventType string
	}{
		{"generation_json", "/v1/images/generations", "application/json", "b64_json", "image_generation.completed"},
		{"edit_mislabeled_sse_url", "/v1/images/edits", "text/event-stream", "url", "image_edit.completed"},
		{"edit_missing_content_type", "/v1/images/edits", "", "b64_json", "image_edit.completed"},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := []byte(fmt.Sprintf(`{"model":"gpt-image-2","prompt":"draw","stream":true,"response_format":%q,"images":[{"image_url":"data:image/png;base64,AA=="}]}`, test.responseFormat))
			c, rec := newOpenAIImagesTestContext(t, body)
			c.Request.URL.Path = test.endpoint
			response := openAIImagesJSONResponse()
			response.Header.Del("Content-Type")
			if test.contentType != "" {
				response.Header.Set("Content-Type", test.contentType)
			}
			response.Body = io.NopCloser(strings.NewReader(responseBody))
			upstream := &httpUpstreamRecorder{resp: response}
			svc := newOpenAIImagesTestService(upstream)
			if test.contentType == "" {
				svc.cfg.Gateway.ImageStreamKeepaliveInterval = 60
			}
			parsed, err := svc.ParseOpenAIImagesRequest(c, body)
			require.NoError(t, err)

			result, err := svc.ForwardImages(context.Background(), c, directImagesTestAccount(), body, parsed, "")
			require.NoError(t, err)
			require.NotNil(t, result)
			assert.True(t, result.Stream)
			assert.Equal(t, 1, result.ImageCount)
			assert.Equal(t, []string{"16x9"}, result.ImageOutputSizes)
			assert.Equal(t, "gpt-image-2-codex", result.UpstreamResponseModel)
			assert.Equal(t, OpenAIUsage{
				InputTokens: 10, OutputTokens: 20, CacheReadInputTokens: 3,
				ImageInputTokens: 4, ImageCacheReadTokens: 2, ImageOutputTokens: 20,
			}, result.Usage)
			assert.Len(t, upstream.requests, 1, "a complete JSON response must not cause another generation request")
			assert.True(t, gjson.GetBytes(upstream.lastBody, "stream").Bool())
			assert.Equal(t, "text/event-stream", upstream.lastReq.Header.Get("Accept"))
			assert.Equal(t, http.StatusOK, rec.Code)
			assert.Equal(t, "text/event-stream", rec.Header().Get("Content-Type"))
			events := parseOpenAIImageTestSSEEvents(rec.Body.String())
			require.Len(t, events, 1)
			assert.Equal(t, test.eventType, events[0].Name)
			assert.Equal(t, test.eventType, gjson.Get(events[0].Data, "type").String())
			assert.EqualValues(t, 1710000000, gjson.Get(events[0].Data, "created_at").Int())
			assert.Equal(t, "gpt-image-2", gjson.Get(events[0].Data, "model").String())
			assert.Equal(t, "16x9", gjson.Get(events[0].Data, "size").String())
			assert.Equal(t, encoded, gjson.Get(events[0].Data, "b64_json").String())
			assert.JSONEq(t, usage, gjson.Get(events[0].Data, "usage").Raw)
			if test.responseFormat == "url" {
				assert.Equal(t, "data:image/png;base64,"+encoded, gjson.Get(events[0].Data, "url").String())
			}
		})
	}
}

func TestCodexDirectImagesStreamRejectsInvalidJSONFallback(t *testing.T) {
	for _, test := range []struct {
		name, response string
		readLimit      int64
		readErr        error
	}{
		{name: "empty", response: ""},
		{name: "empty_data", response: `{"data":[]}`},
		{name: "no_image_data", response: `{"data":[{"b64_json":""}]}`},
		{name: "malformed", response: `{"data":[`},
		{name: "error", response: `{"error":{"type":"server_error","message":"image generation failed"}}`},
		{name: "exceeds_read_limit", response: `{"data":[{"b64_json":"aGVsbG8="}]}`, readLimit: 16},
		{name: "complete_json_read_error", response: `{"data":[{"b64_json":"aGVsbG8="}]}`, readErr: io.ErrUnexpectedEOF},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := []byte(`{"model":"gpt-image-2","prompt":"draw","stream":true}`)
			c, rec := newOpenAIImagesTestContext(t, body)
			response := openAIImagesJSONResponse()
			response.Body = io.NopCloser(strings.NewReader(test.response))
			if test.readErr != nil {
				response.Body = io.NopCloser(io.MultiReader(strings.NewReader(test.response), &openAIImagesReadErrorBody{err: test.readErr}))
			}
			upstream := &httpUpstreamRecorder{resp: response}
			svc := newOpenAIImagesTestService(upstream)
			svc.cfg.Gateway.UpstreamResponseReadMaxBytes = test.readLimit
			parsed, err := svc.ParseOpenAIImagesRequest(c, body)
			require.NoError(t, err)

			result, err := svc.ForwardImages(context.Background(), c, directImagesTestAccount(), body, parsed, "")
			require.Error(t, err)
			assert.Nil(t, result)
			assert.Len(t, upstream.requests, 1)
			assert.NotContains(t, rec.Body.String(), "image_generation.completed")
			if test.readLimit > 0 {
				assert.ErrorIs(t, err, ErrUpstreamResponseBodyTooLarge)
			}
			if test.readErr != nil {
				assert.ErrorIs(t, err, test.readErr)
			}
		})
	}
}

func TestCodexDirectImagesMultipleOutputs(t *testing.T) {
	for _, stream := range []bool{false, true} {
		t.Run(fmt.Sprint(stream), func(t *testing.T) {
			body := []byte(fmt.Sprintf(`{"model":"gpt-image-2.5-flare","prompt":"draw","n":2,"stream":%t}`, stream))
			c, rec := newOpenAIImagesTestContext(t, body)
			response := `{"data":[{"b64_json":"AA=="},{"b64_json":"AQ=="}],"usage":{"input_tokens":10,"output_tokens":40}}`
			upstream := &httpUpstreamRecorder{resp: &http.Response{StatusCode: 200, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(response))}}
			svc := newOpenAIImagesTestService(upstream)
			parsed, err := svc.ParseOpenAIImagesRequest(c, body)
			require.NoError(t, err)
			result, err := svc.ForwardImages(context.Background(), c, directImagesTestAccount(), body, parsed, "")
			require.NoError(t, err)
			require.Equal(t, 2, result.ImageCount)
			require.Equal(t, 40, result.Usage.ImageOutputTokens)
			require.False(t, result.Stream)
			require.False(t, parsed.EffectiveStream())
			require.Len(t, upstream.requests, 1)
			require.EqualValues(t, 2, gjson.GetBytes(upstream.lastBody, "n").Int())
			require.False(t, gjson.GetBytes(upstream.lastBody, "stream").Bool())
			require.Equal(t, "application/json", upstream.lastReq.Header.Get("Accept"))
			require.Contains(t, rec.Header().Get("Content-Type"), "application/json")
			require.Len(t, gjson.GetBytes(rec.Body.Bytes(), "data").Array(), 2)
		})
	}
}

func TestCodexDirectImagesStreaming(t *testing.T) {
	for _, test := range []struct {
		name, events          string
		wantCount             int
		wantError, disconnect bool
	}{
		{"completed", "complete", 1, false, false},
		{"duplicate", "complete,complete", 1, false, false},
		{"disconnect", "partial,complete", 1, false, true},
		{"truncated", "partial", 0, true, false},
		{"partial_requested_multiple", "complete", 1, false, false},
		{"error", "error", 0, true, false},
		{"partial_success", "complete,error", 1, true, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			body := []byte(`{"model":"gpt-image-2","prompt":"edit","images":[{"image_url":"data:image/png;base64,AA=="}],"stream":true,"response_format":"url"}`)
			if test.name == "partial_requested_multiple" {
				body = []byte(`{"model":"gpt-image-2","prompt":"edit","n":2,"images":[{"image_url":"data:image/png;base64,AA=="}],"stream":true,"response_format":"url"}`)
			}
			c, rec := newOpenAIImagesTestContext(t, body)
			c.Request.URL.Path = "/v1/images/edits"
			if test.disconnect {
				c.Writer = &failingOpenAIImageWriter{ResponseWriter: c.Writer, failAfter: 1}
			}
			frames := map[string]string{
				"partial":  `{"type":"image_generation.partial_image","b64_json":"AA==","partial_image_index":0}`,
				"complete": `{"type":"image_generation.completed","model":"gpt-image-2-codex","size":"1024x1024","b64_json":"aGVsbG8=","output_format":"webp","usage":{"input_tokens":10,"output_tokens":20}}`,
				"error":    `{"type":"error","error":{"type":"server_error","message":"overloaded"}}`,
			}
			var stream strings.Builder
			for _, event := range strings.Split(test.events, ",") {
				fmt.Fprintf(&stream, "data: %s\n\n", frames[event])
			}
			upstream := &httpUpstreamRecorder{resp: &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(stream.String()))}}
			if test.name == "partial_requested_multiple" {
				upstream.resp.Header.Set("Content-Type", "application/json")
				upstream.resp.Body = io.NopCloser(strings.NewReader(`{"model":"gpt-image-2-codex","data":[{"b64_json":"aGVsbG8=","output_format":"webp"}],"usage":{"input_tokens":10,"output_tokens":20}}`))
			}
			svc := newOpenAIImagesTestService(upstream)
			parsed, err := svc.ParseOpenAIImagesRequest(c, body)
			require.NoError(t, err)
			result, err := svc.ForwardImages(context.Background(), c, directImagesTestAccount(), body, parsed, "")
			if test.wantError {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			if test.wantCount > 0 {
				require.NotNil(t, result)
				require.Equal(t, test.wantCount, result.ImageCount)
				require.Equal(t, 20, result.Usage.ImageOutputTokens)
				if !test.wantError {
					require.Equal(t, "gpt-image-2-codex", result.UpstreamResponseModel)
				}
			}
			require.Equal(t, "/backend-api/codex/images/edits", upstream.lastReq.URL.Path)
			if parsed.N > 1 {
				require.False(t, result.Stream)
				require.Equal(t, "application/json", upstream.lastReq.Header.Get("Accept"))
				require.Len(t, gjson.GetBytes(rec.Body.Bytes(), "data").Array(), 1)
				require.Equal(t, "data:image/webp;base64,aGVsbG8=", gjson.GetBytes(rec.Body.Bytes(), "data.0.url").String())
				return
			}
			require.Equal(t, "text/event-stream", upstream.lastReq.Header.Get("Accept"))
			if !test.disconnect && test.wantCount > 0 {
				require.Contains(t, rec.Body.String(), "event: image_edit.completed")
				require.Contains(t, rec.Body.String(), "data:image/webp;base64,aGVsbG8=")
			}
		})
	}
}

func TestCodexDirectImagesStreamingReadErrorIsClassified(t *testing.T) {
	body := []byte(`{"model":"gpt-image-2","prompt":"draw","stream":true}`)
	c, _ := newOpenAIImagesTestContext(t, body)
	upstream := &httpUpstreamRecorder{resp: &http.Response{
		StatusCode: http.StatusOK,
		Header:     http.Header{"Content-Type": {"text/event-stream"}},
		Body:       &openAIImagesReadErrorBody{err: io.ErrUnexpectedEOF},
	}}
	svc := newOpenAIImagesTestService(upstream)
	parsed, err := svc.ParseOpenAIImagesRequest(c, body)
	require.NoError(t, err)

	result, err := svc.ForwardImages(context.Background(), c, directImagesTestAccount(), body, parsed, "")
	require.Nil(t, result)
	require.ErrorIs(t, err, io.ErrUnexpectedEOF)
	_, _, ok := OpenAIUpstreamStreamReadErrorDetails(err)
	require.True(t, ok, "direct image stream read errors must use the shared ambiguous-read classification")
}

func TestCodexDirectImagesEmptyResponseFails(t *testing.T) {
	for _, body := range []string{`{"data":[]}`, `{"data":[{"b64_json":""}]}`, `{}`, `{"error":{"message":"overloaded","type":"server_error"}}`, `not json`} {
		_, err := parseCodexDirectImagesResponse([]byte(body))
		require.Error(t, err)
	}
}

func TestCodexDirectImagesAccountTestAndWhitelist(t *testing.T) {
	body := []byte(`{"model":"gpt-image-2.5-sunburst","prompt":"draw"}`)
	c, rec := newOpenAIImagesTestContext(t, body)
	upstream := &httpUpstreamRecorder{resp: openAIImagesJSONResponse()}
	svc := &AccountTestService{httpUpstream: upstream}
	require.NoError(t, svc.testOpenAIImageOAuth(c, context.Background(), directImagesTestAccount(), "gpt-image-2.5-sunburst", "draw"))
	require.Equal(t, "/backend-api/codex/images/generations", upstream.lastReq.URL.Path)
	require.Contains(t, rec.Body.String(), `"success":true`)
	newCodexModelsOAuthCacheServer(t, `{"models":[{"slug":"gpt-5.6-luna"}]}`)
	svc.openaiGatewayService = &OpenAIGatewayService{}
	account := newCodexModelsTestAccount()
	account.Credentials["model_mapping"] = map[string]any{"gpt-image-2.5-flare": "gpt-image-2.5-flare"}
	models, err := svc.FetchOpenAIAccountModels(context.Background(), account)
	require.NoError(t, err)
	for _, model := range models {
		require.NotEqual(t, "gpt-image-2.5-sunburst", model.ID)
	}
}
