//go:build unit

package handler

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/model"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	middleware2 "github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const imageFailureContractMessage = "抱歉，刚才图片生成服务出现错误，这次没能成功生成 BLG 夺冠海报。目前无法提供成品图片。"

type imageFailureHTTPReply struct {
	status int
	body   string
	err    error
}

type imageFailureSequenceUpstream struct {
	service.HTTPUpstream
	contentType string
	replies     []imageFailureHTTPReply
	retryAfter  [][]string
	accountIDs  []int64
	requests    []*http.Request
}

func (u *imageFailureSequenceUpstream) Do(req *http.Request, _ string, accountID int64, _ int) (*http.Response, error) {
	index := len(u.accountIDs)
	u.accountIDs = append(u.accountIDs, accountID)
	u.requests = append(u.requests, req)
	if index >= len(u.replies) {
		return nil, errors.New("unexpected extra image request")
	}
	reply := u.replies[index]
	if reply.err != nil {
		return nil, reply.err
	}
	header := http.Header{"Content-Type": {"application/json"}}
	if u.contentType != "" {
		header.Set("Content-Type", u.contentType)
	}
	if index < len(u.retryAfter) {
		header["Retry-After"] = u.retryAfter[index]
	}
	return &http.Response{
		StatusCode: reply.status,
		Header:     header,
		Body:       io.NopCloser(strings.NewReader(reply.body)),
		Request:    req,
	}, nil
}

const privateImageSuccessFixture = `{"created":0,"data":[{"b64_json":"AA=="}],"summary":{"outcome":"complete","requested_images":1,"response_images":1,"reason":null}}`

func privateImageFailureFixture(body string) string {
	code := gjson.Get(body, "error.code").Str
	return strings.TrimSuffix(body, "}") +
		fmt.Sprintf(`,"summary":{"outcome":"failed","requested_images":null,"response_images":0,"reason":%q}}`, code)
}

func TestOpenAIGatewayHandlerImages_WebImageReplayBoundary(t *testing.T) {
	const privateBase = "http://kkai-chatgpt-web-image:8080/v2"
	const otherBase = "https://image.example/v1"
	const officialBase = "https://api.openai.com/v1"
	const rateLimit = `{"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"Image request rate limited"}}`
	const requestID = "7855ba90-dae3-47c3-a719-5b112fe3a58a"
	const success = `{"data":[{"b64_json":"AA=="}]}`
	busy := privateImageFailureFixture(`{"error":{"param":null,"type":"invalid_request_error","code":"server_busy","message":"Image workers or eligible accounts are busy."}}`)
	const failure = `{"error":{"param":null,"type":"server_error","code":"image_generation_failed","message":"No image was returned."}}`
	validation := privateImageFailureFixture(`{"error":{"param":"style","type":"invalid_request_error","code":"invalid_request","message":"Field 'style' is unsupported for image edits."}}`)
	for _, tc := range []struct {
		name     string
		bases    []string
		replies  []imageFailureHTTPReply
		status   int
		calls    []int64
		terminal bool
		spoofID  bool
		editJSON bool
		param    string
	}{
		{"502 may have executed", []string{privateBase, otherBase}, []imageFailureHTTPReply{{502, failure, nil}}, 502, []int64{1}, true, false, false, ""},
		{"claimed busy contains a receipt", []string{privateBase, otherBase}, []imageFailureHTTPReply{{429, strings.Replace(busy, `{"error"`, `{"id":"task-123","error"`, 1), nil}}, 502, []int64{1}, true, false, false, ""},
		{"in-band error may have executed", []string{privateBase, otherBase}, []imageFailureHTTPReply{{200, failure, nil}}, 502, []int64{1}, true, false, false, ""},
		{"empty success may have executed", []string{privateBase, otherBase}, []imageFailureHTTPReply{{200, `{"data":[]}`, nil}}, 502, []int64{1}, true, false, false, ""},
		{"non-string image value may have executed", []string{privateBase, otherBase}, []imageFailureHTTPReply{{200, `{"data":[{"b64_json":42}]}`, nil}}, 502, []int64{1}, true, false, false, ""},
		{"valid partial result is delivered", []string{privateBase, otherBase}, []imageFailureHTTPReply{{200, strings.Replace(privateImageSuccessFixture, `,"summary"`, `,"error":{"message":"Partial output."},"summary"`, 1), nil}}, 200, []int64{1}, false, false, false, ""},
		{"lost response may have executed", []string{privateBase, otherBase}, []imageFailureHTTPReply{{err: io.ErrUnexpectedEOF}}, 502, []int64{1}, true, false, false, ""},
		{"explicit capacity permits failover", []string{privateBase, otherBase}, []imageFailureHTTPReply{{429, busy, nil}, {200, success, nil}}, 200, []int64{1, 2}, false, true, false, ""},
		{"busy then independent uncertain failure", []string{privateBase, otherBase}, []imageFailureHTTPReply{{429, busy, nil}, {502, "upstream unavailable", nil}}, 502, []int64{1, 2}, true, false, false, ""},
		{"explicit capacity permits same-account retry", []string{privateBase, otherBase}, []imageFailureHTTPReply{{429, busy, nil}, {200, privateImageSuccessFixture, nil}}, 200, []int64{1, 1}, false, true, false, ""},
		{"unsent transport permits failover", []string{privateBase, otherBase}, []imageFailureHTTPReply{{err: &service.PluginTransportError{RequestSent: false, Message: "not sent"}}, {200, success, nil}}, 200, []int64{1, 2}, false, false, false, ""},
		{"earlier unconfirmed account cannot replay into private service", []string{otherBase, privateBase}, []imageFailureHTTPReply{{502, "<html>unavailable</html>", nil}}, 502, []int64{1}, true, false, false, ""},
		{"earlier unconfirmed edit remains uncertain", []string{otherBase, privateBase}, []imageFailureHTTPReply{{502, "<html>unavailable</html>", nil}}, 502, []int64{1}, true, false, true, ""},
		{"bare edit 403", []string{otherBase, privateBase}, []imageFailureHTTPReply{{403, "Forbidden", nil}}, 502, []int64{1}, true, false, true, ""},
		{"HTML edit 403", []string{otherBase, privateBase}, []imageFailureHTTPReply{{403, "<html>Forbidden</html>", nil}}, 502, []int64{1}, true, false, true, ""},
		{"truncated edit 403", []string{otherBase, privateBase}, []imageFailureHTTPReply{{403, `{"error":{"type":"upstream_error"`, nil}}, 502, []int64{1}, true, false, true, ""},
		{"paused private binding still protects two external routes", []string{otherBase, otherBase, privateBase}, []imageFailureHTTPReply{{403, "Forbidden", nil}}, 502, []int64{1}, true, false, true, ""},
		{"official admission limit permits alternate", []string{officialBase, otherBase, privateBase}, []imageFailureHTTPReply{{429, rateLimit, nil}, {200, success, nil}}, 200, []int64{1, 2}, false, false, false, ""},
		{"external lookalike does not permit alternate", []string{otherBase, otherBase, privateBase}, []imageFailureHTTPReply{{429, rateLimit, nil}}, 502, []int64{1}, true, false, false, ""},
		{"official limit then uncertain alternate", []string{officialBase, otherBase, privateBase}, []imageFailureHTTPReply{{429, rateLimit, nil}, {403, "Forbidden", nil}}, 502, []int64{1, 2}, true, false, false, ""},
		{"unrelated account keeps legacy failover", []string{otherBase, otherBase}, []imageFailureHTTPReply{{502, failure, nil}, {200, success, nil}}, 200, []int64{1, 2}, false, false, false, ""},
		{"valid JSON edit rejected before dispatch", []string{privateBase, otherBase}, nil, 400, nil, false, false, true, ""},
		{"other service accepts valid JSON edit", []string{otherBase}, []imageFailureHTTPReply{{200, success, nil}}, 200, []int64{1}, false, false, true, ""},
		{"validation diagnostic keeps safe parameter", []string{privateBase, otherBase}, []imageFailureHTTPReply{{400, validation, nil}}, 400, []int64{1}, false, false, false, "style"},
		{"unstructured 400 may have executed", []string{privateBase, otherBase}, []imageFailureHTTPReply{{400, "<html>bad request</html>", nil}}, 502, []int64{1}, true, false, false, ""},
		{"unstructured 413 may have executed", []string{privateBase, otherBase}, []imageFailureHTTPReply{{413, "Request too large.", nil}}, 502, []int64{1}, true, false, false, ""},
		{"structured 413 preserves upload diagnostic", []string{privateBase, otherBase}, []imageFailureHTTPReply{{413, privateImageFailureFixture(`{"error":{"param":null,"type":"invalid_request_error","code":"image_upload_too_large","message":"Reference upload exceeds the size limit."}}`), nil}}, 413, []int64{1}, false, false, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var accounts []service.Account
			for i, baseURL := range tc.bases {
				credentials := map[string]any{"api_key": "key", "base_url": baseURL}
				if tc.name == "explicit capacity permits same-account retry" || tc.name == "502 may have executed" {
					credentials["pool_mode"] = true
					credentials["pool_mode_retry_status_codes"] = []any{429, 502}
				}
				accounts = append(accounts, service.Account{ID: int64(i + 1), Name: fmt.Sprint(i), Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: !(baseURL == privateBase && strings.HasPrefix(tc.name, "paused private")), Priority: i, Credentials: credentials})
			}
			upstream := &imageFailureSequenceUpstream{replies: tc.replies}
			if tc.name == "busy then independent uncertain failure" {
				upstream.retryAfter = [][]string{{"13"}}
			}
			if tc.name == "explicit capacity permits same-account retry" {
				upstream.retryAfter = [][]string{{"0"}}
			}
			h := newOpenAIImagesFailureHandler(t, accounts, upstream)
			ctx := context.WithValue(t.Context(), ctxkey.RequestID, requestID)
			c, rec := newOpenAIResponsesFailoverTestContext(t, ctx)
			path, body := "/v1/images/generations", `{"model":"gpt-image-2.6-sunburst","prompt":"draw"}`
			if tc.editJSON {
				path, body = "/v1/images/edits", `{"model":"gpt-image-2.6-sunburst","prompt":"edit","images":[{"image_url":"https://example.test/a.png"}]}`
			}
			c.Request = httptest.NewRequest(http.MethodPost, path, strings.NewReader(body)).WithContext(ctx)
			c.Request.Header.Set("Content-Type", "application/json")
			if tc.editJSON && len(tc.replies) > 0 && tc.replies[0].status == http.StatusForbidden {
				var form bytes.Buffer
				writer := multipart.NewWriter(&form)
				require.NoError(t, writer.WriteField("model", "gpt-image-2.6-sunburst"))
				require.NoError(t, writer.WriteField("prompt", "edit"))
				imageField, err := writer.CreateFormFile("image", "reference.png")
				require.NoError(t, err)
				_, err = imageField.Write([]byte("image fixture"))
				require.NoError(t, err)
				require.NoError(t, writer.Close())
				c.Request = httptest.NewRequest(http.MethodPost, path, &form).WithContext(ctx)
				c.Request.Header.Set("Content-Type", writer.FormDataContentType())
			}
			c.Request.Header.Set("X-KKai-Image-Request-Id", "untrusted")
			if tc.spoofID {
				c.Request.Header.Set("X-Request-ID", requestID)
			}
			key, ok := middleware2.GetAPIKeyFromContext(c)
			require.True(t, ok)
			key.Group.AllowImageGeneration = true

			h.Images(c)

			require.Equal(t, tc.calls, upstream.accountIDs)
			require.Equal(t, tc.status, rec.Code, rec.Body.String())
			if tc.terminal {
				require.Equal(t, "exhausted", rec.Result().Header.Get("X-Sub2-Retry-Status"))
				require.Equal(t, "upstream_outcome_unknown", gjson.GetBytes(rec.Body.Bytes(), "error.code").Str)
			} else {
				require.Empty(t, rec.Result().Header.Get("X-Sub2-Retry-Status"))
			}
			if tc.name == "busy then independent uncertain failure" {
				assert.False(t, gjson.GetBytes(rec.Body.Bytes(), "error.metadata.kkai_image_outcome").Exists())
				assert.Empty(t, rec.Result().Header.Get("Retry-After"))
			}
			if tc.status == http.StatusBadRequest {
				require.Equal(t, "invalid_request_error", gjson.GetBytes(rec.Body.Bytes(), "error.type").Str)
				require.Equal(t, tc.param, gjson.GetBytes(rec.Body.Bytes(), "error.param").Str)
			}
			if tc.status == http.StatusRequestEntityTooLarge {
				require.Equal(t, "image_upload_too_large", gjson.GetBytes(rec.Body.Bytes(), "error.code").Str)
				require.Contains(t, rec.Body.String(), "Reference upload exceeds the size limit.")
			}
			if tc.status == http.StatusOK {
				require.Equal(t, "AA==", gjson.GetBytes(rec.Body.Bytes(), "data.0.b64_json").Str)
				require.False(t, gjson.GetBytes(rec.Body.Bytes(), "error").Exists())
			}
			if tc.editJSON && tc.status == http.StatusBadRequest {
				require.Contains(t, rec.Body.String(), "multipart/form-data")
			}
			var privateID string
			for i, req := range upstream.requests {
				outboundID := req.Header.Get("X-KKai-Image-Request-Id")
				if tc.bases[upstream.accountIDs[i]-1] == privateBase {
					require.True(t, service.HTTPUpstreamRedirectsDisabled(req.Context()))
					_, err := uuid.Parse(outboundID)
					require.NoError(t, err)
					if tc.spoofID {
						require.NotEqual(t, requestID, outboundID)
					} else {
						require.Equal(t, requestID, outboundID)
					}
					if privateID != "" {
						require.Equal(t, privateID, outboundID)
					}
					privateID = outboundID
				} else {
					require.Empty(t, outboundID)
				}
			}
		})
	}
}

func TestOpenAIGatewayHandlerImages_WebImageResultErrors(t *testing.T) {
	const privateMessage = "private upstream prompt and path"
	const contentPolicy = `{"error":{"type":"invalid_request_error","code":"content_policy_violation","param":null,"message":"` + privateMessage + `"}}`
	const localFile = `{"error":{"type":"invalid_request_error","code":"image_local_file_required","param":"prompt","message":"` + privateMessage + `"}}`
	const textOnly = `{"error":{"type":"server_error","code":"image_text_only","param":null,"message":"` + privateMessage + `"}}`
	const resultMissing = `{"error":{"type":"server_error","code":"image_result_missing","param":null,"message":"` + privateMessage + `"}}`
	const requestTimeout = `{"error":{"type":"server_error","code":"image_request_timeout","param":null,"message":"` + privateMessage + `"}}`
	const quotaExhausted = `{"error":{"type":"server_error","code":"image_upstream_quota_exhausted","param":null,"message":"` + privateMessage + `"}}`
	for _, tc := range []struct {
		name          string
		provider      imageFailureHTTPReply
		requestStream bool
		committed     bool
		status        int
		code          string
		param         string
	}{
		{"content policy", imageFailureHTTPReply{status: 400, body: contentPolicy}, false, false, 400, "content_policy_violation", ""},
		{"content policy before stream", imageFailureHTTPReply{status: 400, body: contentPolicy}, true, false, 400, "content_policy_violation", ""},
		{"content policy committed stream", imageFailureHTTPReply{status: 400, body: contentPolicy}, true, true, 200, "content_policy_violation", ""},
		{"content policy without param", imageFailureHTTPReply{status: 400, body: strings.Replace(contentPolicy, `"param":null,`, "", 1)}, false, false, 502, "upstream_outcome_unknown", ""},
		{"local file", imageFailureHTTPReply{status: 422, body: localFile}, false, false, 422, "image_local_file_required", "prompt"},
		{"text only", imageFailureHTTPReply{status: 502, body: textOnly}, true, false, 502, "image_text_only", ""},
		{"image result missing", imageFailureHTTPReply{status: 502, body: resultMissing}, false, false, 502, "image_result_missing", ""},
		{"upstream quota exhausted", imageFailureHTTPReply{status: 502, body: quotaExhausted}, false, false, 502, "image_upstream_quota_exhausted", ""},
		{"request timeout", imageFailureHTTPReply{status: 502, body: requestTimeout}, false, false, 502, "image_request_timeout", ""},
		{"request timeout committed stream", imageFailureHTTPReply{status: 502, body: requestTimeout}, true, true, 200, "image_request_timeout", ""},
		{"upstream quota exhausted without param", imageFailureHTTPReply{status: 502, body: strings.Replace(quotaExhausted, `"param":null,`, "", 1)}, false, false, 502, "image_upstream_quota_exhausted", ""},
		{"upstream quota exhausted committed stream", imageFailureHTTPReply{status: 502, body: quotaExhausted}, true, true, 200, "image_upstream_quota_exhausted", ""},
		{"upstream quota exhausted unexpected field", imageFailureHTTPReply{status: 502, body: strings.Replace(quotaExhausted, `"param":null`, `"unknown":null`, 1)}, false, false, 502, "upstream_outcome_unknown", ""},
		{"committed stream", imageFailureHTTPReply{status: 422, body: localFile}, true, true, 200, "image_local_file_required", "prompt"},
		{"malformed lookalike", imageFailureHTTPReply{status: 422, body: strings.Replace(localFile, `"prompt"`, `"model"`, 1)}, false, false, 502, "upstream_outcome_unknown", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var accounts []service.Account
			for i, baseURL := range []string{"http://kkai-chatgpt-web-image:8080/v2", "https://image.example/v1"} {
				credentials := map[string]any{"api_key": "key", "base_url": baseURL, "pool_mode": true, "pool_mode_retry_status_codes": []any{422, 502}}
				accounts = append(accounts, service.Account{ID: int64(i + 1), Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true, Priority: i, Credentials: credentials})
			}
			reply := tc.provider
			reply.body = privateImageFailureFixture(reply.body)
			upstream := &imageFailureSequenceUpstream{replies: []imageFailureHTTPReply{reply}}
			h := newOpenAIImagesFailureHandler(t, accounts, upstream)
			c, rec := newOpenAIResponsesFailoverTestContext(t, t.Context())
			body := fmt.Sprintf(`{"model":"gpt-image-2.6-sunburst","prompt":"draw","stream":%t}`, tc.requestStream)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(body)).WithContext(t.Context())
			c.Request.Header.Set("Content-Type", "application/json")
			key, ok := middleware2.GetAPIKeyFromContext(c)
			require.True(t, ok)
			key.Group.AllowImageGeneration = true
			if tc.committed {
				c.Header("Content-Type", "text/event-stream")
				c.Writer.Flush()
				_, err := c.Writer.WriteString(": ping\n\n")
				require.NoError(t, err)
			}

			h.Images(c)

			require.Equal(t, []int64{1}, upstream.accountIDs)
			require.Equal(t, tc.status, rec.Code, rec.Body.String())
			require.Empty(t, rec.Result().Header.Get("Retry-After"))
			response := rec.Body.String()
			if tc.committed {
				payload, ok := strings.CutPrefix(response, ": ping\n\nevent: error\ndata: ")
				require.True(t, ok, response)
				response = strings.TrimSpace(payload)
			} else {
				require.Equal(t, "exhausted", rec.Result().Header.Get("X-Sub2-Retry-Status"))
			}
			require.True(t, gjson.Valid(response), response)
			require.Equal(t, tc.code, gjson.Get(response, "error.code").Str)
			require.Equal(t, tc.param, gjson.Get(response, "error.param").Str)
			if tc.code == "content_policy_violation" {
				require.Equal(t, "invalid_request_error", gjson.Get(response, "error.type").Str)
				require.Equal(t, "The image request was blocked by upstream content policy.", gjson.Get(response, "error.message").Str)
			}
			require.False(t, gjson.Get(response, "error.metadata.kkai_image_outcome").Exists())
			if tc.committed {
				require.Equal(t, "exhausted", gjson.Get(response, "error.metadata.kkai_image_retry_status").Str)
			}
			if tc.code != "" {
				require.NotContains(t, response, privateMessage)
			}
		})
	}
}

func TestOpenAIGatewayHandlerImages_WebImageAdmissionRetry(t *testing.T) {
	busy := privateImageFailureFixture(`{"error":{"param":null,"type":"invalid_request_error","code":"server_busy","message":"Image workers or eligible accounts are busy."}}`)
	for _, tc := range []struct {
		name                  string
		hint                  []string
		retries               int
		deadline              time.Duration
		edit, cancel, recover bool
		wantCalls             []int64
		wantStatus            int
		wantHint              string
		wantElapsed           time.Duration
	}{
		{name: "generation recovers after 10s", hint: []string{"10"}, retries: 3, recover: true, wantCalls: []int64{1, 1}, wantStatus: 200, wantElapsed: 10 * time.Second},
		{name: "multipart edit recovers immediately", hint: []string{"0"}, retries: 3, edit: true, recover: true, wantCalls: []int64{1, 1}, wantStatus: 200},
		{name: "aliases share one follow-up", hint: []string{"0"}, retries: 3, wantCalls: []int64{1, 1}, wantStatus: 429, wantHint: "13"},
		{name: "HTTP date recovery", hint: []string{"Sat, 01 Jan 2000 00:00:07 GMT"}, retries: 3, recover: true, wantCalls: []int64{1, 1}, wantStatus: 200, wantElapsed: 7 * time.Second},
		{name: "combined values", hint: []string{"0, 1"}, retries: 3, wantCalls: []int64{1}, wantStatus: 429},
		{name: "configured zero", hint: []string{"10"}, wantCalls: []int64{1}, wantStatus: 429, wantHint: "10"},
		{name: "missing", retries: 3, wantCalls: []int64{1}, wantStatus: 429},
		{name: "repeated", hint: []string{"0", "1"}, retries: 3, wantCalls: []int64{1}, wantStatus: 429},
		{name: "invalid", hint: []string{"-1"}, retries: 3, wantCalls: []int64{1}, wantStatus: 429},
		{name: "past HTTP date", hint: []string{"Fri, 01 Jan 1999 00:00:00 GMT"}, retries: 3, wantCalls: []int64{1}, wantStatus: 429},
		{name: "client hint exceeds 7 days", hint: []string{"604801"}, retries: 3, wantCalls: []int64{1}, wantStatus: 429},
		{name: "exceeds automatic wait", hint: []string{"11"}, retries: 3, wantCalls: []int64{1}, wantStatus: 429, wantHint: "11"},
		{name: "deadline leaves no retry time", hint: []string{"5"}, retries: 3, deadline: 5 * time.Second, wantCalls: []int64{1}, wantStatus: 429, wantHint: "5"},
		{name: "canceled while waiting", hint: []string{"10"}, retries: 3, cancel: true, wantCalls: []int64{1}, wantStatus: 499, wantElapsed: time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			accounts := make([]service.Account, 2)
			for i := range accounts {
				accounts[i] = service.Account{
					ID: int64(i + 1), Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
					Status: service.StatusActive, Schedulable: true, Priority: i,
					Credentials: map[string]any{"api_key": "test-key", "base_url": "http://kkai-chatgpt-web-image:8080/v2", "pool_mode": true, "pool_mode_retry_count": tc.retries},
				}
			}
			upstream := &imageFailureSequenceUpstream{
				replies:    []imageFailureHTTPReply{{429, busy, nil}, {429, busy, nil}},
				retryAfter: [][]string{tc.hint, {"13"}},
			}
			if tc.recover {
				upstream.replies[1] = imageFailureHTTPReply{200, privateImageSuccessFixture, nil}
				upstream.retryAfter = upstream.retryAfter[:1]
			}
			h := newOpenAIImagesFailureHandler(t, accounts, upstream)
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				if tc.deadline > 0 {
					var stop context.CancelFunc
					ctx, stop = context.WithTimeout(ctx, tc.deadline)
					defer stop()
				}
				if tc.cancel {
					time.AfterFunc(time.Second, cancel)
				}
				c, rec := newOpenAIResponsesFailoverTestContext(t, ctx)
				path := "/v1/images/generations"
				if tc.edit {
					path = "/v1/images/edits"
				}
				c.Request = nativeImageRequest(t, path, false).WithContext(ctx)
				apiKey, ok := middleware2.GetAPIKeyFromContext(c)
				require.True(t, ok)
				apiKey.Group.AllowImageGeneration = true

				start := time.Now()
				h.Images(c)
				assert.Equal(t, tc.wantElapsed, time.Since(start))
				assert.Equal(t, tc.wantCalls, upstream.accountIDs)
				if tc.cancel {
					assert.Equal(t, tc.wantStatus, c.Writer.Status())
					return
				}
				assert.Equal(t, tc.wantStatus, rec.Code, rec.Body.String())
				assert.Equal(t, tc.wantHint, rec.Result().Header.Get("Retry-After"))
				if tc.wantStatus == 429 {
					assert.Equal(t, "exhausted", rec.Result().Header.Get("X-Sub2-Retry-Status"))
					assert.Equal(t, "rejected", gjson.GetBytes(rec.Body.Bytes(), "error.metadata.kkai_image_outcome").String())
				} else {
					assert.Empty(t, rec.Result().Header.Get("X-Sub2-Retry-Status"))
					assert.Equal(t, "AA==", gjson.GetBytes(rec.Body.Bytes(), "data.0.b64_json").String())
				}
			})
		})
	}
}

func TestOpenAIGatewayHandlerImages_WebImageAdmissionRetrySlotExhausted(t *testing.T) {
	cache := &imagesQueuedRecoveryCache{inputTokensAdmissionCache: &inputTokensAdmissionCache{
		helperConcurrencyCacheStub: &helperConcurrencyCacheStub{
			accountSeq: []bool{true}, userSeq: []bool{true}, accountWaitDenied: true,
		},
	}}
	account := service.Account{
		ID: 1, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true, Concurrency: 1,
		Credentials: map[string]any{"api_key": "test-key", "base_url": "http://kkai-chatgpt-web-image:8080/v2", "pool_mode": true},
	}
	upstream := &imageFailureSequenceUpstream{
		replies:    []imageFailureHTTPReply{{429, privateImageFailureFixture(`{"error":{"type":"invalid_request_error","code":"server_busy","message":"Image service busy"}}`), nil}},
		retryAfter: [][]string{{"0"}},
	}
	h := newRecoveryAdmissionTestHandler(t, cache, []service.Account{account}, upstream)
	h.cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	c, rec := newOpenAIResponsesFailoverTestContext(t, t.Context())
	c.Request = nativeImageRequest(t, "/v1/images/generations", false).WithContext(t.Context())
	apiKey, ok := middleware2.GetAPIKeyFromContext(c)
	require.True(t, ok)
	apiKey.Group.AllowImageGeneration = true
	h.Images(c)
	require.Equal(t, []int64{1}, upstream.accountIDs)
	require.Equal(t, 1, cache.accountWaitCalls)
	assert.Equal(t, 429, rec.Code)
	assert.Equal(t, "exhausted", rec.Result().Header.Get("X-Sub2-Retry-Status"))
	assert.Equal(t, "0", rec.Result().Header.Get("Retry-After"))
	assert.Equal(t, "Image service busy", gjson.GetBytes(rec.Body.Bytes(), "error.message").String())
	assert.Equal(t, "rejected", gjson.GetBytes(rec.Body.Bytes(), "error.metadata.kkai_image_outcome").String())
}

func TestOpenAIGatewayHandlerImages_WebImageAdmissionAfterKeepalive(t *testing.T) {
	c, rec := newOpenAIResponsesFailoverTestContext(t, t.Context())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/images/edits", nil)
	c.Writer.Header().Set("Content-Type", "application/json")
	_, err := c.Writer.WriteString(" \n")
	require.NoError(t, err)
	c.Writer.Flush()

	h := &OpenAIGatewayHandler{}
	h.handleFailoverExhausted(c, &service.UpstreamFailoverError{
		Reason: service.ChatGPTWebImageAdmissionBusy, StatusCode: http.StatusTooManyRequests,
		ResponseHeaders: http.Header{"Retry-After": {"10"}}, ImageFailureMessage: "Image service busy",
	}, false)

	assert.Equal(t, http.StatusOK, rec.Code)
	assert.Empty(t, rec.Result().Header.Get("X-Sub2-Retry-Status"))
	assert.Empty(t, rec.Result().Header.Get("Retry-After"))
	assert.JSONEq(t, `{"error":{"type":"upstream_error","message":"Image service busy","metadata":{"kkai_image_retry_status":"exhausted"}}}`, rec.Body.String())
}

func newOpenAIImagesFailureHandler(t *testing.T, accounts []service.Account, upstream service.HTTPUpstream) *OpenAIGatewayHandler {
	t.Helper()
	cfg := &config.Config{
		RunMode:  config.RunModeSimple,
		Security: config.SecurityConfig{URLAllowlist: config.URLAllowlistConfig{AllowInsecureHTTP: true}},
	}
	gateway := service.NewOpenAIGatewayService(
		openAIImagesFailoverAccountRepo{accounts: accounts}, nil, nil, nil, nil, nil, nil,
		cfg, nil, nil, nil, nil, nil, upstream, nil, nil, nil, nil, nil, nil, nil, nil,
	)
	billing := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(billing.Stop)
	h := NewOpenAIGatewayHandler(
		gateway, service.NewConcurrencyService(nil), billing,
		service.NewAPIKeyService(nil, nil, nil, nil, nil, nil, cfg), nil, nil, nil, nil, cfg,
	)
	h.maxAccountSwitches = 10
	return h
}

func TestOpenAIGatewayHandlerImages_NativeFailureProofSurvivesAccountExhaustion(t *testing.T) {
	gin.SetMode(gin.TestMode)
	complete := `{"error":{"type":"upstream_error","message":"` + imageFailureContractMessage + `"}}`
	unknown := `<html>upstream unavailable</html>`
	for _, tc := range []struct {
		name        string
		replies     []imageFailureHTTPReply
		maxSwitches int
		wantCalls   int
		wantCode    string
	}{
		{name: "single_account_missing_code", replies: []imageFailureHTTPReply{{status: 502, body: complete}}, maxSwitches: 10, wantCalls: 1, wantCode: "image_provider_error"},
		{name: "single_account_null_code", replies: []imageFailureHTTPReply{{status: 502, body: strings.Replace(complete, `"type":`, `"code":null,"type":`, 1)}}, maxSwitches: 10, wantCalls: 1, wantCode: "image_provider_error"},
		{name: "maximum_switches", replies: []imageFailureHTTPReply{{status: 502, body: complete}, {status: 502, body: complete}}, maxSwitches: 0, wantCalls: 1, wantCode: "image_provider_error"},
		{name: "all_confirmed_failures", replies: []imageFailureHTTPReply{{status: 502, body: complete}, {status: 502, body: complete}}, maxSwitches: 10, wantCalls: 2, wantCode: "image_provider_error"},
		{name: "unknown_then_confirmed", replies: []imageFailureHTTPReply{{status: 502, body: unknown}, {status: 502, body: complete}}, maxSwitches: 10, wantCalls: 2},
		{name: "confirmed_then_unknown", replies: []imageFailureHTTPReply{{status: 502, body: complete}, {status: 502, body: unknown}}, maxSwitches: 10, wantCalls: 2},
		{name: "unknown_then_http200_error", replies: []imageFailureHTTPReply{{status: 502, body: unknown}, {status: 200, body: complete}}, maxSwitches: 10, wantCalls: 2},
		{name: "not_sent_then_confirmed", replies: []imageFailureHTTPReply{{err: &service.PluginTransportError{RequestSent: false, Message: "plugin rejected before dispatch"}}, {status: 502, body: complete}}, maxSwitches: 10, wantCalls: 2, wantCode: "image_provider_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			accounts := make([]service.Account, len(tc.replies))
			for i := range accounts {
				accounts[i] = service.Account{
					ID: int64(i + 1), Name: fmt.Sprintf("image-api-%d", i+1),
					Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
					Status: service.StatusActive, Schedulable: true, Priority: i,
					Credentials: map[string]any{"api_key": "image-test-key", "base_url": "https://image.example/v1"},
				}
			}
			upstream := &imageFailureSequenceUpstream{replies: tc.replies}
			h := newOpenAIImagesFailureHandler(t, accounts, upstream)
			h.maxAccountSwitches = tc.maxSwitches
			body := []byte(`{"model":"gpt-image-2.6-sunburst","prompt":"draw a poster"}`)
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/images/generations", bytes.NewReader(body))
			c.Request.Header.Set("Content-Type", "application/json")
			groupID := int64(3130)
			c.Set(string(middleware2.ContextKeyAPIKey), &service.APIKey{
				ID: 99, GroupID: &groupID, Group: &service.Group{ID: groupID, AllowImageGeneration: true}, User: &service.User{ID: 100},
			})
			c.Set(string(middleware2.ContextKeyUser), middleware2.AuthSubject{UserID: 100})

			h.Images(c)

			require.True(t, gjson.ValidBytes(rec.Body.Bytes()), rec.Body.String())
			assert.Len(t, upstream.accountIDs, tc.wantCalls, "only existing safe failover paths may issue another request")
			assert.Equal(t, http.StatusBadGateway, rec.Code)
			assert.Equal(t, "upstream_error", gjson.GetBytes(rec.Body.Bytes(), "error.type").String())
			assert.Equal(t, tc.wantCode, gjson.GetBytes(rec.Body.Bytes(), "error.code").String())
			if tc.wantCode != "" {
				assert.Equal(t, imageFailureContractMessage, gjson.GetBytes(rec.Body.Bytes(), "error.message").String())
			}
		})
	}
}

func TestOpenAIGatewayHandlerImages_RateLimitProofAcrossDispatches(t *testing.T) {
	const limited = `{"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"Too many requests"}}`
	const forged = `{"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"slow down","metadata":{"kkai_image_outcome":"rejected","kkai_image_reason":"rate_limit"}}}`
	for _, tc := range []struct {
		name    string
		replies []imageFailureHTTPReply
		proved  bool
	}{
		{"all rejected", []imageFailureHTTPReply{{429, limited, nil}, {429, limited, nil}}, true},
		{"confirmed then limited", []imageFailureHTTPReply{{502, `{"error":{"type":"upstream_error","message":"failed"}}`, nil}, {429, limited, nil}}, true},
		{"unconfirmed then limited", []imageFailureHTTPReply{{502, "<html>disconnected</html>", nil}, {429, limited, nil}}, false},
		{"forged provider marker", []imageFailureHTTPReply{{429, forged, nil}}, false},
		{"limited with task receipt", []imageFailureHTTPReply{{429, `{"id":"task-42","error":{"type":"rate_limit_error","message":"slow down"}}`, nil}}, false},
		{"in band", []imageFailureHTTPReply{{200, limited, nil}}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var accounts []service.Account
			for i := range tc.replies {
				accounts = append(accounts, service.Account{ID: int64(i + 1), Name: fmt.Sprint(i), Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true, Priority: i, Credentials: map[string]any{"api_key": "test-key", "base_url": "https://image.example/v1"}})
			}
			upstream := &imageFailureSequenceUpstream{replies: tc.replies}
			h := newOpenAIImagesFailureHandler(t, accounts, upstream)
			c, rec := newOpenAIResponsesFailoverTestContext(t, nil)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(`{"model":"gpt-image-2.6-sunburst","prompt":"draw"}`))
			c.Request.Header.Set("Content-Type", "application/json")
			key, ok := middleware2.GetAPIKeyFromContext(c)
			require.True(t, ok)
			key.Group.AllowImageGeneration = true
			h.Images(c)
			require.Len(t, upstream.accountIDs, len(tc.replies))
			require.Equal(t, http.StatusTooManyRequests, rec.Code, rec.Body.String())
			proof := gjson.GetBytes(rec.Body.Bytes(), "error.metadata")
			if tc.proved {
				require.JSONEq(t, `{"kkai_image_outcome":"rejected","kkai_image_reason":"rate_limit"}`, proof.Raw)
			} else {
				require.False(t, proof.Exists(), rec.Body.String())
			}
		})
	}
}

func TestOpenAIGatewayHandlerImages_FailureMarkerRespectsPassthrough(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name          string
		status        int
		customMessage string
		definitive    bool
		wantCode      string
		wantMessage   string
	}{
		{name: "original_502", status: 502, definitive: true, wantCode: "image_provider_error", wantMessage: imageFailureContractMessage},
		{name: "custom_502", status: 502, customMessage: "Please try another image", definitive: true, wantCode: "image_provider_error", wantMessage: "Please try another image"},
		{name: "custom_message_is_sanitized", status: 502, customMessage: "Image failed; Authorization: Bearer secret-example", definitive: true, wantCode: "image_provider_error", wantMessage: "Image failed; [redacted authorization]"},
		{name: "mapped_503", status: 503, customMessage: "Image service unavailable", definitive: true, wantMessage: "Image service unavailable"},
		{name: "explicit_200", status: 200, customMessage: "Image service unavailable", definitive: true, wantMessage: "Image service unavailable"},
		{name: "no_source_proof", status: 502, customMessage: "Please try another image", wantMessage: "Please try another image"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rule := &model.ErrorPassthroughRule{
				ID: 1, Name: "image failure rule", Enabled: true, Priority: 1,
				ErrorCodes: []int{502}, MatchMode: model.MatchModeAny, Platforms: []string{model.PlatformOpenAI},
				PassthroughCode: tc.status == 502, ResponseCode: &tc.status,
				PassthroughBody: tc.customMessage == "",
			}
			if tc.customMessage != "" {
				rule.CustomMessage = &tc.customMessage
			}
			h := newBodyLimitPassthroughHandler(t, rule)
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/images/generations", nil)
			c.Set(service.OpsUpstreamErrorsKey, []*service.OpsUpstreamErrorEvent{{UpstreamStatusCode: 502}})
			h.handleFailoverExhausted(c, &service.UpstreamFailoverError{
				StatusCode: 502, ResponseBody: []byte(`{"error":{"type":"upstream_error","message":"raw reason must not override sanitized source"}}`),
				ImageOutcomeDefinitive: tc.definitive, ImageFailureMessage: imageFailureContractMessage,
			}, false)

			require.True(t, gjson.ValidBytes(rec.Body.Bytes()), rec.Body.String())
			assert.Equal(t, tc.status, rec.Code)
			assert.Equal(t, tc.wantCode, gjson.GetBytes(rec.Body.Bytes(), "error.code").String())
			assert.Equal(t, tc.wantMessage, gjson.GetBytes(rec.Body.Bytes(), "error.message").String())
			events := c.MustGet(service.OpsUpstreamErrorsKey).([]*service.OpsUpstreamErrorEvent)
			require.Len(t, events, 1)
			assert.Equal(t, "error_passthrough", events[0].FinalOutcome)
			assert.Equal(t, tc.status, events[0].FinalClientStatusCode)
		})
	}
}

func TestOpenAIGatewayHandlerImages_FailureMarkerAfterCommittedJSONWhitespace(t *testing.T) {
	gin.SetMode(gin.TestMode)
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/images/generations", nil)
	c.Header("Content-Type", "application/json")
	c.Writer.WriteHeader(http.StatusOK)
	_, err := c.Writer.WriteString(" \n")
	require.NoError(t, err)

	(&OpenAIGatewayHandler{}).handleFailoverExhausted(c, &service.UpstreamFailoverError{
		StatusCode:             http.StatusBadGateway,
		ResponseBody:           []byte(`{"error":{"type":"upstream_error","message":"` + imageFailureContractMessage + `"}}`),
		ImageOutcomeDefinitive: true, ImageFailureMessage: imageFailureContractMessage,
	}, false)

	assert.Equal(t, http.StatusOK, rec.Code, "JSON whitespace already committed the wire status")
	require.True(t, gjson.ValidBytes(rec.Body.Bytes()), "there must be exactly one final JSON document")
	assert.Equal(t, "image_provider_error", gjson.GetBytes(rec.Body.Bytes(), "error.code").String())
	assert.False(t, gjson.GetBytes(rec.Body.Bytes(), "error.metadata.kkai_image_retry_status").Exists())
	assert.Equal(t, imageFailureContractMessage, gjson.GetBytes(rec.Body.Bytes(), "error.message").String())
}

func TestOpenAIGatewayHandlerImages_MixedRouteNativeStreamStopMarker(t *testing.T) {
	accounts := []service.Account{
		{ID: 1, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true, Credentials: map[string]any{"api_key": "test", "base_url": "https://image.example/v1"}},
		{ID: 2, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true, Priority: 1, Credentials: map[string]any{"api_key": "test", "base_url": "http://kkai-chatgpt-web-image:8080/v2"}},
	}
	const preview = "event: image_generation.partial_image\ndata: " + `{"type":"image_generation.partial_image","b64_json":"AA=="}` + "\n\n"
	const failure = "event: error\ndata: " + `{"type":"error","error":{"type":"server_error","message":"upstream stream failed","metadata":{"kkai_image_outcome":"rejected"}}}` + "\n\n"
	upstream := &imageFailureSequenceUpstream{
		contentType: "text/event-stream",
		replies:     []imageFailureHTTPReply{{status: http.StatusOK, body: preview + failure}},
	}
	h := newOpenAIImagesFailureHandler(t, accounts, upstream)
	c, rec := newOpenAIResponsesFailoverTestContext(t, t.Context())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/images/generations", strings.NewReader(`{"model":"gpt-image-2.6-sunburst","prompt":"draw","stream":true}`))
	c.Request.Header.Set("Content-Type", "application/json")
	key, ok := middleware2.GetAPIKeyFromContext(c)
	require.True(t, ok)
	key.Group.AllowImageGeneration = true

	h.Images(c)

	require.Equal(t, []int64{1}, upstream.accountIDs)
	require.Equal(t, http.StatusOK, rec.Code)
	require.Empty(t, rec.Result().Header.Get("X-Sub2-Retry-Status"))
	payload, ok := strings.CutPrefix(rec.Body.String(), preview+"event: error\ndata: ")
	require.True(t, ok, rec.Body.String())
	payload = strings.TrimSpace(payload)
	require.True(t, gjson.Valid(payload))
	assert.Equal(t, "exhausted", gjson.Get(payload, "error.metadata.kkai_image_retry_status").Str)
	assert.False(t, gjson.Get(payload, "error.metadata.kkai_image_outcome").Exists())
}

func TestOpenAIGatewayHandlerImages_UnknownOutcomeRetainsSafeDiagnosticWithoutMarker(t *testing.T) {
	rec := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(rec)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/images/generations", nil)
	(&OpenAIGatewayHandler{}).handleFailoverExhausted(c, &service.UpstreamFailoverError{
		StatusCode:          http.StatusBadGateway,
		ImageFailureMessage: imageFailureContractMessage,
	}, false)
	assert.Equal(t, http.StatusBadGateway, rec.Code)
	assert.Equal(t, imageFailureContractMessage, gjson.GetBytes(rec.Body.Bytes(), "error.message").String())
	assert.Empty(t, gjson.GetBytes(rec.Body.Bytes(), "error.code").String())
}

func TestOpenAIGatewayHandlerImages_FailureMarkerDoesNotOverrideSpecializedErrors(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name        string
		failure     service.UpstreamFailoverError
		wantStatus  int
		wantCode    string
		wantMessage string
	}{
		{name: "balance", failure: service.UpstreamFailoverError{Reason: service.OpenAIImagesInsufficientBalanceReason}, wantStatus: http.StatusPaymentRequired, wantCode: service.OpenAIImagesInsufficientBalanceCode, wantMessage: service.OpenAIImagesInsufficientBalanceMessage},
		{name: "credential", failure: service.UpstreamFailoverError{Stage: service.GatewayFailureStageAccountAuth, Reason: service.GrokCredentialReasonRevoked}, wantStatus: http.StatusServiceUnavailable, wantMessage: service.GrokCredentialUnavailableClientMessage},
		{name: "capacity", failure: service.UpstreamFailoverError{RequestScopedTransient: true, ResponseBody: []byte(`{"error":{"code":"server_is_overloaded"}}`), ClientMessage: "Image provider is overloaded"}, wantStatus: http.StatusServiceUnavailable, wantMessage: "Image provider is overloaded"},
		{name: "body_limit", failure: *bodyLimitFailoverTestError(), wantStatus: http.StatusRequestEntityTooLarge, wantMessage: service.OpenAIRequestBodyTooLargeClientMessage},
	} {
		t.Run(tc.name, func(t *testing.T) {
			failure := tc.failure
			failure.ImageOutcomeDefinitive = true
			failure.ImageFailureMessage = imageFailureContractMessage
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/images/generations", nil)
			(&OpenAIGatewayHandler{}).handleFailoverExhausted(c, &failure, false)
			assert.Equal(t, tc.wantStatus, rec.Code)
			assert.Equal(t, tc.wantCode, gjson.GetBytes(rec.Body.Bytes(), "error.code").String())
			assert.Equal(t, tc.wantMessage, gjson.GetBytes(rec.Body.Bytes(), "error.message").String())
		})
	}

	t.Run("text_source_zero_value", func(t *testing.T) {
		rec := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(rec)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
		(&OpenAIGatewayHandler{}).handleFailoverExhausted(c, &service.UpstreamFailoverError{
			StatusCode:   http.StatusBadGateway,
			ResponseBody: []byte(`{"error":{"type":"upstream_error","message":"` + imageFailureContractMessage + `"}}`),
		}, false)
		assert.Equal(t, http.StatusBadGateway, rec.Code)
		assert.Empty(t, gjson.GetBytes(rec.Body.Bytes(), "error.code").String())
		assert.Equal(t, "Upstream service temporarily unavailable", gjson.GetBytes(rec.Body.Bytes(), "error.message").String())
	})
}

func TestPrivateImageProtocolNoReplayAcrossVersions(t *testing.T) {
	const serviceURL = "http://kkai-chatgpt-web-image:8080"
	const images = `{"created":1797120000,"data":[{"b64_json":"AA=="},{"b64_json":"AQ=="}]}`
	const partial = `,"summary":{"outcome":"partial","requested_images":4,"response_images":2,"reason":"result_timeout"}}`
	const invalidBusy = `{"error":{"param":null,"type":"invalid_request_error","code":"server_busy","message":"Image workers or eligible accounts are busy."},"summary":{"outcome":"failed","requested_images":4,"response_images":1,"reason":"server_busy"}}`

	for _, tc := range []struct {
		name      string
		reply     imageFailureHTTPReply
		wantImage bool
	}{
		{name: "lost response", reply: imageFailureHTTPReply{err: io.ErrUnexpectedEOF}},
		{name: "missing v2 route", reply: imageFailureHTTPReply{status: http.StatusNotFound, body: `{"detail":"Not Found"}`}},
		{name: "contradictory busy summary", reply: imageFailureHTTPReply{status: http.StatusTooManyRequests, body: invalidBusy}},
		{
			name: "partial deliverable", wantImage: true,
			reply: imageFailureHTTPReply{status: http.StatusOK, body: strings.TrimSuffix(images, "}") + partial},
		},
		{
			name: "summary count mismatch", wantImage: true,
			reply: imageFailureHTTPReply{status: http.StatusOK, body: strings.TrimSuffix(images, "}") +
				strings.Replace(partial, `"response_images":2`, `"response_images":1`, 1)},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			accounts := []service.Account{
				{
					ID: 1, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true, Priority: 0,
					Credentials: map[string]any{"api_key": "key", "base_url": serviceURL + "/v2/", "pool_mode": true, "pool_mode_retry_status_codes": []any{429, 502}},
				},
				{
					ID: 2, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true, Priority: 1,
					Credentials: map[string]any{"api_key": "key", "base_url": serviceURL + "/v1"},
				},
			}
			upstream := &imageFailureSequenceUpstream{
				replies: []imageFailureHTTPReply{tc.reply, {status: http.StatusOK, body: images}},
			}
			if tc.reply.status == http.StatusTooManyRequests {
				upstream.retryAfter = [][]string{{"0"}}
			}
			handler := newOpenAIImagesFailureHandler(t, accounts, upstream)
			ctx := t.Context()
			c, rec := newOpenAIResponsesFailoverTestContext(t, ctx)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/images/generations",
				strings.NewReader(`{"model":"gpt-image-2.6-sunburst","prompt":"draw","n":4}`)).WithContext(ctx)
			c.Request.Header.Set("Content-Type", "application/json")
			key, ok := middleware2.GetAPIKeyFromContext(c)
			require.True(t, ok)
			key.Group.AllowImageGeneration = true

			handler.Images(c)

			require.Equal(t, []int64{1}, upstream.accountIDs, "the gateway must dispatch exactly once")
			require.Equal(t, serviceURL+"/v2/images/generations", upstream.requests[0].URL.String())
			require.True(t, service.HTTPUpstreamRedirectsDisabled(upstream.requests[0].Context()))
			require.False(t, gjson.GetBytes(rec.Body.Bytes(), "summary").Exists())
			require.Empty(t, rec.Header().Get("Retry-After"))
			if tc.wantImage {
				require.Equal(t, http.StatusOK, rec.Code)
				require.JSONEq(t, images, rec.Body.String())
				require.Empty(t, rec.Header().Get("X-Sub2-Retry-Status"))
			} else {
				require.Equal(t, http.StatusBadGateway, rec.Code, rec.Body.String())
				require.Equal(t, "upstream_outcome_unknown", gjson.GetBytes(rec.Body.Bytes(), "error.code").Str)
				require.Equal(t, "exhausted", rec.Header().Get("X-Sub2-Retry-Status"))
			}
		})
	}
}

func TestPrivateImageProtocolRejectsRetiredRouteBeforeDispatch(t *testing.T) {
	accounts := []service.Account{
		{ID: 1, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true, Priority: 0,
			Credentials: map[string]any{"api_key": "test-key", "base_url": "http://kkai-chatgpt-web-image:8080/v1", "pool_mode": true}},
		{ID: 2, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Status: service.StatusActive, Schedulable: true, Priority: 1,
			Credentials: map[string]any{"api_key": "test-key", "base_url": "https://image.example/v1"}},
	}
	for _, path := range []string{"/v1/images/generations", "/v1/images/edits"} {
		t.Run(path, func(t *testing.T) {
			upstream := &imageFailureSequenceUpstream{}
			handler := newOpenAIImagesFailureHandler(t, accounts, upstream)
			c, rec := newOpenAIResponsesFailoverTestContext(t, t.Context())
			c.Request = nativeImageRequest(t, path, false).WithContext(t.Context())
			key, ok := middleware2.GetAPIKeyFromContext(c)
			require.True(t, ok)
			key.Group.AllowImageGeneration = true

			handler.Images(c)

			require.Empty(t, upstream.requests)
			require.Equal(t, http.StatusBadGateway, rec.Code, rec.Body.String())
			require.Equal(t, "image_provider_misconfigured", gjson.Get(rec.Body.String(), "error.code").Str)
			require.Equal(t, "exhausted", rec.Header().Get("X-Sub2-Retry-Status"))
		})
	}
}
