package service

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type privateImageHTTPFixture struct {
	Version     int
	Route       string
	Scenario    string
	Stream      bool
	Requested   int
	Status      int
	ContentType string `json:"content_type"`
	Body        string
}

// Frozen public wire from chatgpt-web-image cb4829b. Keep it independent of the
// private input and the gateway serializer, including event boundaries and EOF.
const privateImageFixturePNG = "iVBORw0KGgoAAAANSUhEUgAAAAQAAAAECAIAAAAmkwkpAAAAEUlEQVR4nGP8z4AATEhsPBwAM9EBBzDn4UwAAAAASUVORK5CYII="

func publicImageFixtureBody(f privateImageHTTPFixture, count int) string {
	if !f.Stream {
		const item = `{"b64_json":"` + privateImageFixturePNG + `"}`
		return `{"created":1797120000,"data":[` + item + strings.Repeat(","+item, count-1) + `]}`
	}
	event := "image_generation.completed"
	if f.Route == "edit" {
		event = "image_edit.completed"
	}
	frame := "event: " + event + "\ndata: " + `{"type":"` + event +
		`","created_at":1797120000,"size":"4x4","output_format":"png","b64_json":"` + privateImageFixturePNG + `"}` + "\n\n"
	body := strings.Repeat(frame, count)
	if !strings.HasPrefix(f.Scenario, "truncated") {
		body += "data: [DONE]\n\n"
	}
	return body
}

func TestPrivateImageProtocolPythonContract(t *testing.T) {
	path, external := os.LookupEnv("CGIMG_HTTP_FIXTURES")
	if !external {
		path = "testdata/private_image_v2.json"
		t.Log("using frozen v2 input only; set CGIMG_HTTP_FIXTURES for live cross-repo contract checks")
	}
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var fixtures []privateImageHTTPFixture
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Contains(t, []int{16, 32}, len(fixtures))
	t.Logf("external=%t, fixtures=%d", external, len(fixtures))
	reference, err := base64.StdEncoding.DecodeString(privateImageFixturePNG)
	require.NoError(t, err)

	// Each version has two routes, each with three JSON and five SSE scenarios.
	seen := make(map[string]bool)
	for _, f := range fixtures {
		name := fmt.Sprintf("v%d/%s/%s/%t", f.Version, f.Route, f.Scenario, f.Stream)
		require.False(t, seen[name], "duplicate fixture %s", name)
		seen[name] = true
		require.True(t, f.Version == 2 || (len(fixtures) == 32 && f.Version == 1), name)
		require.Contains(t, []string{"generate", "edit"}, f.Route, name)
		require.Contains(t, []string{"complete", "capacity", "result_timeout", "truncated", "truncated_single"}, f.Scenario, name)
		truncated := strings.HasPrefix(f.Scenario, "truncated")
		require.True(t, !truncated || f.Stream, name)
		requested, count := 4, 2
		if f.Scenario == "complete" || f.Scenario == "truncated_single" {
			requested, count = 1, 1
		}
		require.Equal(t, requested, f.Requested, name)
		require.Equal(t, http.StatusOK, f.Status, name)
		want := publicImageFixtureBody(f, count)
		if f.Version == 1 {
			require.Equal(t, want, f.Body, name) // Legacy fixtures are historical public format references.
			continue
		}
		t.Run(name, func(t *testing.T) {
			var request bytes.Buffer
			endpoint, contentType := "generations", "application/json"
			const model = "gpt-image-2"
			if f.Route == "edit" {
				endpoint = "edits"
				form := multipart.NewWriter(&request)
				require.NoError(t, form.WriteField("model", model))
				require.NoError(t, form.WriteField("prompt", "synthetic"))
				require.NoError(t, form.WriteField("n", strconv.Itoa(f.Requested)))
				require.NoError(t, form.WriteField("stream", strconv.FormatBool(f.Stream)))
				file, err := form.CreateFormFile("image", "reference.png")
				require.NoError(t, err)
				_, err = file.Write(reference)
				require.NoError(t, err)
				require.NoError(t, form.Close())
				contentType = form.FormDataContentType()
			} else {
				fmt.Fprintf(&request, `{"model":%q,"prompt":"synthetic","n":%d,"stream":%t}`, model, f.Requested, f.Stream)
			}
			body := request.Bytes()
			c, rec := newOpenAIImagesTestContext(t, body)
			core, logs := observer.New(zap.InfoLevel)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/images/"+endpoint, bytes.NewReader(body))
			c.Request = c.Request.WithContext(logger.IntoContext(c.Request.Context(), zap.New(core)))
			c.Request.Header.Set("Content-Type", contentType)
			resp := &http.Response{StatusCode: f.Status, Header: http.Header{"Content-Type": {f.ContentType}},
				Body: io.NopCloser(strings.NewReader(f.Body))}
			upstream := &httpUpstreamRecorder{resp: resp}
			svc := newOpenAIImagesTestService(upstream)
			svc.cfg.Security.URLAllowlist.AllowInsecureHTTP = true
			account := newOpenAIImagesAPIKeyAccount()
			versionPath := fmt.Sprintf("/v%d", f.Version)
			account.Credentials["base_url"] = "http://kkai-chatgpt-web-image:8080" + versionPath

			parsed, err := svc.ParseOpenAIImagesRequest(c, body)
			require.NoError(t, err)
			var gotCount int
			var result *OpenAIForwardResult
			if f.Stream && f.Requested > 1 {
				// ForwardImages intentionally uses upstream JSON for multi-image requests.
				// Exercise the SSE parser directly with the actual multi-image wire.
				_, gotCount, _, _, err = svc.handlePrivateImageV2SSE(resp, c, time.Now(), parsed)
			} else {
				result, err = svc.ForwardImages(c.Request.Context(), c, account, body, parsed, "")
				require.Len(t, upstream.requests, 1)
				require.Equal(t, versionPath+"/images/"+endpoint, upstream.requests[0].URL.Path)
				require.NotNil(t, result)
				require.Equal(t, f.Stream, result.Stream)
				gotCount = result.ImageCount
			}
			if truncated {
				require.ErrorIs(t, err, errPrivateImageV2Protocol)
				require.NotContains(t, rec.Body.String(), "[DONE]")
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, count, gotCount)
			require.Equal(t, f.Status, rec.Code)
			if f.Stream {
				mediaType, _, err := mime.ParseMediaType(rec.Header().Get("Content-Type"))
				require.NoError(t, err)
				require.Equal(t, "text/event-stream", mediaType)
			} else {
				require.Equal(t, "application/json", rec.Header().Get("Content-Type"))
			}
			require.Equal(t, want, rec.Body.String())
			if f.Version == 2 && result != nil {
				t.Run("billing", func(t *testing.T) {
					checkPrivateImageBilling(t, result, count)
				})
			}
			summaries := logs.FilterMessage("openai.images.private_v2_summary").All()
			if f.Version == 2 && !truncated {
				require.Len(t, summaries, 1)
				fields := summaries[0].ContextMap()
				require.EqualValues(t, f.Requested, fields["requested_images"])
				require.EqualValues(t, count, fields["response_images"])
				if f.Scenario == "complete" {
					require.Equal(t, "complete", fields["outcome"])
					require.Empty(t, fields["reason"])
				} else {
					require.Equal(t, "partial", fields["outcome"])
					require.Equal(t, f.Scenario, fields["reason"])
				}
			} else {
				require.Empty(t, summaries)
			}
		})
	}
}
