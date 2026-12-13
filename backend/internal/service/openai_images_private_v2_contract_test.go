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
	"github.com/tidwall/gjson"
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

func TestPrivateImageProtocolPythonContract(t *testing.T) {
	path := os.Getenv("CGIMG_HTTP_FIXTURES")
	if path == "" {
		t.Skip("set CGIMG_HTTP_FIXTURES to the fixture export from chatgpt-web-image")
	}
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var fixtures []privateImageHTTPFixture
	require.NoError(t, json.Unmarshal(data, &fixtures))
	require.Len(t, fixtures, 32)

	key := func(f privateImageHTTPFixture) string { return fmt.Sprintf("%s/%s/%t", f.Route, f.Scenario, f.Stream) }
	baseline := make(map[string]privateImageHTTPFixture)
	var reference []byte
	for _, f := range fixtures {
		if f.Version == 1 {
			baseline[key(f)] = f
			if !f.Stream {
				reference, err = base64.StdEncoding.DecodeString(gjson.Get(f.Body, "data.0.b64_json").Str)
				require.NoError(t, err)
			}
		}
	}
	require.Len(t, baseline, 16)
	require.NotEmpty(t, reference)

	for _, f := range fixtures {
		if f.Version == 1 && f.Stream {
			continue // The legacy private gateway accepts JSON. Its SSE wire is the public shape reference.
		}
		t.Run(fmt.Sprintf("v%d/%s", f.Version, key(f)), func(t *testing.T) {
			want, ok := baseline[key(f)]
			require.True(t, ok)
			count := 1
			if f.Requested == 4 {
				count = 2
			}
			truncated := strings.HasPrefix(f.Scenario, "truncated")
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
			if f.Stream && f.Requested > 1 {
				// ForwardImages intentionally uses upstream JSON for multi-image requests.
				// Exercise the SSE parser directly with the actual multi-image wire.
				_, gotCount, _, _, err = svc.handlePrivateImageV2SSE(resp, c, time.Now(), parsed)
			} else {
				result, forwardErr := svc.ForwardImages(c.Request.Context(), c, account, body, parsed, "")
				err = forwardErr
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
				require.Equal(t, want.ContentType, rec.Header().Get("Content-Type"))
			}
			require.Equal(t, want.Body, rec.Body.String())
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
