package service

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestPrivateImageHTTPReportsOnlyFixedLabels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var stats privateImageHTTPStats
		core, initial := observer.New(zap.InfoLevel)
		current := zap.New(core)
		stop := stats.start(func() *zap.Logger { return current })
		synctest.Wait()
		// Runtime log configuration replaces the global logger after startup.
		core, logs := observer.New(zap.InfoLevel)
		current = zap.New(core)
		const host = "http://kkai-chatgpt-web-image:8080"
		req := httptest.NewRequest("POST", host+"/v1/images/edits?name=sensitive", strings.NewReader("sensitive"))
		req.Header.Set("X-Test", "sensitive")
		finish := stats.begin(req, "forward")
		time.Sleep(time.Minute)
		synctest.Wait()
		finish(&http.Response{StatusCode: 404}, nil)
		stats.begin(httptest.NewRequest("GET", host+"/v1/sensitive", nil), "catalog")(nil, errors.New("sensitive"))
		stats.begin(httptest.NewRequest("GET", "http://other.example/v1/models", nil), "catalog")(&http.Response{StatusCode: 200}, nil)
		time.Sleep(time.Minute)
		synctest.Wait()
		stop()

		entries := initial.FilterMessage("openai.images.private_http").All()
		require.Len(t, entries, 1)
		entries = append(entries, logs.FilterMessage("openai.images.private_http").All()...)
		require.Len(t, entries, 4)
		for i, entry := range entries {
			fields := entry.ContextMap()
			require.Len(t, fields, 4)
			require.EqualValues(t, i+1, fields["sequence"])
			require.Equal(t, entries[0].ContextMap()["started_ms"], fields["started_ms"])
			require.Contains(t, fields, "snapshot_ms")
			encoded, err := json.Marshal(fields)
			require.NoError(t, err)
			require.NotContains(t, string(encoded), "sensitive")
			want := map[string]uint64{}
			if i > 0 {
				want["forward.v1.edit.attempt"] = 1
			}
			if i > 1 {
				want["forward.v1.edit.404"] = 1
				want["catalog.v1.other.attempt"] = 1
				want["catalog.v1.other.send_error"] = 1
			}
			require.Equal(t, want, fields["totals"])
		}
	})
}

func TestPrivateImageHTTPCountsActualCalls(t *testing.T) {
	const base = "http://kkai-chatgpt-web-image:8080"
	const models = `{"object":"list","data":[{"id":"gpt-image-2","object":"model","created":0,"owned_by":"openai"}]}`
	ctx := context.Background()
	before := privateImageHTTP.snapshot()
	upstream := &httpUpstreamRecorder{responses: []*http.Response{
		ordinaryModelsUpstreamResponse(models), ordinaryModelsUpstreamResponse(models),
	}}
	gateway := newCodexModelsAPIKeyTestService(upstream)
	gateway.cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	admin := &AccountTestService{cfg: gateway.cfg, httpUpstream: upstream, openaiGatewayService: gateway}
	account := newCodexModelsAPIKeyTestAccount(base + "/v2/")
	for range 2 {
		_, err := gateway.FetchOpenAIModelsList(ctx, account)
		require.NoError(t, err)
	}
	_, err := admin.SyncUpstreamModelCatalog(ctx, account)
	require.NoError(t, err)
	require.Len(t, upstream.requests, 2)

	upstream.err = errors.New("synthetic transport failure")
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("POST", "/test", nil)
	require.Error(t, admin.testOpenAIImageAPIKey(c, ctx, account, "gpt-image-2", "synthetic"))
	require.Len(t, upstream.requests, 3)

	body := []byte(`{"model":"gpt-image-2","prompt":"synthetic"}`)
	c, _ = newOpenAIImagesTestContext(t, body)
	gateway = newOpenAIImagesTestService(upstream)
	gateway.cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	account = newCodexModelsAPIKeyTestAccount(base + "/v1")
	parsed, err := gateway.ParseOpenAIImagesRequest(c, body)
	require.NoError(t, err)
	_, err = gateway.ForwardImages(ctx, c, account, body, parsed, "")
	require.Error(t, err)
	require.Len(t, upstream.requests, 4)

	delta := privateImageHTTP.snapshot()
	for key, n := range before {
		delta[key] -= n
		if delta[key] == 0 {
			delete(delta, key)
		}
	}
	require.Equal(t, map[string]uint64{
		"catalog.v2.models.attempt": 1, "catalog.v2.models.2xx": 1,
		"sync.v2.models.attempt": 1, "sync.v2.models.2xx": 1,
		"self_test.v2.generate.attempt": 1, "self_test.v2.generate.send_error": 1,
		"forward.v1.generate.attempt": 1, "forward.v1.generate.send_error": 1,
	}, delta)
}

func TestPrivateImageHTTPSixPaths(t *testing.T) {
	var stats privateImageHTTPStats
	want := map[string]uint64{}
	for _, version := range []string{"v1", "v2"} {
		for path, operation := range map[string]string{
			"models": "models", "images/generations": "generate", "images/edits": "edit",
		} {
			method := http.MethodPost
			if operation == "models" {
				method = http.MethodGet
			}
			req := httptest.NewRequest(method, "http://kkai-chatgpt-web-image:8080/"+version+"/"+path+"/", nil)
			prefix := "forward." + version + "." + operation + "."
			stats.begin(req, "forward")(&http.Response{StatusCode: 503}, nil)
			want[prefix+"attempt"], want[prefix+"5xx"] = 1, 1
		}
	}
	require.Equal(t, want, stats.snapshot())
}
