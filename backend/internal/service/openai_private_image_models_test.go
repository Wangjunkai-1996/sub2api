package service

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestPrivateImageProtocolModelsURLAndCache(t *testing.T) {
	const baseURL = "http://kkai-chatgpt-web-image:8080"
	const catalogBody = `{"object":"list","data":[{"id":"gpt-image-2","object":"model","created":0,"owned_by":"openai"}]}`
	ctx := context.Background()

	var paths []string
	upstream := &codexModelsHTTPUpstreamStub{do: func(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
		assert.Equal(t, http.MethodGet, req.Method)
		assert.Equal(t, "kkai-chatgpt-web-image:8080", req.URL.Host)
		assert.Equal(t, "Bearer sk-upstream", req.Header.Get("Authorization"))
		paths = append(paths, req.URL.Path)
		return ordinaryModelsUpstreamResponse(catalogBody), nil
	}}
	gateway := newCodexModelsAPIKeyTestService(upstream)
	gateway.cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	admin := &AccountTestService{cfg: gateway.cfg, httpUpstream: upstream, openaiGatewayService: gateway}
	account := newCodexModelsAPIKeyTestAccount(baseURL + "/v1")

	_, err := gateway.FetchOpenAIModelsList(ctx, account)
	require.ErrorContains(t, err, errPrivateImageBaseURL.Error())
	_, err = admin.SyncUpstreamModelCatalog(ctx, account)
	require.ErrorContains(t, err, errPrivateImageBaseURL.Error())
	require.Empty(t, paths)

	account.Credentials["base_url"] = baseURL + "/v2/"
	v2, err := gateway.FetchOpenAIModelsList(ctx, account)
	require.NoError(t, err)
	require.JSONEq(t, catalogBody, string(v2.Body))
	require.Equal(t, []string{"/v2/models"}, paths)

	account.Credentials["base_url"] = baseURL + "/v2"
	cached, err := gateway.FetchOpenAIModelsList(ctx, account)
	require.NoError(t, err)
	require.Equal(t, v2.Body, cached.Body)
	require.Len(t, paths, 1)

	picker, err := admin.FetchOpenAIAccountModels(ctx, account)
	require.NoError(t, err)
	require.Len(t, picker, 1)
	require.Equal(t, "gpt-image-2", picker[0].ID)
	require.Len(t, paths, 1)

	previewAccount := newCodexModelsAPIKeyTestAccount(baseURL + "/v2/")
	previewAccount.ID = 0
	preview, err := admin.SyncUpstreamModelCatalog(ctx, previewAccount)
	require.NoError(t, err)
	require.Equal(t, []string{"gpt-image-2"}, preview.Models)
	synced, err := admin.SyncUpstreamModelCatalog(ctx, account)
	require.NoError(t, err)
	require.Equal(t, preview.Models, synced.Models)
	require.Equal(t, []string{"/v2/models", "/v2/models", "/v2/models"}, paths)

	account.Credentials["base_url"] = baseURL + "/v1"
	_, err = gateway.FetchOpenAIModelsList(ctx, account)
	require.ErrorContains(t, err, errPrivateImageBaseURL.Error())
	require.Len(t, paths, 3)
}
