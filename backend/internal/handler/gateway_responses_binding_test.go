//go:build unit

package handler

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

const poolResponsesTool = `{"type":"function_call","call_id":"old","name":"edit","arguments":"{}"}`

type poolResponsesPeer struct {
	service.HTTPUpstream
	calls  []int64
	server *miniredis.Miniredis
}

func (p *poolResponsesPeer) Do(req *http.Request, _ string, id int64, _ int) (*http.Response, error) {
	p.calls = append(p.calls, id)
	binding, ok := service.HTTPUpstreamEgressFromContext(req.Context())
	if !ok || id != 901 || binding.BindingID != "901:42" {
		return nil, errors.New("missing original binding")
	}
	leases, owners := 0, 0
	for _, key := range p.server.Keys() {
		if strings.Contains(key, ":lease:") {
			leases++
		}
		if strings.HasPrefix(key, "openai_responses_session_window:") {
			owners++
		}
	}
	if leases != 1 || owners != 1 {
		return nil, errors.New("expected one live egress lease and one writer")
	}
	body := `data: {"type":"response.completed","response":{"id":"resp_recovered","model":"gpt-5.1","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":2}}}`
	if len(p.calls) == 1 {
		body = `data: {"type":"response.output_item.done","item":` + poolResponsesTool + `}` + "\n\n" + `data: {"type":"response.completed","response":{"id":"resp_tool","model":"gpt-5.1","status":"completed","output":[` + poolResponsesTool + `],"usage":{"input_tokens":1,"output_tokens":1}}}`
	}
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(body + "\n\n"))}, nil
}

// A real tool response commits a route through the dedicated entry point.
// Then change only the platform ownership and replay via generic Responses.
func TestGatewayPoolResponsesKeepsConfirmedBinding(t *testing.T) {
	server := miniredis.RunT(t)
	cache := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = cache.Close() })
	peer := &poolResponsesPeer{server: server}
	repo := responsesAccounts("")
	repo.accounts = repo.accounts[:1]
	a := &repo.accounts[0]
	a.GroupIDs = []int64{41011}
	a.Credentials["model_mapping"] = map[string]any{"gpt-5.1": "gpt-5.1"}
	foreign := poolAnthropicAccount(905, 41011, 0)
	foreign.Credentials["model_mapping"] = map[string]any{"gpt-5.1": "claude-sonnet-4-5"}
	h := newCompositePoolMessagesHarness(t, []*service.Account{foreign, a})
	oh, _ := continuationGatewayWithRepo(t, repo, peer, cache, true)
	h.handler.openAIHandler = oh
	h.handler.openAIGatewayService = oh.gatewayService
	h.gwUpstream.respond = func(compositePoolUpstreamCall, int) *http.Response { return anthropicMessagesSSEStreamResponse() }
	invoke := func(body, thread, platform string) *httptest.ResponseRecorder {
		t.Helper()
		c, rec := h.newRequest(t, "/v1/responses", body)
		ctx := context.WithValue(c.Request.Context(), ctxkey.NewAPIUserID, int64(1))
		ctx = context.WithValue(ctx, ctxkey.NewAPITokenID, int64(2))
		ctx = context.WithValue(ctx, ctxkey.NewAPIOrigin, "gateway")
		// Each new route resolver sees a fresh catalog. Claim strength and
		// candidate platforms are computed by the production ownership code.
		resolver := service.NewCompositeRouteResolver(nil)
		catalog := repo
		catalog.accounts = nil
		for _, candidate := range []*service.Account{a, foreign} {
			if platform == "" || candidate.Platform == platform {
				catalog.accounts = append(catalog.accounts, *candidate)
			}
		}
		service.NewGatewayService(catalog, nil, nil, nil, nil, nil, nil, nil, h.handler.cfg,
			nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, resolver, nil, nil)
		d, err := resolver.Resolve(ctx, h.group.ID, "gpt-5.1", service.CompositeRouteEndpointResponses)
		require.NoError(t, err)
		require.True(t, d.Matched)
		require.Equal(t, platform, d.TargetPlatform)
		require.Equal(t, service.CompositeClaimExplicit, d.RequiredClaimStrength)
		ctx = service.WithCompositeRouteDecision(ctx, d)
		require.Equal(t, platform == "", service.GenericCompositePoolActive(ctx))
		c.Request = c.Request.WithContext(ctx)
		c.Request.Header.Set("thread-id", thread)
		if platform == service.PlatformOpenAI {
			oh.Responses(c)
		} else {
			h.handler.Responses(c)
		}
		for _, key := range server.Keys() {
			require.NotContains(t, key, "openai_responses_session_window:")
			require.NotContains(t, key, ":lease:")
		}
		return rec
	}
	first := invoke(responsesTurn, "thread", service.PlatformOpenAI)
	require.Contains(t, first.Body.String(), "resp_tool")
	resume := strings.Replace(responsesTurn, `"question"}]`, `"question"},`+poolResponsesTool+`,{"type":"function_call_output","call_id":"old","output":"saved"}]`, 1)
	removed := invoke(resume, "thread", service.PlatformAnthropic)
	require.Equal(t, http.StatusConflict, removed.Code, removed.Body.String())
	require.Empty(t, h.gwUpstream.snapshot())
	require.Equal(t, []int64{901}, peer.calls)
	// A temporary shared cooldown must survive the generic Responses
	// entry with the same retry contract as the dedicated endpoint.
	now := time.Now()
	server.SetTime(now)
	recovery := repository.NewConcurrencyCache(cache, 15, 120).(service.OpenAI429RecoveryCache)
	lease, err := recovery.AcquireOpenAI429Attempt(t.Context(), a.ID, "", "fixture", 30*time.Second)
	require.NoError(t, err)
	require.True(t, lease.Allowed)
	ok, err := recovery.FailOpenAI429Attempt(t.Context(), a.ID, "", lease.Generation, "fixture", "next", 20*time.Second)
	require.NoError(t, err)
	require.True(t, ok)
	limited := invoke(resume, "thread", "")
	require.Equal(t, http.StatusTooManyRequests, limited.Code, limited.Body.String())
	require.Contains(t, limited.Body.String(), `"type":"rate_limit_error"`)
	require.Contains(t, limited.Body.String(), `"code":"account_pool_rate_limited"`)
	require.NotEmpty(t, limited.Header().Get("Retry-After"))
	require.Empty(t, h.gwUpstream.snapshot())
	require.Equal(t, []int64{901}, peer.calls)
	server.SetTime(now.Add(21 * time.Second))
	recovered := invoke(resume, "thread", "")
	require.Contains(t, recovered.Body.String(), "resp_recovered")
	require.Equal(t, []int64{901, 901}, peer.calls)
	require.Empty(t, h.gwUpstream.snapshot())
	ordinary := invoke(responsesTurn, "other", "")
	require.Equal(t, http.StatusOK, ordinary.Code, ordinary.Body.String())
	require.Len(t, h.gwUpstream.snapshot(), 1)
	require.EqualValues(t, 905, h.gwUpstream.snapshot()[0].AccountID)
	require.Equal(t, []int64{901, 901}, peer.calls)
}
