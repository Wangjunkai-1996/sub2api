//go:build unit

package service

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestWSReconnectBridge(t *testing.T) {
	const metadata = `"client_metadata":{"turn_id":"second","x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"second\"}"},`
	const tool = `{"type":"function_call","name":"read","call_id":"call_1","arguments":"{}","status":"completed"}`
	const terminal = `{"type":"response.completed","response":{"id":"resp_B","status":"completed","output":[{"type":"message","role":"assistant","phase":"commentary","content":"reading"},` + tool + `],"usage":{"input_tokens":10,"output_tokens":2}}}`
	const result = `{"type":"function_call_output","call_id":"call_1","output":"ok"}`
	const follow = `{"type":"response.create","model":"gpt-5.1","store":false,"previous_response_id":"resp_B",` + metadata + `"input":[` + result + `]}`
	const final = `{"type":"response.completed","response":{"id":"resp_C","status":"completed","output":[],"usage":{"input_tokens":11,"output_tokens":3}}}`
	stream := func(event string) *http.Response {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: " + event + "\n\ndata: [DONE]\n\n"))}
	}
	for _, name := range []string{"after HTTP", "tool continuation", "lost after send", "failed terminal", "retry attempt", "unverified turn", "bridge off", "empty prewarm", "private", "old tool history", "no alternate"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			group := int64(7)
			a := openAISessionEgressAffinityTestAccount()
			a.Status = "disabled"
			b := openAILegacyNonBatchFailoverTestAccount(902, 43, group, 0)
			b.Extra = map[string]any{"openai_oauth_responses_websockets_v2_mode": OpenAIWSIngressModeHTTPBridge}
			b.Credentials = map[string]any{"access_token": "token", "chatgpt_account_id": "test"}
			if name == "no alternate" {
				b.Status = "disabled"
			}
			cache := &wsRouteTestCache{
				openAIWSSessionPreemptCacheStub: openAIWSSessionPreemptCacheStub{GatewayCache: &egressAffinityGatewayCache{}},
				route:                           OpenAIWSSessionRoute{AccountID: 901, RouteID: 42, Revision: "native/901:42/confirmed"},
			}
			if name == "after HTTP" {
				cache.route.Revision = "responses/901:42/confirmed/" + strings.Repeat("a", 64)
			}
			slots := &egressAffinityConcurrencyCache{accountEgressCacheStub: &accountEgressCacheStub{
				acquireFn: func(_ context.Context, req AccountEgressCacheAcquireRequest, _ int) (AccountEgressAcquireResult, error) {
					x := req.Config.Candidates[0]
					return AccountEgressAcquireResult{Status: AccountEgressStatusAcquired, LeaseID: req.LeaseID, BindingID: x.BindingID, RouteID: x.RouteID, IdentityID: x.IdentityID, ConfigVersion: req.Config.Version, AuthorityRevision: req.Config.AuthorityRevision, EffectiveCapacity: req.Config.EffectiveCapacity()}, nil
				},
			}}
			concurrency := NewConcurrencyService(slots)
			defer concurrency.accountEgressAllocator.Close()
			cfg := newWSFailLoudTestConfig()
			cfg.Gateway.OpenAIWS.NativeReconnectEnabled = true
			cfg.Gateway.OpenAIWS.HTTPBridgeEnabled = name != "bridge off"
			cfg.Gateway.OpenAIWS.ModeRouterV2Enabled = true
			httpPeer := &httpUpstreamSequenceRecorder{responses: []*http.Response{stream(terminal), stream(final)}}
			if name == "lost after send" {
				httpPeer.errs = []error{io.ErrUnexpectedEOF}
			}
			if name == "failed terminal" {
				httpPeer.responses[0] = stream(strings.Replace(terminal, `"status":"completed"`, `"status":"failed"`, 1))
			}
			svc := &OpenAIGatewayService{cfg: cfg, cache: cache, httpUpstream: httpPeer, openaiWSResolver: NewOpenAIWSProtocolResolver(cfg),
				toolCorrector: NewCodexToolCorrector(), concurrencyService: concurrency, settingService: NewSettingService(accountEgressSettingRepoStub{value: string(AccountEgressPoolRolloutEnforce)}, nil),
				accountRepo: stubOpenAIAccountRepo{accounts: []Account{*a, *b}}}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("GET", "/v1/responses", nil)
			c.Request.Header.Set("thread-id", "thread1")
			c.Request.Header.Set(openAIWSTurnStateHeader, "state-from-A")
			c.Set("api_key", &APIKey{ID: 15, GroupID: &group})
			full := strings.Replace(wsResumeFull, `"input":[`, metadata+`"input":[`+wsReconnectDeclaration+",", 1)
			switch name {
			case "unverified turn":
				full = wsResumeFull
			case "empty prewarm":
				full = `{"type":"response.create","model":"gpt-5.1","store":false,"generate":false,"input":[]}`
			case "private":
				full = strings.Replace(full, `"input":[`, `"input":[{"type":"reasoning","encrypted_content":"private"},`, 1)
			case "old tool history":
				full = strings.Replace(full, `{"role":"assistant"`, tool+","+result+`,{"role":"assistant"`, 1)
			}
			prepared, err := svc.WithOpenAIWSReconnectRoute(ctx, c, []byte(full))
			require.NoError(t, err)
			selected, _, err := svc.SelectAccountWithSchedulerForCapability(prepared, &group, "", "shared", "gpt-5.1", nil, OpenAIUpstreamTransportResponsesWebsocketV2Ingress, OpenAIEndpointCapabilityChatCompletions, false, false, true, PlatformOpenAI)
			switch name {
			case "after HTTP", "tool continuation", "lost after send", "failed terminal", "retry attempt":
				require.NoError(t, err)
			default:
				require.Nil(t, selected)
				require.Zero(t, httpPeer.callCount)
				require.Equal(t, "901:42", cache.route.bindingID())
				return
			}
			require.NotNil(t, selected)
			require.True(t, selected.Acquired)
			defer selected.ReleaseFunc()
			require.Equal(t, "902:43", selected.Account.SelectedEgress.BindingID)
			var charges []OpenAIUsage
			hooks := &OpenAIWSIngressHooks{RetryAttempt: name == "retry attempt", AfterTurn: func(_ int, f *OpenAIForwardResult, _ error) {
				if f != nil {
					charges = append(charges, f.Usage)
				}
			}}
			done := make(chan error, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, e := coderws.Accept(w, r, nil)
				if e == nil {
					defer conn.CloseNow()
					e = svc.ProxyResponsesWebSocketFromClient(prepared, c, conn, selected.Account, "token", []byte(full), hooks)
				}
				done <- e
			}))
			defer server.Close()
			client, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
			require.NoError(t, err)
			defer client.CloseNow()
			successful := name == "tool continuation" || name == "after HTTP"
			if successful {
				_, msg, e := client.Read(ctx)
				require.NoError(t, e)
				require.Equal(t, "resp_B", gjson.GetBytes(msg, "response.id").Str)
				require.NoError(t, client.Write(ctx, coderws.MessageText, []byte(follow)))
				_, msg, e = client.Read(ctx)
				require.NoError(t, e)
				require.Equal(t, "resp_C", gjson.GetBytes(msg, "response.id").Str)
				_ = client.CloseNow()
			}
			select {
			case err = <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.Empty(t, cache.owners)
			if !successful {
				var failover *UpstreamFailoverError
				require.False(t, errors.As(err, &failover))
				var refusal *OpenAIWSClientCloseError
				require.ErrorAs(t, err, &refusal)
				require.Zero(t, refusal.NotSentTurn)
				require.Equal(t, "901:42", cache.route.bindingID())
				if name == "retry attempt" {
					require.Zero(t, httpPeer.callCount)
					require.True(t, cache.route.confirmed())
				} else {
					require.Equal(t, 1, httpPeer.callCount)
					require.True(t, strings.HasPrefix(cache.route.Revision, "unconfirmed/902:43/"))
					_, err = svc.WithOpenAIWSReconnectRoute(ctx, c, []byte(full))
					require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				}
				return
			}
			require.NoError(t, err)
			require.Equal(t, 2, httpPeer.callCount)
			require.Empty(t, httpPeer.reqs[0].Header.Get(openAIWSTurnStateHeader))
			require.JSONEq(t, gjson.Get(strings.Replace(full, wsReconnectLabel, "", 1), "input").Raw, gjson.GetBytes(httpPeer.bodies[0], "input").Raw)
			require.False(t, gjson.GetBytes(httpPeer.bodies[1], "previous_response_id").Exists())
			require.Equal(t, 2, strings.Count(string(httpPeer.bodies[1]), "call_1"))
			require.Equal(t, 1, strings.Count(string(httpPeer.bodies[1]), `"content":"reading"`))
			require.Equal(t, 1, strings.Count(string(httpPeer.bodies[1]), `"content":"next"`))
			require.Equal(t, []OpenAIUsage{{InputTokens: 10, OutputTokens: 2}, {InputTokens: 11, OutputTokens: 3}}, charges)
			require.Equal(t, "902:43", cache.route.bindingID())
			require.False(t, cache.route.confirmed(), "HTTP must not mint native WS evidence")
		})
	}
}
