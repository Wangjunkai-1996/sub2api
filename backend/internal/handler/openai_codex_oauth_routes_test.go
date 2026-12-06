package handler

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type codexRouteSettings struct {
	contentModerationHandlerSettingRepo
	disabled atomic.Bool
	reads    atomic.Int32
}

func (s *codexRouteSettings) GetValue(ctx context.Context, key string) (string, error) {
	if key == service.SettingKeyOpenAIOAuthCodexUpstreamEnabled {
		s.reads.Add(1)
		if s.disabled.Load() {
			return "false", nil
		}
		return "", service.ErrSettingNotFound
	}
	return s.contentModerationHandlerSettingRepo.GetValue(ctx, key)
}

// The OAuth endpoint is fixed. Route its real WebSocket handshake only to the
// loopback server and reject every other destination in the test client.
type codexRouteLoopback struct {
	target    *url.URL
	transport http.RoundTripper
}

func (l codexRouteLoopback) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.URL.Host != "chatgpt.com" || req.URL.Path != "/backend-api/codex/responses" {
		return nil, fmt.Errorf("unexpected WS destination %s", req.URL.Redacted())
	}
	clone := req.Clone(req.Context())
	clone.URL.Scheme = l.target.Scheme
	clone.URL.Host = l.target.Host
	clone.Host = l.target.Host
	return l.transport.RoundTrip(clone)
}

type codexRouteHTTP struct {
	service.HTTPUpstream
	calls atomic.Int32
}

func (u *codexRouteHTTP) Do(_ *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	u.calls.Add(1)
	return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: " + `{"type":"response.completed","response":{"id":"resp_http","model":"gpt-5.1","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}}` + "\n\n"))}, nil
}

func TestCodexOAuthUpstreamPublicRoutes(t *testing.T) {
	var warmups, creates, backupBusiness atomic.Int32
	inlineHistory := make(chan string, 1)
	rejectedParents := make(chan string, 4)
	ws := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for {
			_, p, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			if kind := gjson.GetBytes(p, "type").String(); kind != "response.create" {
				t.Errorf("unexpected event %s", kind)
				return
			}
			if input := gjson.GetBytes(p, "input"); strings.Contains(input.Raw, "search history fixture") {
				select {
				case inlineHistory <- input.Raw:
				default:
					t.Error("received inline history twice for the same request")
				}
			}
			id := ""
			outputTokens := 1
			if generate := gjson.GetBytes(p, "generate"); generate.Exists() && !generate.Bool() {
				id = fmt.Sprintf("resp_prewarm_%d", warmups.Add(1))
				outputTokens = 0
			} else {
				id = fmt.Sprintf("resp_business_%d", creates.Add(1))
				isBackup := r.Header.Get("ChatGPT-Account-ID") == "backup"
				if isBackup {
					backupBusiness.Add(1)
				}
				input := gjson.GetBytes(p, "input").Raw
				if strings.Contains(input, "limited-follow-up") {
					rejectedParents <- gjson.GetBytes(p, "previous_response_id").String()
				}
				if !isBackup && strings.Contains(input, "limited-") {
					if strings.Contains(input, "limited-after-acceptance") {
						if err := conn.Write(r.Context(), coderws.MessageText, []byte(`{"type":"response.created","response":{"id":"resp_accepted","status":"in_progress"}}`)); err != nil {
							return
						}
					}
					_ = conn.Write(r.Context(), coderws.MessageText, []byte(`{"type":"error","error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"rate limit exceeded"}}`))
					return
				}
			}
			event := fmt.Sprintf(`{"type":"response.completed","response":{"id":%q,"model":"gpt-5.1","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":%d}}}`, id, outputTokens)
			if err := conn.Write(r.Context(), coderws.MessageText, []byte(event)); err != nil {
				return
			}
		}
	}))
	t.Cleanup(ws.Close)
	target, err := url.Parse(ws.URL)
	require.NoError(t, err)
	savedClient := http.DefaultClient
	http.DefaultClient = &http.Client{Transport: codexRouteLoopback{target: target, transport: ws.Client().Transport}}
	t.Cleanup(func() { http.DefaultClient = savedClient })

	rdb := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	settings := &codexRouteSettings{}
	httpUpstream := &codexRouteHTTP{}
	account := service.Account{ID: 91, Platform: service.PlatformOpenAI, Type: service.AccountTypeOAuth, Concurrency: 1, Status: service.StatusActive, Schedulable: true,
		Credentials: map[string]any{"access_token": "test-only", "chatgpt_account_id": "example"}, Extra: map[string]any{"openai_oauth_responses_websockets_v2_mode": service.OpenAIWSIngressModeOff}}
	_, router := continuationTestGatewayWithSettings(t, account, httpUpstream, rdb, settings)
	host := httptest.NewServer(router)
	t.Cleanup(host.Close)
	post := func(stream bool) string {
		t.Helper()
		resp, err := host.Client().Post(host.URL+"/v1/responses", "application/json", strings.NewReader(fmt.Sprintf(`{"model":"gpt-5.1","input":"hello","stream":%t}`, stream)))
		require.NoError(t, err)
		defer resp.Body.Close()
		p, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode, string(p))
		return string(p)
	}
	sse := post(true)
	require.Contains(t, sse, "event: response.completed\n")
	require.Contains(t, sse, "resp_business_1")
	require.NotContains(t, sse, "resp_prewarm")
	require.Equal(t, "resp_business_2", gjson.Get(post(false), "id").String())
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	client, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(host.URL, "http")+"/v1/responses", &coderws.DialOptions{HTTPClient: host.Client()})
	require.NoError(t, err)
	defer client.CloseNow()
	create := []byte(`{"type":"response.create","model":"gpt-5.1","input":"hello"}`)
	require.NoError(t, client.Write(ctx, coderws.MessageText, create))
	_, frame, err := client.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, "resp_business_3", gjson.GetBytes(frame, "response.id").String(), string(frame))
	require.Zero(t, httpUpstream.calls.Load())
	require.EqualValues(t, 3, creates.Load())
	require.EqualValues(t, 3, settings.reads.Load())

	settings.disabled.Store(true)
	require.NoError(t, client.Write(ctx, coderws.MessageText, create))
	_, _, err = client.Read(ctx)
	require.Equal(t, coderws.StatusTryAgainLater, coderws.CloseStatus(err), "%v", err)
	require.EqualValues(t, 4, settings.reads.Load())
	require.Equal(t, "resp_http", gjson.Get(post(false), "id").String())
	require.EqualValues(t, 1, httpUpstream.calls.Load())
	require.EqualValues(t, 3, creates.Load())
	require.EqualValues(t, 5, settings.reads.Load())

	// The legacy HTTP bridge must also re-evaluate the setting on an already
	// upgraded client. No second create may go to the legacy upstream.
	account.ID++
	account.Extra["openai_oauth_responses_websockets_v2_mode"] = service.OpenAIWSIngressModeHTTPBridge
	account.Priority = 1
	backup := account
	backup.ID++
	backup.Priority = 2
	backup.Credentials = map[string]any{"access_token": "backup-token", "chatgpt_account_id": "backup"}
	twoAccounts := &openAIWSFailoverHandlerAccountRepoStub{accounts: []service.Account{account, backup}}
	_, bridgeRouter := continuationTestGatewayWithAccounts(t, twoAccounts, httpUpstream, rdb, settings)
	bridgeHost := httptest.NewServer(bridgeRouter)
	t.Cleanup(bridgeHost.Close)
	bridgeURL := "ws" + strings.TrimPrefix(bridgeHost.URL, "http") + "/v1/responses"
	bridge, _, err := coderws.Dial(ctx, bridgeURL, &coderws.DialOptions{HTTPClient: bridgeHost.Client()})
	require.NoError(t, err)
	defer bridge.CloseNow()
	require.NoError(t, bridge.Write(ctx, coderws.MessageText, create))
	_, frame, err = bridge.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, "resp_http", gjson.GetBytes(frame, "response.id").String(), string(frame))
	settings.disabled.Store(false)
	require.NoError(t, bridge.Write(ctx, coderws.MessageText, create))
	_, _, err = bridge.Read(ctx)
	require.Equal(t, coderws.StatusTryAgainLater, coderws.CloseStatus(err), "%v", err)
	require.EqualValues(t, 2, httpUpstream.calls.Load())
	require.EqualValues(t, 3, creates.Load())
	resumed, _, err := coderws.Dial(ctx, bridgeURL, &coderws.DialOptions{HTTPClient: bridgeHost.Client()})
	require.NoError(t, err)
	defer resumed.CloseNow()
	require.NoError(t, resumed.Write(ctx, coderws.MessageText, create))
	_, frame, err = resumed.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, "resp_business_4", gjson.GetBytes(frame, "response.id").String(), string(frame))
	require.EqualValues(t, 8, settings.reads.Load())

	// A definitive rejection of turn two must not replay the completed first
	// create on the other schedulable account.
	require.NoError(t, resumed.Write(ctx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.1","previous_response_id":"resp_business_4","input":"limited-follow-up"}`)))
	_, frame, err = resumed.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, "error", gjson.GetBytes(frame, "type").String(), string(frame))
	require.EqualValues(t, http.StatusTooManyRequests, gjson.GetBytes(frame, "status").Int(), string(frame))
	_, _, err = resumed.Read(ctx)
	require.Equal(t, coderws.StatusTryAgainLater, coderws.CloseStatus(err), "%v", err)
	require.EqualValues(t, 5, creates.Load())
	require.Zero(t, backupBusiness.Load())
	require.Len(t, rejectedParents, 1)
	require.Equal(t, "resp_business_4", <-rejectedParents)

	for _, input := range []string{"limited-after-acceptance", "limited-before-acceptance"} {
		t.Run(input, func(t *testing.T) {
			cache := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
			t.Cleanup(func() { _ = cache.Close() })
			repo := &openAIWSFailoverHandlerAccountRepoStub{accounts: []service.Account{account, backup}}
			_, mux := continuationTestGatewayWithAccounts(t, repo, httpUpstream, cache, settings)
			server := httptest.NewServer(mux)
			t.Cleanup(server.Close)
			conn, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http")+"/v1/responses", &coderws.DialOptions{HTTPClient: server.Client()})
			require.NoError(t, err)
			defer conn.CloseNow()
			before, backupBefore := creates.Load(), backupBusiness.Load()
			payload := fmt.Sprintf(`{"type":"response.create","model":"gpt-5.1","tools":[{"type":"function","name":"echo","parameters":{"type":"object"}}],"input":%q}`, input)
			require.NoError(t, conn.Write(ctx, coderws.MessageText, []byte(payload)))
			_, response, err := conn.Read(ctx)
			require.NoError(t, err)
			if input == "limited-after-acceptance" {
				require.Equal(t, "upstream_execution_uncertain", gjson.GetBytes(response, "error.code").String(), string(response))
				require.EqualValues(t, 1, creates.Load()-before)
				require.EqualValues(t, 0, backupBusiness.Load()-backupBefore)
			} else {
				require.Equal(t, "response.completed", gjson.GetBytes(response, "type").String(), string(response))
				require.EqualValues(t, 2, creates.Load()-before)
				require.EqualValues(t, 1, backupBusiness.Load()-backupBefore)
			}
		})
	}
	t.Run("inline search history", func(t *testing.T) {
		const input = `[{"role":"user","content":"search history fixture"},
			{"type":"tool_search_call","id":"tsc_local","execution":"server","call_id":null,"status":"completed","arguments":{"paths":["crm"]}},
			{"type":"tool_search_output","id":"tso_local","execution":"server","status":"completed","tools":[]},
			{"type":"function_call","name":"lookup","arguments":"{}","call_id":"fc_123"},
			{"type":"function_call_output","call_id":"fc_123","output":"ok"},
			{"type":"function_call_output","name":"notifications","namespace":"slack","output":"new notification"}]`
		resp, err := host.Client().Post(host.URL+"/v1/responses", "application/json", strings.NewReader(`{"model":"gpt-5.1","input":`+input+`}`))
		require.NoError(t, err)
		defer resp.Body.Close()
		reply, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, resp.StatusCode, string(reply))
		checkForwarded := func() {
			t.Helper()
			require.Len(t, inlineHistory, 1)
			observed := gjson.Parse(<-inlineHistory)
			for _, index := range []string{"1", "2", "5"} {
				require.JSONEq(t, gjson.Get(input, index).Raw, observed.Get(index).Raw)
			}
		}
		checkForwarded()

		sock, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(host.URL, "http")+"/v1/responses", &coderws.DialOptions{HTTPClient: host.Client()})
		require.NoError(t, err)
		defer sock.CloseNow()
		require.NoError(t, sock.Write(ctx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.1","input":`+input+`}`)))
		_, frame, err := sock.Read(ctx)
		require.NoError(t, err)
		require.Equal(t, "response.completed", gjson.GetBytes(frame, "type").String(), string(frame))
		checkForwarded()
	})
}

// Real clients replay the items they received. Use two gateway instances with
// shared receipts to force a new upstream socket on the last turn.
func TestCodexOAuthResponsesToolResultAcrossInstances(t *testing.T) {
	const reasoning = `{"type":"reasoning","id":"rs_original","summary":[],"encrypted_content":"opaque"}`
	const callID = "call_provider_generated"
	const result = `{"type":"function_call_output","call_id":"call_provider_generated","output":"tool result"}`
	const tools = `"tools":[{"type":"function","name":"python","parameters":{"type":"object"}}]`
	const question = "Run the fixture"
	var business atomic.Int32
	var dials atomic.Int32
	writes := make(chan string, 3)
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		dials.Add(1)
		for {
			_, frame, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			id := "resp_warm"
			output := "[]"
			if gen := gjson.GetBytes(frame, "generate"); !gen.Exists() || gen.Bool() {
				n := business.Add(1)
				select {
				case writes <- string(frame):
				default:
					t.Error("unexpected extra business send")
					return
				}
				id = fmt.Sprintf("resp_tools_%d", n)
				if n == 1 {
					name := gjson.GetBytes(frame, "tools.0.name").String()
					call := fmt.Sprintf(`{"type":"function_call","id":"fc_item","call_id":%q,"name":%q,"arguments":"{}","status":"completed"}`, callID, name)
					output = "[" + reasoning + "," + call + "]"
					for i, item := range []string{reasoning, call} {
						event := fmt.Sprintf(`{"type":"response.output_item.done","output_index":%d,"item":%s}`, i, item)
						if conn.Write(r.Context(), coderws.MessageText, []byte(event)) != nil {
							return
						}
					}
				}
			}
			done := fmt.Sprintf(`{"type":"response.completed","response":{"id":%q,"model":"gpt-6.2-sol","status":"completed","output":%s,"usage":{"input_tokens":8,"output_tokens":2}}}`, id, output)
			if conn.Write(r.Context(), coderws.MessageText, []byte(done)) != nil {
				return
			}
		}
	}))
	t.Cleanup(up.Close)
	target, err := url.Parse(up.URL)
	require.NoError(t, err)
	saved := http.DefaultClient
	http.DefaultClient = &http.Client{Transport: codexRouteLoopback{target: target, transport: up.Client().Transport}}
	t.Cleanup(func() { http.DefaultClient = saved })
	cache := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = cache.Close() })
	account := service.Account{ID: 91, Platform: service.PlatformOpenAI, Type: service.AccountTypeOAuth, Concurrency: 1, Status: service.StatusActive, Schedulable: true, Credentials: map[string]any{"access_token": "test", "chatgpt_account_id": "example"}, Extra: map[string]any{"openai_oauth_responses_websockets_v2_mode": service.OpenAIWSIngressModeOff}}
	instance := func() *gin.Engine {
		t.Helper()
		_, router := continuationTestGatewayWithAccounts(t, &openAIWSUsageHandlerAccountRepoStub{account: account}, &codexRouteHTTP{}, cache, &codexRouteSettings{}, func(cfg *config.Config, _ *gin.Engine) { cfg.Gateway.NewAPIAttribution.DirectGroupIDs = []int64{42} })
		return router
	}
	post := func(router *gin.Engine, fields string) *httptest.ResponseRecorder {
		t.Helper()
		req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-6.2-sol",`+tools+","+fields+"}"))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("session_id", "test-tools-thread")
		out := httptest.NewRecorder()
		router.ServeHTTP(out, req)
		return out
	}
	first := instance()
	resp := post(first, fmt.Sprintf(`"input":%q`, question))
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	require.EqualValues(t, 1, business.Load())
	<-writes
	answer := gjson.ParseBytes(resp.Body.Bytes())
	require.Equal(t, "resp_tools_1", answer.Get("id").String())
	call := answer.Get("output.1")
	require.Equal(t, callID, call.Get("call_id").String())
	require.Equal(t, "python", call.Get("name").String())
	require.Equal(t, "rs_original", answer.Get("output.0.id").String())
	require.EqualValues(t, 2, answer.Get("usage.output_tokens").Int())
	parent := `"previous_response_id":"resp_tools_1",`
	resp = post(first, parent+`"input":[`+result+"]")
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	require.EqualValues(t, 2, business.Load())
	live := gjson.Parse(<-writes)
	require.Equal(t, "resp_tools_1", live.Get("previous_response_id").String())
	require.Equal(t, callID, live.Get("input.0.call_id").String())
	require.Len(t, live.Get("input").Array(), 1)
	require.EqualValues(t, 1, dials.Load())

	second := instance()
	history := fmt.Sprintf(`"input":[{"type":"message","role":"user","content":%q},%s,%s,%s]`, question, answer.Get("output.0").Raw, call.Raw, result)
	for _, bad := range []string{strings.Replace(history, "rs_original", "rs_other", 1), strings.Replace(history, "opaque", "edited", 1)} {
		rejected := post(second, parent+bad)
		require.Equal(t, http.StatusConflict, rejected.Code, rejected.Body.String())
		require.EqualValues(t, 2, business.Load())
	}
	resp = post(second, parent+history)
	require.Equal(t, http.StatusOK, resp.Code, resp.Body.String())
	require.EqualValues(t, 3, business.Load())
	cold := gjson.Parse(<-writes)
	require.False(t, cold.Get("previous_response_id").Exists())
	require.Len(t, cold.Get("input").Array(), 4)
	require.False(t, cold.Get("input.1.id").Exists())
	require.Equal(t, "opaque", cold.Get("input.1.encrypted_content").String())
	require.Equal(t, callID, cold.Get("input.2.call_id").String())
	require.Equal(t, callID, cold.Get("input.3.call_id").String())
	require.Equal(t, "resp_tools_3", gjson.GetBytes(resp.Body.Bytes(), "id").String())
}

// A shared relay can also select an ordinary API-key account for Responses.
func TestCodexOAuthSharedRelayAPIKeyContinuation(t *testing.T) {
	cache := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = cache.Close() })
	account := service.Account{ID: 83, Concurrency: 1, Status: service.StatusActive, Schedulable: true, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
		Credentials: map[string]any{"api_key": "test", "base_url": "https://api.example.test"}, Extra: map[string]any{"openai_passthrough": true}}
	releaseTerminal := make(chan struct{})
	var releaseOnce sync.Once
	endTurn := func() { releaseOnce.Do(func() { close(releaseTerminal) }) }
	wsUp := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		_, body, err := conn.Read(r.Context())
		if err != nil {
			return
		}
		if gjson.GetBytes(body, "input").String() == "fail" {
			_ = conn.Write(r.Context(), coderws.MessageText, []byte(`{"type":"response.failed","response":{"id":"resp_ws_failed","status":"failed","error":{"code":"invalid_request_error","message":"fixture"}}}`))
			return
		}
		if err := conn.Write(r.Context(), coderws.MessageText, []byte(`{"type":"response.created","response":{"id":"resp_ws_ok","status":"in_progress"}}`)); err != nil {
			return
		}
		select {
		case <-releaseTerminal:
		case <-r.Context().Done():
			return
		}
		_ = conn.Write(r.Context(), coderws.MessageText, []byte(`{"type":"response.completed","response":{"id":"resp_ws_ok","status":"completed","error":null,"output":[],"usage":{"input_tokens":2,"output_tokens":1}}}`))
	}))
	t.Cleanup(wsUp.Close)
	t.Cleanup(endTurn)
	account.Credentials["base_url"] = wsUp.URL
	account.Extra["openai_apikey_responses_websockets_v2_mode"] = service.OpenAIWSIngressModePassthrough
	account.Extra["openai_apikey_responses_websockets_v2_enabled"] = true
	upstream := &codexRouteHTTP{}
	const origin = "https://sub.example"
	settings := &codexRouteSettings{}
	instance := func() *gin.Engine {
		_, router := continuationTestGatewayWithAccounts(t, &openAIWSUsageHandlerAccountRepoStub{account: account}, upstream, cache, settings, func(cfg *config.Config, mux *gin.Engine) {
			cfg.Security.URLAllowlist.AllowInsecureHTTP = true
			cfg.Gateway.OpenAIWS.APIKeyEnabled = true
			mux.Use(func(c *gin.Context) {
				if c.Request.Method == http.MethodGet {
					ctx := context.WithValue(c.Request.Context(), ctxkey.NewAPIUserID, int64(53))
					c.Request = c.Request.WithContext(context.WithValue(ctx, ctxkey.NewAPIOrigin, origin))
				}
				c.Next()
			})
			cfg.Gateway.NewAPIAttribution.SharedRelays = []config.NewAPISharedRelay{{Namespace: "main", Origin: origin, UserID: 1, APIKeyIDs: []int64{101}}}
		})
		return router
	}
	post := func(router *gin.Engine, uid int64, body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		ctx := context.WithValue(req.Context(), ctxkey.NewAPIUserID, uid)
		req = req.WithContext(context.WithValue(ctx, ctxkey.NewAPIOrigin, origin))
		rec := httptest.NewRecorder()
		router.ServeHTTP(rec, req)
		return rec
	}
	first := post(instance(), 53, `{"model":"gpt-6.2-sol","input":"first"}`)
	require.Equal(t, http.StatusOK, first.Code, first.Body.String())
	id := gjson.GetBytes(first.Body.Bytes(), "id").String()
	require.NotEmpty(t, id)
	child := fmt.Sprintf(`{"model":"gpt-6.2-sol","previous_response_id":%q,"input":"continue"}`, id)
	next := instance()
	// Switching the OAuth transport off cannot disable ordinary API-key continuation.
	settings.disabled.Store(true)
	require.Equal(t, http.StatusBadRequest, post(next, 54, child).Code)
	require.EqualValues(t, 1, upstream.calls.Load())
	second := post(next, 53, child)
	require.Equal(t, http.StatusOK, second.Code, second.Body.String())
	require.EqualValues(t, 2, upstream.calls.Load())

	// WS passthrough must publish the same proof before the successful terminal
	// is visible. An in-progress or failed create grants no HTTP continuation.
	host := httptest.NewServer(instance())
	t.Cleanup(host.Close)
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	dial := func(input string) *coderws.Conn {
		conn, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(host.URL, "http")+"/v1/responses", nil)
		require.NoError(t, err)
		t.Cleanup(func() { _ = conn.CloseNow() })
		require.NoError(t, conn.Write(ctx, coderws.MessageText, []byte(fmt.Sprintf(`{"type":"response.create","model":"gpt-6.2-sol","input":%q}`, input))))
		return conn
	}
	childOf := func(id string) string {
		return fmt.Sprintf(`{"model":"gpt-6.2-sol","previous_response_id":%q,"input":"continue"}`, id)
	}
	conn := dial("start")
	_, frame, err := conn.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, "response.created", gjson.GetBytes(frame, "type").String())
	require.Equal(t, http.StatusBadRequest, post(next, 53, childOf("resp_ws_ok")).Code)
	endTurn()
	_, frame, err = conn.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, "response.completed", gjson.GetBytes(frame, "type").String())
	require.Equal(t, http.StatusBadRequest, post(next, 54, childOf("resp_ws_ok")).Code)
	wsChild := post(next, 53, childOf("resp_ws_ok"))
	require.Equal(t, http.StatusOK, wsChild.Code, wsChild.Body.String())
	failed := dial("fail")
	_, frame, err = failed.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, "response.failed", gjson.GetBytes(frame, "type").String())
	require.Equal(t, http.StatusBadRequest, post(next, 53, childOf("resp_ws_failed")).Code)
	require.EqualValues(t, 3, upstream.calls.Load())
}

func TestCodexOAuthSharedRelayRejectsUnprovenLegacyParent(t *testing.T) {
	ctx := context.Background()
	redisServer := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: redisServer.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	store := service.NewOpenAIWSStateStore(repository.NewGatewayCache(rdb))
	require.NoError(t, store.BindHTTPResponseOwner(ctx, 42, "resp_legacy", 1, 101, 30*time.Second))
	require.NoError(t, store.BindResponseAccount(ctx, 42, "resp_legacy", 83, time.Hour))

	account := service.Account{ID: 83, Concurrency: 1, Status: service.StatusActive, Schedulable: true,
		Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
		Credentials: map[string]any{"api_key": "test"}, Extra: map[string]any{"openai_passthrough": true}}
	upstream := &codexRouteHTTP{}
	settings := &codexRouteSettings{}
	const origin = "https://sub.example"
	instance := func() *gin.Engine {
		handler, router := continuationTestGatewayWithAccounts(t, &openAIWSUsageHandlerAccountRepoStub{account: account},
			upstream, rdb, settings, func(cfg *config.Config, _ *gin.Engine) {
				cfg.Gateway.NewAPIAttribution.SharedRelays = []config.NewAPISharedRelay{
					{Namespace: "main", Origin: origin, UserID: 1, APIKeyIDs: []int64{101}},
				}
			})
		router.POST("/v1/responses/compact", handler.Responses)
		return router
	}
	post := func(router *gin.Engine, path string, userID int64, previous string) *httptest.ResponseRecorder {
		body := fmt.Sprintf(`{"model":"gpt-6.2-sol","input":"fixture","previous_response_id":%q}`, previous)
		req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		if userID > 0 {
			ctx := context.WithValue(req.Context(), ctxkey.NewAPIUserID, userID)
			req = req.WithContext(context.WithValue(ctx, ctxkey.NewAPIOrigin, origin))
		}
		out := httptest.NewRecorder()
		router.ServeHTTP(out, req)
		return out
	}

	for _, disabled := range []bool{false, true} {
		settings.disabled.Store(disabled)
		gateway := instance()
		for _, path := range []string{"/v1/responses", "/v1/responses/compact"} {
			for _, id := range []int64{0, 53, 54} {
				rejected := post(gateway, path, id, "resp_legacy")
				require.Equal(t, http.StatusBadRequest, rejected.Code, rejected.Body.String())
				require.Contains(t, rejected.Body.String(), "previous_response_id is not available for this user")
			}
		}
	}
	require.Zero(t, upstream.calls.Load())
}
