//go:build unit

package handler

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

type responsesAdmissionCache struct {
	service.GatewayCache
	service.OpenAIWSSessionRouteCache
	read int
	err  error
}

func (c *responsesAdmissionCache) ReadOpenAIWSSessionRoute(context.Context, int64, service.OpenAIWSSessionRouteKeys) (service.OpenAIWSSessionRoute, error) {
	c.read++
	return service.OpenAIWSSessionRoute{Owner: "busy"}, c.err
}

func TestResponsesRouteAdmission(t *testing.T) {
	const body = `{"model":"gpt-5.1","stream":true,"store":false,"input":[{"role":"user","content":"question"}],"client_metadata":{"x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"step\"}"}}`
	for _, entry := range []string{"openai", "pool"} {
		for _, tc := range []struct {
			name string
			err  error
			want int
		}{{"occupied", nil, 409}, {"storage", errors.New("unavailable"), 503}} {
			t.Run(entry+"/"+tc.name, func(t *testing.T) {
				cfg := &config.Config{RunMode: config.RunModeSimple}
				cfg.Gateway.OpenAIWS.NativeReconnectEnabled = true
				cache := &responsesAdmissionCache{err: tc.err}
				svc := service.NewOpenAIGatewayService(nil, nil, nil, nil, nil, nil, cache, cfg, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
				var c *gin.Context
				var recorder *httptest.ResponseRecorder
				var serve func(*gin.Context)
				if entry == "openai" {
					h := newOpenAIResponsesFailoverTestHandler(t, nil)
					h.gatewayService = svc
					c, recorder = newOpenAIResponsesFailoverTestContext(t, t.Context())
					c.Request = httptest.NewRequest("POST", "/v1/responses", strings.NewReader(body))
					serve = h.Responses
				} else {
					h := newCompositePoolMessagesHarness(t, nil)
					h.handler.openAIGatewayService = svc
					c, recorder = h.newRequest(t, "/v1/responses", body, service.PlatformAnthropic, service.PlatformOpenAI)
					serve = h.handler.Responses
				}
				ctx := context.WithValue(c.Request.Context(), ctxkey.NewAPIUserID, int64(1))
				ctx = context.WithValue(ctx, ctxkey.NewAPITokenID, int64(2))
				ctx = context.WithValue(ctx, ctxkey.NewAPIOrigin, "gateway")
				c.Request = c.Request.WithContext(ctx)
				c.Request.Header.Set("thread-id", "thread")
				serve(c)
				t.Logf("handoff_measured entry=%s read=%d status=%d", entry, cache.read, recorder.Code)
				require.Equal(t, 1, cache.read)
				require.Equal(t, tc.want, recorder.Code)
			})
		}
	}
}

type responsesRetryPeer struct {
	service.HTTPUpstream
	mu              sync.Mutex
	bodies          []string
	started, resume chan struct{}
	scenario        string
	calls           []int64
	owners          []string
	server          *miniredis.Miniredis
}

func (p *responsesRetryPeer) owner() string {
	for _, key := range p.server.Keys() {
		if strings.HasPrefix(key, "openai_responses_session_window:") {
			value, _ := p.server.Get(key)
			return value
		}
	}
	return ""
}

func (p *responsesRetryPeer) Do(req *http.Request, _ string, id int64, _ int) (*http.Response, error) {
	raw, err := io.ReadAll(req.Body)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	p.bodies = append(p.bodies, string(raw))
	p.calls = append(p.calls, id)
	p.owners = append(p.owners, p.owner())
	n := len(p.calls)
	p.mu.Unlock()
	if _, ok := service.HTTPUpstreamEgressFromContext(req.Context()); !ok && !strings.HasPrefix(p.scenario, "api") {
		return nil, errors.New("missing egress")
	}
	stream := func(body string) *http.Response {
		return &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(body))}
	}
	status := func(code int) *http.Response {
		return &http.Response{StatusCode: code, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"error":{"message":"unavailable"}}`))}
	}
	if p.started != nil {
		if p.scenario == "afterFailure" && n <= 2 {
			return stream(""), nil
		}
		if n == 1 || (p.scenario == "afterFailure" && n == 3) {
			close(p.started)
			select {
			case <-p.resume:
			case <-time.After(4 * time.Second):
				return nil, context.DeadlineExceeded
			}
		}
	} else if (strings.HasPrefix(p.scenario, "apiBound") || p.scenario == "crossMode") && n == 2 {
		return status(429), nil
	} else if n == 1 && !strings.HasPrefix(p.scenario, "apiBound") && p.scenario != "crossMode" {
		switch p.scenario {
		case "resetBeforeHeader":
			return nil, syscall.ECONNRESET
		case "resetBeforeOutput":
			r := stream("")
			r.Body = io.NopCloser(openAICompatFailoverReadError{err: syscall.ECONNRESET})
			return r, nil
		case "hosted502", "plain502":
			return status(502), nil
		case "hosted504", "plain504":
			return status(504), nil
		case "hostedUsage":
			return stream(`data: {"type":"response.failed","response":{"id":"resp_a","status":"failed","usage":{"output_tokens":1},"error":{"code":"rate_limit_exceeded","message":"Concurrency limit exceeded for account, please retry later"}}}` + "\n\n"), nil
		case "sseRateLimit", "customLimit", "hostedLimit":
			return stream(`data: {"type":"response.failed","response":{"id":"resp_a","status":"failed","error":{"code":"rate_limit_exceeded","message":"Concurrency limit exceeded for account, please retry later"}}}` + "\n\n"), nil
		case "status429":
			return &http.Response{StatusCode: 429, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"rate_limit_exceeded","message":"quota"}}`))}, nil
		case "provenNotSent":
			return nil, service.MarkHTTPUpstreamRequestNotSent(errors.New("no connection"))
		case "committed":
			return stream(`data: {"type":"response.output_text.delta","delta":"sent"}` + "\n\n"), nil
		default:
			return stream(""), nil
		}
	}
	return stream(`data: {"type":"response.completed","response":{"id":"resp_recovered","model":"gpt-5.1","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":2}}}` + "\n\n"), nil
}

const responsesTurn = `{"model":"gpt-5.1","stream":true,"store":false,"instructions":"read","input":[{"role":"user","content":"question"}],"client_metadata":{"x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"step\"}"}}`

func responsesAccounts(scenario string) openAIImagesSizeRoutingAccountRepo {
	repo := openAIImagesSizeRoutingAccountRepo{}
	now, scope := time.Now(), "local-test"
	if scenario != "no_account" {
		for i := int64(1); i <= 2; i++ {
			id, route := 900+i, 41+i
			a := service.Account{ID: id, Status: service.StatusActive, Schedulable: true, Priority: int(i), Concurrency: 1, Platform: service.PlatformOpenAI, Type: service.AccountTypeOAuth,
				Credentials: map[string]any{"access_token": "local", "chatgpt_account_id": "local"},
				Extra:       map[string]any{"openai_passthrough": scenario == "passEmpty"},
				EgressMode:  service.EgressModePool, EgressRevision: 1}
			a.EgressBindings = []service.AccountEgressBinding{{AccountID: id, BindingID: service.StableAccountEgressBindingID(id, route), RouteID: route, IsPrimary: true, Status: service.AccountEgressBindingStatusActive,
				Route: &service.EgressRoute{ID: route, Kind: service.EgressRouteKindDirect, RuntimeScope: &scope, State: service.EgressRouteStateActive, Revision: 1, VerifiedAt: &now,
					ExpectedIdentity: &service.EgressIdentity{ID: 300 + i, Status: service.EgressIdentityStatusActive}}}}
			repo.accounts = append(repo.accounts, a)
		}
	}
	if scenario == "crossMode" {
		repo.accounts[0].Extra["openai_passthrough"] = true
	}
	if strings.HasPrefix(scenario, "api") {
		i := 1
		if scenario == "apiFirst" {
			i = 0
		}
		repo.accounts[i] = service.Account{ID: int64(901 + i), Status: service.StatusActive, Schedulable: true, Priority: i + 1, Concurrency: 1, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Credentials: map[string]any{"api_key": "test", "base_url": "https://api.example.test"}, Extra: map[string]any{"openai_passthrough": true}}
	}
	return repo
}

func TestResponsesRequestLifetime(t *testing.T) {
	for _, scenario := range []string{"resetBeforeHeader", "resetBeforeOutput", "empty", "passEmpty", "sseRateLimit", "status429", "provenNotSent", "committed", "hosted", "no_account", "hosted502", "hosted504", "hostedLimit", "hostedUsage", "plain502", "plain504", "customLimit", "customEmpty", "apiFirst", "apiSecond"} {
		t.Run(scenario, func(t *testing.T) {
			server := miniredis.RunT(t)
			cache := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = cache.Close() })
			peer := &responsesRetryPeer{scenario: scenario, server: server}
			repo := responsesAccounts(scenario)
			h, router := continuationGatewayWithRepo(t, repo, peer, cache, true)
			h.maxAccountSwitches = 2
			body := responsesTurn
			if strings.HasPrefix(scenario, "custom") {
				body = `{"tools":[{"type":"custom","name":"edit"}],` + body[1:]
			}
			if strings.HasPrefix(scenario, "hosted") || strings.HasPrefix(scenario, "api") {
				body = `{"tools":[{"type":"web_search"}],` + body[1:]
			}
			core, logs := observer.New(zap.ErrorLevel)
			ctx := context.WithValue(logger.IntoContext(t.Context(), zap.New(core)), ctxkey.NewAPIUserID, int64(1))
			ctx = context.WithValue(ctx, ctxkey.NewAPITokenID, int64(2))
			ctx = context.WithValue(ctx, ctxkey.NewAPIOrigin, "gateway")
			req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(body)).WithContext(ctx)
			req.Header.Set("thread-id", "thread")
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			router.ServeHTTP(rec, req)
			for _, entry := range logs.FilterMessage("openai.responses_panic_recovered").All() {
				t.Fatalf("recovered %v %s", entry.ContextMap()["panic"], entry.ContextMap()["stack"])
			}
			success := strings.Contains(rec.Body.String(), "resp_recovered")
			same := len(peer.owners) == 2 && peer.owners[0] != "" && peer.owners[0] == peer.owners[1]
			t.Logf("handoff_measured handler=%s calls=%v status=%d success=%t same_owner=%t released=%t", scenario, peer.calls, rec.Code, success, same, peer.owner() == "")
			for i, raw := range peer.bodies {
				require.True(t, gjson.Valid(raw))
				require.Contains(t, gjson.Get(raw, "input").Raw, "question")
				require.Equal(t, gjson.Get(body, "tools.0.type").Str, gjson.Get(raw, "tools.0.type").Str)
				t.Logf("handoff_measured request=%s attempt=%d account=%d model=%s input=%s tools=%s", scenario, i+1, peer.calls[i], gjson.Get(raw, "model").Str, gjson.Get(raw, "input").Raw, gjson.Get(raw, "tools").Raw)
			}
			require.Empty(t, peer.owner())
			switch scenario {
			case "no_account":
				require.Empty(t, peer.calls)
				require.Equal(t, 503, rec.Code)
				return
			case "hosted", "committed", "hosted502", "hosted504", "hostedUsage", "apiFirst", "apiSecond":
				require.Len(t, peer.calls, 1)
				require.False(t, success)
				return
			case "resetBeforeHeader", "resetBeforeOutput":
				require.Equal(t, []int64{901, 901}, peer.calls, rec.Body.String())
			default:
				require.Equal(t, []int64{901, 902}, peer.calls, rec.Body.String())
			}
			require.True(t, same)
			require.Equal(t, 200, rec.Code)
			require.True(t, success)
			require.Equal(t, 1, strings.Count(rec.Body.String(), "response.completed"))
		})
	}
}

func TestResponsesExecutionAtEntry(t *testing.T) {
	for _, scenario := range []string{"queue", "afterFailure", "differentTurn", "changedInput", "apiFirst", "apiNewTurn", "apiOutput", "string", "headerOnly", "omittedStore", "apiBound", "apiBoundString", "apiBoundFile", "crossMode"} {
		t.Run(scenario, func(t *testing.T) {
			server := miniredis.RunT(t)
			cache := redis.NewClient(&redis.Options{Addr: server.Addr()})
			t.Cleanup(func() { _ = cache.Close() })
			peer := &responsesRetryPeer{scenario: scenario, server: server}
			accounts := responsesAccounts(scenario)
			if scenario == "apiNewTurn" || scenario == "apiOutput" {
				accounts = responsesAccounts("apiFirst")
			}
			h, router := continuationGatewayWithRepo(t, accounts, peer, cache, true)
			h.maxAccountSwitches = 2
			ctx := context.WithValue(t.Context(), ctxkey.NewAPIUserID, int64(1))
			ctx = context.WithValue(ctx, ctxkey.NewAPITokenID, int64(2))
			ctx = context.WithValue(ctx, ctxkey.NewAPIOrigin, "gateway")
			expectedCode := "responses_turn_active"
			post := func(body string) int {
				req := httptest.NewRequest("POST", "/v1/responses", strings.NewReader(body)).WithContext(ctx)
				req.Header.Set("thread-id", "thread")
				if scenario == "headerOnly" {
					req.Header.Set("x-codex-turn-metadata", `{"request_kind":"turn","turn_id":"step"}`)
				}
				req.Header.Set("Content-Type", "application/json")
				rec := httptest.NewRecorder()
				router.ServeHTTP(rec, req)
				if rec.Code == http.StatusBadRequest && (gjson.Get(rec.Body.String(), "error.code").Str != expectedCode ||
					gjson.Get(rec.Body.String(), "error.type").Str != "invalid_request_error" || rec.Header().Get("X-Kkai-Responses-Refusal") != "") {
					return -1
				}
				if rec.Code == 200 && strings.Count(rec.Body.String(), "response.completed") != 1 {
					return -1
				}
				return rec.Code
			}
			body := responsesTurn
			want := 1
			switch scenario {
			case "apiBound", "apiBoundString", "apiBoundFile", "crossMode":
				require.Equal(t, 200, post(body))
				body = strings.ReplaceAll(body, "step", "next")
				switch scenario {
				case "apiBoundFile":
					body = strings.Replace(body, `"input":[`, `"input":[{"type":"input_file","file_id":"file_local"},`, 1)
					status := post(body)
					require.NotEqual(t, 200, status)
					require.Equal(t, []int64{901, 901}, peer.calls)
					t.Logf("handoff_measured entry=%s status=%d calls=%v lastInput=%s", scenario, status, peer.calls, gjson.Get(peer.bodies[1], "input").Raw)
					return
				case "apiBoundString":
					body = strings.Replace(body, `[{"role":"user","content":"question"}]`, `"question"`, 1)
				case "crossMode":
					body = strings.Replace(body, `"input":[`, `"input":[{"role":"user","content":"old"},{"type":"reasoning","summary":[],"encrypted_content":"opaque"},{"role":"assistant","phase":"final_answer","content":"done"},`, 1)
				}
				require.Equal(t, 200, post(body))
				require.Equal(t, []int64{901, 901, 902}, peer.calls)
				require.Equal(t, peer.owners[1], peer.owners[2])
				require.NotEmpty(t, peer.owners[1])
				require.NotContains(t, peer.bodies[2], "opaque")
				require.Contains(t, peer.bodies[2], "question")
				if scenario == "crossMode" {
					require.Contains(t, peer.bodies[1], "opaque")
					require.Contains(t, peer.bodies[2], "done")
				}
				for i, raw := range peer.bodies {
					t.Logf("handoff_measured entry=%s calls=%v attempt=%d model=%s input=%s", scenario, peer.calls, i+1, gjson.Get(raw, "model").Str, gjson.Get(raw, "input").Raw)
				}
				return
			case "headerOnly":
				body = body[:strings.Index(body, `,"client_metadata"`)] + "}"
			case "string":
				body = strings.Replace(body, `[{"role":"user","content":"question"}]`, `"question"`, 1)
			case "omittedStore":
				body = strings.Replace(body, `"store":false,`, "", 1)
			case "afterFailure":
				want = 3
			}
			peer.started, peer.resume = make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(peer.resume) })
			defer release()
			if scenario == "afterFailure" {
				require.Equal(t, 502, post(body))
				expectedCode = "responses_turn_unconfirmed"
				require.Equal(t, http.StatusBadRequest, post(body))
				require.Len(t, peer.calls, 2)
				expectedCode = "responses_turn_active"
				body = strings.ReplaceAll(body, "step", "next")
			}
			done := make(chan int, 1)
			go func() { done <- post(body) }()
			select {
			case <-peer.started:
			case <-time.After(3 * time.Second):
				t.Fatal("upstream not reached")
			}
			expected := http.StatusConflict
			switch scenario {
			case "differentTurn", "apiNewTurn":
				body = strings.ReplaceAll(body, "step", "other")
			case "apiOutput":
				body = strings.Replace(body, `"content":"question"}`, `"content":"question"},{"type":"function_call","name":"lookup","arguments":"{}","call_id":"next"},{"type":"function_call_output","call_id":"next","output":"text"}`, 1)
			case "changedInput":
				body = strings.ReplaceAll(body, "question", "new input")
				expected = http.StatusBadRequest
			case "queue", "afterFailure", "apiFirst":
				expected = http.StatusBadRequest
			}
			second := post(body)
			release()
			first := <-done
			require.Equal(t, expected, second)
			require.Equal(t, 200, first)
			require.Len(t, peer.calls, want)
			require.NotEmpty(t, peer.owners[want-1])
			require.Empty(t, peer.owner())
			t.Logf("handoff_measured entry=%s first=%d second=%d calls=%v lastInput=%s", scenario, first, second, peer.calls, gjson.Get(peer.bodies[want-1], "input").Raw)
		})
	}
}

func TestResponsesUncertainReply(t *testing.T) {
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	responsesRouteError(c, service.ErrResponsesTurnUncertain, false, func(*gin.Context, int, string, string, bool) { t.Fatal("unexpected retryable error") })
	require.Equal(t, http.StatusBadRequest, w.Code)
	require.Equal(t, "responses_turn_unconfirmed", gjson.Get(w.Body.String(), "error.code").Str)
	require.Contains(t, w.Body.String(), "可能已经执行")
	require.Empty(t, w.Header().Get("Retry-After"))
}

func TestResponsesAdmissionStops(t *testing.T) {
	for code, err := range map[string]error{
		"responses_invalid_history":   service.ErrResponsesInvalidHistory,
		"responses_state_unavailable": service.ErrResponsesRouteRead,
		"responses_owner_unresolved":  service.ErrResponsesOwnerUnresolved,
		"responses_turn_active":       service.ErrResponsesTurnActive,
	} {
		t.Run(code, func(t *testing.T) {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			responsesRouteError(c, err, false, func(*gin.Context, int, string, string, bool) { t.Fatal("unexpected retryable error") })
			require.Equal(t, http.StatusBadRequest, w.Code)
			require.Equal(t, code, gjson.Get(w.Body.String(), "error.code").Str)
			require.Empty(t, w.Header().Get("Retry-After"))
		})
	}
	require.Nil(t, responsesAdmissionError(service.ErrOpenAIWSReconnectRejected))
	require.Nil(t, responsesAdmissionError(service.ErrOpenAIWSFreshTurnNotSent))
}
