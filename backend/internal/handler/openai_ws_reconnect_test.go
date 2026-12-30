package handler

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// OAuth ignores base_url. Only the local upstream may receive its handshake.
type nativeReconnectTransport struct{ upstream *httptest.Server }

func (tr nativeReconnectTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodGet || !strings.EqualFold(req.Header.Get("Upgrade"), "websocket") {
		return nil, fmt.Errorf("unexpected non-websocket request in reconnect test")
	}
	local := req.Clone(req.Context())
	local.URL.Scheme = "http"
	local.URL.Host = tr.upstream.Listener.Addr().String()
	local.Host = local.URL.Host
	return tr.upstream.Client().Transport.RoundTrip(local)
}

func TestOpenAIResponsesWebSocket_NativeReconnect(t *testing.T) {
	// Keep this test sequential. Only the direct OAuth dialer uses DefaultClient.
	gin.SetMode(gin.TestMode)
	var callsA, callsB atomic.Int32
	var rejectA atomic.Bool
	finishFirst := make(chan struct{})
	releaseFirst := sync.OnceFunc(func() { close(finishFirst) })
	defer releaseFirst()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		identity := r.Header.Get("Chatgpt-Account-Id")
		w.Header().Set("X-Codex-Turn-State", "state-"+identity)
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		for {
			_, payload, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			switch identity {
			case "a":
				if callsA.Add(1) == 1 {
					// Hold a live generation until another worker tries to take it.
					if err := conn.Write(r.Context(), coderws.MessageText, []byte(`{"type":"response.output_text.delta","response_id":"resp_a","delta":"Review"}`)); err != nil {
						return
					}
					select {
					case <-finishFirst:
					case <-r.Context().Done():
						return
					}
				}
			case "b":
				callsB.Add(1)
				if r.Header.Get("X-Codex-Turn-State") != "" || gjson.GetBytes(payload, "previous_response_id").Exists() {
					t.Error("account B received an upstream reference from A")
				}
				if !strings.Contains(gjson.GetBytes(payload, "input").Raw, "Reviewed") {
					t.Error("account B did not receive the client's supplied history")
				}
			default:
				t.Errorf("unexpected OAuth account %q", identity)
				return
			}
			if identity == "a" && rejectA.Load() {
				if err := conn.Write(r.Context(), coderws.MessageText, []byte(`{"type":"response.created","response":{"id":"resp_started","status":"in_progress"}}`)); err != nil {
					return
				}
				_ = conn.Write(r.Context(), coderws.MessageText, []byte(`{"type":"error","status":429,"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"Rate limit exceeded"}}`))
				return
			}
			done := fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_%s","model":"gpt-5.1","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":1}}}`, identity)
			if err := conn.Write(r.Context(), coderws.MessageText, []byte(done)); err != nil {
				return
			}
		}
	}))
	t.Cleanup(upstream.Close)
	previousClient := http.DefaultClient
	http.DefaultClient = &http.Client{Transport: nativeReconnectTransport{upstream}}
	t.Cleanup(func() { http.DefaultClient = previousClient })

	now, scope := time.Now(), "local-test"
	account := func(id int64, identity string) service.Account {
		return service.Account{
			ID: id, Platform: service.PlatformOpenAI, Type: service.AccountTypeOAuth,
			Status: service.StatusActive, Schedulable: true, Concurrency: 2,
			Credentials: map[string]any{"access_token": "local-" + identity, "chatgpt_account_id": identity},
			Extra:       map[string]any{"openai_oauth_responses_websockets_v2_enabled": true, "openai_oauth_responses_websockets_v2_mode": service.OpenAIWSIngressModeCtxPool},
			EgressMode:  service.EgressModePool, EgressRevision: 1,
			EgressBindings: []service.AccountEgressBinding{{
				AccountID: id, BindingID: service.StableAccountEgressBindingID(id, 41), RouteID: 41,
				IsPrimary: true, Status: service.AccountEgressBindingStatusActive,
				Route: &service.EgressRoute{ID: 41, Kind: service.EgressRouteKindDirect, RuntimeScope: &scope,
					State: service.EgressRouteStateActive, Revision: 1, VerifiedAt: &now,
					ExpectedIdentity: &service.EgressIdentity{ID: 301, Status: service.EgressIdentityStatusActive}},
			}},
		}
	}
	a, b := account(84, "a"), account(85, "b")
	repo := &openAIWSFailoverHandlerAccountRepoStub{accounts: []service.Account{a, b}}
	cfg := &config.Config{RunMode: config.RunModeSimple}
	cfg.Default.RateMultiplier = 1
	ws := &cfg.Gateway.OpenAIWS
	ws.Enabled, ws.OAuthEnabled, ws.ModeRouterV2Enabled, ws.ResponsesWebsocketsV2 = true, true, true, true
	ws.NativeReconnectEnabled = true
	ws.NativeRouteManaged = true
	ws.DialTimeoutSeconds, ws.ReadTimeoutSeconds, ws.WriteTimeoutSeconds = 3, 3, 3
	settings := service.NewSettingService(&contentModerationHandlerSettingRepo{values: map[string]string{
		service.SettingKeyAccountEgressPoolRolloutMode: string(service.AccountEgressPoolRolloutEnforce),
	}}, cfg)
	rdb := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	concurrency := service.NewConcurrencyService(repository.NewConcurrencyCache(rdb, 15, 120))
	billing := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(billing.Stop)
	logs := &openAIWSUsageHandlerUsageLogRepoStub{created: make(chan *service.UsageLog, 8)}
	group := int64(42)
	key := &service.APIKey{ID: 101, UserID: 1, GroupID: &group, Group: &service.Group{ID: group, Status: service.StatusActive, Platform: service.PlatformOpenAI}, User: &service.User{ID: 1, Status: service.StatusActive}}
	// Independent workers share Redis, never the upstream connection pool.
	type worker struct {
		gateway  *service.OpenAIGatewayService
		host     *httptest.Server
		finished chan struct{}
	}
	startWorker := func(cfg *config.Config) worker {
		gateway := service.NewOpenAIGatewayService(repo, logs, nil, nil, nil, nil, repository.NewGatewayCache(rdb),
			cfg, nil, concurrency, service.NewBillingService(cfg, nil), nil, billing, nil, &service.DeferredService{},
			nil, nil, nil, nil, nil, settings, nil)
		t.Cleanup(gateway.CloseOpenAIWSPool)
		handler := NewOpenAIGatewayHandler(gateway, concurrency, billing, service.NewAPIKeyService(nil, nil, nil, nil, nil, nil, cfg), nil, nil, nil, nil, cfg)
		finished := make(chan struct{}, 1)
		router := gin.New()
		router.GET("/v1/responses", func(c *gin.Context) {
			c.Set(string(middleware.ContextKeyAPIKey), key)
			c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: 1, Concurrency: 2})
			handler.ResponsesWebSocket(c)
			finished <- struct{}{}
		})
		host := httptest.NewServer(router)
		t.Cleanup(host.Close)
		return worker{gateway, host, finished}
	}
	one, two := startWorker(cfg), startWorker(cfg)
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	begin := func(w worker, thread string, accountID int64, input string) (*coderws.Conn, func()) {
		t.Helper()
		// Change ordinary affinity while keeping the execution thread unchanged.
		require.NoError(t, w.gateway.BindStickySession(ctx, &group, service.DeriveSessionHashFromSeed("shared"), accountID))
		header := http.Header{"Session-Id": {"shared"}, "Thread-Id": {thread}}
		conn, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(w.host.URL, "http")+"/v1/responses", &coderws.DialOptions{HTTPClient: w.host.Client(), HTTPHeader: header})
		require.NoError(t, err)
		end := func() {
			_ = conn.Close(coderws.StatusNormalClosure, "done")
			select {
			case <-w.finished: // Wait for the route commit and owner release before reconnecting.
			case <-ctx.Done():
				t.Error("handler did not release the previous connection")
			}
		}
		frame := `{"type":"response.create","model":"gpt-5.1","store":false,"input":` + input + `}`
		require.NoError(t, conn.Write(ctx, coderws.MessageText, []byte(frame)))
		return conn, end
	}
	turn := func(w worker, thread string, accountID int64, input string) []byte {
		t.Helper()
		conn, end := begin(w, thread, accountID, input)
		defer end()
		_, event, err := conn.Read(ctx)
		require.NoError(t, err)
		if gjson.GetBytes(event, "type").String() == "response.created" {
			require.Equal(t, "resp_started", gjson.GetBytes(event, "response.id").String())
			_, event, err = conn.Read(ctx)
			require.NoError(t, err)
		}
		return event
	}

	const first = `[{"role":"user","content":"Review the code"}]`
	const history = `[{"role":"user","content":"Review the code"},{"role":"assistant","content":"Reviewed"},{"role":"user","content":"Summarize the review"}]`
	active, endA := begin(one, "main", a.ID, first)
	defer active.CloseNow()
	_, delta, err := active.Read(ctx)
	require.NoError(t, err)
	require.Equal(t, "Review", gjson.GetBytes(delta, "delta").String())
	competing, endB := begin(two, "main", b.ID, history)
	_, _, err = competing.Read(ctx)
	endB()
	require.Equal(t, coderws.StatusTryAgainLater, coderws.CloseStatus(err))
	require.ErrorContains(t, err, "session routing unavailable")
	require.Zero(t, callsB.Load())
	releaseFirst()
	_, event, err := active.Read(ctx)
	require.NoError(t, err, "the rejected reconnect must leave the old turn alive")
	endA()
	require.Equal(t, "resp_a", gjson.GetBytes(event, "response.id").String(), string(event))
	// A changed scheduler preference alone now preserves the confirmed
	// egress. Make A unavailable to exercise a real migration to B.
	repo.accounts[0].Schedulable = false
	event = turn(two, "main", b.ID, history)
	repo.accounts[0].Schedulable = true
	require.Equal(t, "resp_b", gjson.GetBytes(event, "response.id").String(), string(event))
	// A dependent frame must not move back to A when B is unavailable.
	repo.accounts[1].Schedulable = false
	dependent, endDependent := begin(one, "main", a.ID, `[{"type":"item_reference","id":"msg_old"}]`)
	_, _, err = dependent.Read(ctx)
	endDependent()
	require.Equal(t, coderws.StatusTryAgainLater, coderws.CloseStatus(err))
	repo.accounts[1].Schedulable = true
	require.EqualValues(t, 1, callsA.Load())
	require.EqualValues(t, 1, callsB.Load())
	require.Len(t, logs.created, 2)
	for _, id := range []int64{a.ID, b.ID} {
		row := <-logs.created
		require.Equal(t, id, row.AccountID)
		require.Equal(t, 1, row.InputTokens)
		require.Equal(t, 1, row.OutputTokens)
	}

	// This thread has no old route. A has already accepted the business frame.
	// A staged response.created followed by 429 cannot trigger replay or a local 400.
	rejectA.Store(true)
	event = turn(one, "fresh", a.ID, history)
	require.Equal(t, "error", gjson.GetBytes(event, "type").String(), string(event))
	require.EqualValues(t, http.StatusTooManyRequests, gjson.GetBytes(event, "status").Int(), string(event))
	require.EqualValues(t, 2, callsA.Load())
	require.EqualValues(t, 1, callsB.Load())
	// A zero-usage error may be audited. It must never add a billable turn.
	for len(logs.created) > 0 {
		row := <-logs.created
		require.Zero(t, row.TotalTokens())
		require.Zero(t, row.ActualCost)
	}

	// Both workers see the same Redis history. Only a successful native
	// turn after the handoff can authorize a move to another account.
	rejectA.Store(false)
	compatCfg := *cfg
	compatCfg.Gateway.OpenAIWS.NativeReconnectEnabled = false
	compat := startWorker(&compatCfg)
	rejected := func(w worker, id int64) {
		t.Helper()
		conn, end := begin(w, "handoff", id, history)
		_, _, err := conn.Read(ctx)
		end()
		require.Equal(t, coderws.StatusTryAgainLater, coderws.CloseStatus(err))
	}
	require.Equal(t, "resp_a", gjson.GetBytes(turn(compat, "handoff", a.ID, first), "response.id").Str)
	repo.accounts[0].Schedulable = false
	rejected(two, b.ID)
	repo.accounts[0].Schedulable = true
	require.Equal(t, "resp_a", gjson.GetBytes(turn(one, "handoff", a.ID, history), "response.id").Str)
	rejected(compat, b.ID)
	repo.accounts[0].Schedulable = false
	require.Equal(t, "resp_b", gjson.GetBytes(turn(two, "handoff", b.ID, history), "response.id").Str)
	// Rollback can keep serving B but must stop issuing migration confirmations.
	require.Equal(t, "resp_b", gjson.GetBytes(turn(compat, "handoff", b.ID, history), "response.id").Str)
	repo.accounts[0].Schedulable = true
	repo.accounts[1].Schedulable = false
	rejected(one, a.ID)
	require.EqualValues(t, 4, callsA.Load())
	require.EqualValues(t, 3, callsB.Load())
	require.Len(t, logs.created, 4)
}
