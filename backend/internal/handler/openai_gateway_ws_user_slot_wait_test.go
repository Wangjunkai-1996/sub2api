package handler

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/kkaiattribution"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const wsSlotTestSecret = "0123456789abcdef0123456789abcdef"

// newOpenAIWSUserSlotTestServer starts a WebSocket gateway in front of one
// upstream account. userSlotFree decides every user slot acquisition attempt;
// the account slot is always free. The returned counter reports how many
// messages reached the upstream.
func newOpenAIWSUserSlotTestServer(t *testing.T, userSlotFree func(attempt int32) bool) (string, *atomic.Int32) {
	t.Helper()
	return newOpenAIWSUserSlotTestPeer(t, userSlotFree, nil)
}

func newOpenAIWSUserSlotTestPeer(t *testing.T, userSlotFree func(attempt int32) bool, serve func(*coderws.Conn, *http.Request, *atomic.Int32)) (string, *atomic.Int32) {
	t.Helper()
	return newOpenAIWSUserSlotGateway(t, userSlotFree, serve, nil)
}

func newOpenAIWSUserSlotGateway(t *testing.T, userSlotFree func(int32) bool, serve func(*coderws.Conn, *http.Request, *atomic.Int32), routes service.GatewayCache) (string, *atomic.Int32) {
	t.Helper()
	gin.SetMode(gin.TestMode)

	var upstreamMessages atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, &coderws.AcceptOptions{CompressionMode: coderws.CompressionContextTakeover})
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		if serve != nil {
			serve(conn, r, &upstreamMessages)
			return
		}
		for {
			_, _, err := conn.Read(r.Context())
			if err != nil {
				return
			}
			turn := upstreamMessages.Add(1)
			completed := fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_slot_wait_%d","model":"gpt-5.1","output":[],"usage":{"input_tokens":1,"output_tokens":1}}}`, turn)
			if err := conn.Write(r.Context(), coderws.MessageText, []byte(completed)); err != nil {
				return
			}
		}
	}))
	t.Cleanup(upstream.Close)

	groupID := int64(4301)
	accounts := []service.Account{{
		ID:          9951,
		Name:        "openai-ws-slot-wait",
		Platform:    service.PlatformOpenAI,
		Type:        service.AccountTypeAPIKey,
		Status:      service.StatusActive,
		Schedulable: true,
		Concurrency: 5,
		Priority:    1,
		Credentials: map[string]any{
			"api_key":  "sk-slot-wait",
			"base_url": upstream.URL,
		},
		Extra: map[string]any{
			"openai_apikey_responses_websockets_v2_enabled": true,
			"openai_apikey_responses_websockets_v2_mode":    service.OpenAIWSIngressModeCtxPool,
		},
	}}

	cfg := &config.Config{}
	cfg.RunMode = config.RunModeSimple
	cfg.Default.RateMultiplier = 1
	cfg.Security.URLAllowlist.Enabled = false
	cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	cfg.Gateway.OpenAIWS.Enabled = true
	cfg.Gateway.OpenAIWS.NativeReconnectEnabled = routes != nil
	cfg.Gateway.OpenAIWS.APIKeyEnabled = true
	cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
	cfg.Gateway.OpenAIWS.ModeRouterV2Enabled = true
	cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
	cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 3
	cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3

	accountRepo := &openAIWSFailoverHandlerAccountRepoStub{accounts: accounts}
	rateLimitSvc := service.NewRateLimitService(accountRepo, nil, cfg, nil, nil)
	billingCacheSvc := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(billingCacheSvc.Stop)
	gatewaySvc := service.NewOpenAIGatewayService(
		accountRepo, nil, nil, nil, nil, nil, routes, cfg, nil, nil,
		service.NewBillingService(cfg, nil), rateLimitSvc, billingCacheSvc, nil,
		&service.DeferredService{}, nil, nil, nil, nil, nil, nil, nil,
	)

	var userAttempts atomic.Int32
	cache := &concurrencyCacheMock{
		acquireUserSlotFn: func(ctx context.Context, userID int64, maxConcurrency int, requestID string) (bool, error) {
			return userSlotFree(userAttempts.Add(1)), nil
		},
		acquireAccountSlotFn: func(ctx context.Context, accountID int64, maxConcurrency int, requestID string) (bool, error) {
			return true, nil
		},
	}
	h := &OpenAIGatewayHandler{
		gatewayService:      gatewaySvc,
		billingCacheService: billingCacheSvc,
		apiKeyService:       &service.APIKeyService{},
		concurrencyHelper:   NewConcurrencyHelper(service.NewConcurrencyService(cache), SSEPingFormatNone, time.Second),
		maxAccountSwitches:  1,
	}

	apiKey := &service.APIKey{
		ID:      1951,
		GroupID: &groupID,
		User:    &service.User{ID: 1851, Status: service.StatusActive},
		Group:   &service.Group{ID: groupID, Platform: service.PlatformOpenAI, Status: service.StatusActive},
	}
	router := gin.New()
	server := httptest.NewUnstartedServer(router)
	rdb := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	verified, err := middleware.NewAPIAttribution(config.NewAPIAttributionConfig{
		Origins: []string{"http://" + server.Listener.Addr().String()}, Secret: wsSlotTestSecret,
	}, rdb)
	require.NoError(t, err)
	router.Use(verified, func(c *gin.Context) {
		c.Set(string(middleware.ContextKeyAPIKey), apiKey)
		c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: apiKey.User.ID, Concurrency: 1})
		c.Next()
	})
	router.GET("/openai/v1/responses", h.ResponsesWebSocket)
	server.Start()
	t.Cleanup(server.Close)

	return "ws" + strings.TrimPrefix(server.URL, "http") + "/openai/v1/responses", &upstreamMessages
}

func dialOpenAIWSUserSlotTestClient(t *testing.T, url string) *coderws.Conn {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	conn, _, err := coderws.Dial(ctx, url, &coderws.DialOptions{CompressionMode: coderws.CompressionContextTakeover})
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.CloseNow() })
	return conn
}

func writeOpenAIWSUserSlotTestMessage(t *testing.T, conn *coderws.Conn, message string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	require.NoError(t, conn.Write(ctx, coderws.MessageText, []byte(message)))
}

func readOpenAIWSUserSlotTestEvent(conn *coderws.Conn) ([]byte, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, event, err := conn.Read(ctx)
	return event, err
}

func TestOpenAIResponsesWebSocket_RejectsBusySubsequentTurn(t *testing.T) {
	url, upstreamMessages := newOpenAIWSUserSlotTestServer(t, func(attempt int32) bool {
		return attempt == 1
	})
	conn := dialOpenAIWSUserSlotTestClient(t, url)

	writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","input":[{"role":"user","content":"first"}]}`)
	event, err := readOpenAIWSUserSlotTestEvent(conn)
	require.NoError(t, err)
	require.Equal(t, "response.completed", gjson.GetBytes(event, "type").String())

	writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","previous_response_id":"resp_slot_wait_1","input":[{"role":"user","content":"second"}]}`)
	_, err = readOpenAIWSUserSlotTestEvent(conn)
	require.Equal(t, coderws.StatusTryAgainLater, coderws.CloseStatus(err), "got %v", err)
	require.Equal(t, int32(1), upstreamMessages.Load())
}

func TestOpenAIResponsesWebSocket_RejectsBusyFirstTurn(t *testing.T) {
	url, upstreamMessages := newOpenAIWSUserSlotTestServer(t, func(int32) bool { return false })
	conn := dialOpenAIWSUserSlotTestClient(t, url)

	writeOpenAIWSUserSlotTestMessage(t, conn, `{"type":"response.create","model":"gpt-5.1","input":[{"role":"user","content":"first"}]}`)
	_, err := readOpenAIWSUserSlotTestEvent(conn)
	require.Equal(t, coderws.StatusTryAgainLater, coderws.CloseStatus(err), "got %v", err)
	require.ErrorContains(t, err, "too many concurrent requests")
	require.Zero(t, upstreamMessages.Load(), "a turn without a user slot must not reach the upstream")
}

func TestOpenAIResponsesWebSocket_SignedBusyBeforeDispatch(t *testing.T) {
	for _, busy := range []int{1, 2} {
		t.Run(fmt.Sprintf("turn-%d", busy), func(t *testing.T) {
			url, sent := newOpenAIWSUserSlotTestServer(t, func(attempt int32) bool { return int(attempt) < busy })
			target := "http" + strings.TrimPrefix(url, "ws")
			origin := strings.TrimSuffix(target, "/openai/v1/responses")
			signer, err := kkaiattribution.NewSigner([]string{origin}, wsSlotTestSecret)
			require.NoError(t, err)
			req, err := http.NewRequest(http.MethodGet, target, nil)
			require.NoError(t, err)
			applied, err := signer.ApplyRequest(req, kkaiattribution.Claims{RequestID: "fixture", UserID: 42, TokenID: 1, ChannelID: 18, Model: "gpt-5.1", Source: "new-api"})
			require.NoError(t, err)
			require.True(t, applied)
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			conn, _, err := coderws.Dial(ctx, url, &coderws.DialOptions{HTTPHeader: req.Header})
			require.NoError(t, err)
			defer conn.CloseNow()
			const msg = `{"type":"response.create","model":"gpt-5.1","input":[{"role":"user","content":"fixture"}]}`
			if busy == 2 {
				writeOpenAIWSUserSlotTestMessage(t, conn, msg)
				_, err = readOpenAIWSUserSlotTestEvent(conn)
				require.NoError(t, err)
			}
			writeOpenAIWSUserSlotTestMessage(t, conn, msg)
			_, err = readOpenAIWSUserSlotTestEvent(conn)
			var closeErr coderws.CloseError
			require.True(t, errors.As(err, &closeErr))
			require.Equal(t, coderws.StatusTryAgainLater, closeErr.Code)
			mac := hmac.New(sha256.New, []byte(wsSlotTestSecret))
			fmt.Fprintf(mac, "kkai.ws.not-sent.v1\n%s\n%d", req.Header.Get(kkaiattribution.NonceHeader), busy)
			require.Equal(t, fmt.Sprintf("kkai.ws.not-sent.v1:%x", mac.Sum(nil)), closeErr.Reason)
			require.EqualValues(t, busy-1, sent.Load())
		})
	}
}

type wsPreviousTurnCache struct {
	service.GatewayCache
	service.OpenAIWSSessionRouteCache
}

func (*wsPreviousTurnCache) ReadOpenAIWSSessionRoute(context.Context, int64, service.OpenAIWSSessionRouteKeys) (service.OpenAIWSSessionRoute, error) {
	return service.OpenAIWSSessionRoute{
		AccountID: 901, RouteID: 42,
		Revision: fmt.Sprintf("unconfirmed/901:42/lost/turn/%x", sha256.Sum256([]byte("previous"))),
	}, nil
}

func TestOpenAIResponsesWebSocket_SignedFreshToolTurn(t *testing.T) {
	url, sent := newOpenAIWSUserSlotGateway(t, func(int32) bool { return true }, nil, &wsPreviousTurnCache{})
	target := "http" + strings.TrimPrefix(url, "ws")
	origin := strings.TrimSuffix(target, "/openai/v1/responses")
	signer, err := kkaiattribution.NewSigner([]string{origin}, wsSlotTestSecret)
	require.NoError(t, err)
	for _, name := range []string{"new", "previous", "unsigned"} {
		t.Run(name, func(t *testing.T) {
			req, err := http.NewRequest(http.MethodGet, target, nil)
			require.NoError(t, err)
			req.Header.Set("Thread-Id", "thread")
			req.Header.Set("Session-Id", "session")
			if name != "unsigned" {
				applied, err := signer.ApplyRequest(req, kkaiattribution.Claims{RequestID: "fixture", UserID: 42, TokenID: 1, ChannelID: 18, Model: "gpt-5.1", Source: "new-api"})
				require.NoError(t, err)
				require.True(t, applied)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 4*time.Second)
			defer cancel()
			conn, _, err := coderws.Dial(ctx, url, &coderws.DialOptions{HTTPHeader: req.Header})
			require.NoError(t, err)
			defer conn.CloseNow()
			frame := fmt.Sprintf(`{"type":"response.create","model":"gpt-5.1","store":false,"client_metadata":{"turn_id":"%s","x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"%s\"}"},"input":[{"role":"user","content":"read"},{"type":"function_call","name":"read","call_id":"x","arguments":"{}"},{"type":"function_call_output","call_id":"x","output":"done"}]}`, name, name)
			require.NoError(t, conn.Write(ctx, coderws.MessageText, []byte(frame)))
			_, _, err = conn.Read(ctx)
			var closed coderws.CloseError
			require.ErrorAs(t, err, &closed)
			require.Equal(t, coderws.StatusTryAgainLater, closed.Code)
			if name == "new" {
				mac := hmac.New(sha256.New, []byte(wsSlotTestSecret))
				fmt.Fprintf(mac, "kkai.ws.not-sent.v1\n%s\n1", req.Header.Get(kkaiattribution.NonceHeader))
				require.Equal(t, fmt.Sprintf("kkai.ws.not-sent.v1:%x", mac.Sum(nil)), closed.Reason)
			} else {
				require.Contains(t, closed.Reason, "session routing unavailable")
			}
			require.Zero(t, sent.Load())
		})
	}
}
