package service

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

type codexDrainTestDialer struct{ url string }

func (d codexDrainTestDialer) Dial(ctx context.Context, _ string, headers http.Header, _ string) (openAIWSClientConn, int, http.Header, error) {
	return newDefaultOpenAIWSClientDialer().Dial(ctx, d.url, headers, "")
}

func TestCodexOAuthDispatch_ClientCancellationDrainsRealPool(t *testing.T) {
	for _, tc := range []struct {
		name      string
		deadline  bool
		loseLease bool
	}{
		{name: "drains terminal and usage"},
		{name: "stops at the hard deadline", deadline: true},
		{name: "stops when the selected egress lease is lost", loseLease: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testCodexOAuthClientCancellationRealPool(t, tc.deadline, tc.loseLease)
		})
	}
}

func testCodexOAuthClientCancellationRealPool(t *testing.T, hardDeadline, loseLease bool) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	createReceived := make(chan struct{})
	sendTerminal := make(chan struct{})
	providerDone := make(chan error, 1)
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			providerDone <- err
			return
		}
		defer conn.CloseNow()
		if _, _, err := conn.Read(ctx); err != nil {
			providerDone <- err
			return
		}
		close(createReceived)
		select {
		case <-sendTerminal:
			providerDone <- conn.Write(ctx, coderws.MessageText, []byte(`{"type":"response.completed","response":{"id":"resp_drain","status":"completed","output":[],"usage":{"input_tokens":3,"output_tokens":5}}}`))
		case <-ctx.Done():
			providerDone <- ctx.Err()
		}
	}))
	t.Cleanup(provider.Close)

	cfg := newOpenAIWSV2TestConfig()
	cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 1
	cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 2
	pool := newOpenAIWSConnPool(cfg)
	t.Cleanup(pool.Close)
	pool.setClientDialerForTest(codexDrainTestDialer{url: "ws" + strings.TrimPrefix(provider.URL, "http")})
	httpUpstream := &httpUpstreamRecorder{}
	svc := &OpenAIGatewayService{cfg: cfg, openaiWSPool: pool, toolCorrector: NewCodexToolCorrector(), cache: &stubGatewayCache{}, httpUpstream: httpUpstream}
	account := &Account{ID: 99, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Concurrency: 1, Credentials: map[string]any{"access_token": "synthetic"}}
	requestParent := ctx
	if hardDeadline {
		var cancelDeadline context.CancelFunc
		requestParent, cancelDeadline = context.WithTimeout(ctx, 500*time.Millisecond)
		defer cancelDeadline()
	}
	var bindingID string
	var egressLease *AccountEgressLease
	if loseLease {
		bindingID = "test-egress"
		leaseCtx, stopLease := context.WithCancelCause(ctx)
		defer stopLease(nil)
		egressLease = &AccountEgressLease{BindingID: bindingID, ctx: leaseCtx, cancel: stopLease, owner: true}
		account.SelectedEgress = &ResolvedAccountEgress{BindingID: bindingID, Lease: egressLease}
	}
	requestCtx, disconnect := context.WithCancel(context.WithValue(requestParent, codexOAuthSettingKey{}, codexOAuthOn))
	defer disconnect()
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil).WithContext(requestCtx)
	SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
	c.Set(codexTurnKey, &codexTurn{scope: "synthetic"})
	type outcome struct {
		result *OpenAIForwardResult
		err    error
	}
	finished := make(chan outcome, 1)
	go func() {
		// A tool request skips internal prewarm, matching the active read under test.
		result, err := svc.Forward(requestCtx, c, account, []byte(`{"model":"gpt-5.5","stream":true,"input":"hello","tools":[{"type":"function","name":"echo","parameters":{"type":"object"}}]}`))
		finished <- outcome{result: result, err: err}
	}()
	select {
	case <-createReceived:
	case done := <-finished:
		t.Fatalf("forwarding returned before sending create: %v", done.err)
	case <-ctx.Done():
		t.Fatal("provider did not receive create")
	}
	accountPool, ok := pool.getAccountPoolForBinding(account.ID, bindingID)
	require.True(t, ok)
	accountPool.mu.Lock()
	var upstreamConn *openAIWSConn
	for _, conn := range accountPool.conns {
		upstreamConn = conn
	}
	accountPool.mu.Unlock()
	require.NotNil(t, upstreamConn)
	require.True(t, upstreamConn.hasReaderLoop())
	require.Eventually(t, func() bool {
		if upstreamConn.readMu.TryLock() {
			upstreamConn.readMu.Unlock()
			return false
		}
		return true
	}, time.Second, time.Millisecond)
	disconnect()
	select {
	case done := <-finished:
		t.Fatalf("forwarding returned before draining the terminal: %v", done.err)
	case <-time.After(25 * time.Millisecond):
	}
	require.True(t, upstreamConn.isLeased())
	require.False(t, upstreamConn.isClosed())
	if hardDeadline || loseLease {
		if loseLease {
			egressLease.markLost()
		}
		// The upstream has no terminal ready. The request's original deadline
		// or lost egress lease must end the drain before its two-second read budget.
		select {
		case done := <-finished:
			require.ErrorIs(t, done.err, ErrCodexUpstreamExecutionUncertain)
			require.NotNil(t, done.result)
			require.True(t, done.result.ClientDisconnect)
			require.Empty(t, done.result.UpstreamTerminalEvent)
			require.Empty(t, httpUpstream.requests)
			require.True(t, upstreamConn.isClosed())
			require.False(t, upstreamConn.isLeased())
			if hardDeadline {
				require.ErrorIs(t, requestParent.Err(), context.DeadlineExceeded)
			}
		case <-time.After(time.Second):
			t.Fatal("upstream drain exceeded the request or egress lease lifetime")
		}
		return
	}
	close(sendTerminal)
	require.NoError(t, <-providerDone)
	select {
	case done := <-finished:
		require.NoError(t, done.err)
		require.NotNil(t, done.result)
		require.True(t, done.result.ClientDisconnect)
		require.Equal(t, OpenAIUpstreamTransportResponsesWebsocketV2, done.result.ActualUpstreamTransport)
		require.Equal(t, "response.completed", done.result.UpstreamTerminalEvent)
		require.Equal(t, 3, done.result.Usage.InputTokens)
		require.Equal(t, 5, done.result.Usage.OutputTokens)
		require.Empty(t, httpUpstream.requests)
		require.False(t, upstreamConn.isLeased())
	case <-ctx.Done():
		t.Fatal("forwarding did not drain the terminal")
	}
}

func TestOpenAIWSConnReaderLoop_DrainOptInStillAbortsOnDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	provider := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		_, _, _ = conn.Read(ctx)
	}))
	t.Cleanup(provider.Close)
	ws, _, _, err := newDefaultOpenAIWSClientDialer().Dial(ctx, "ws"+strings.TrimPrefix(provider.URL, "http"), nil, "")
	require.NoError(t, err)
	conn := newOpenAIWSConn("codex_drain_deadline", 99, ws, nil)
	t.Cleanup(conn.close)
	require.True(t, conn.hasReaderLoop())
	_, err = conn.readMessageWithContextTimeout(withOpenAIWSReadCancellationDrain(ctx), 10*time.Millisecond)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.True(t, conn.isClosed())
}
