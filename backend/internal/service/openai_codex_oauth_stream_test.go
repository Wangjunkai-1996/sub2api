package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"
)

func TestCodexOAuthTurn_PrewarmsAndDispatchesOnce(t *testing.T) {
	for _, test := range []struct {
		name                       string
		stream, disconnect, native bool
		businessError              string
	}{
		{name: "json"}, {name: "named SSE", stream: true}, {name: "lost before first business response", stream: true, disconnect: true}, {name: "explicit client warmup", native: true, stream: true},
		{name: "ambiguous upstream error after output", stream: true, businessError: `{"type":"error","status":503,"error":{"type":"server_error","message":"upstream overloaded"}}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := newOpenAIWSV2TestConfig()
			cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 1
			cfg.Gateway.OpenAIWS.MaxIdlePerAccount = 1
			conn := &openAIWSCaptureConn{events: [][]byte{[]byte(`{"type":"response.completed","response":{"id":"resp_warm","status":"completed","output":[]}}`)}}
			if !test.disconnect && !test.native {
				conn.events = append(conn.events, []byte(`{"type":"response.output_text.delta","item_id":"m","output_index":0,"content_index":0,"delta":"answer"}`))
				terminal := test.businessError
				if terminal == "" {
					terminal = `{"type":"response.completed","sub2_codex_prewarm_confirmed":true,"response":{"id":"resp_business","status":"completed","output":[],"usage":{"input_tokens":11,"output_tokens":5}}}`
				}
				conn.events = append(conn.events, []byte(terminal))
			}
			pool := newOpenAIWSConnPool(cfg)
			t.Cleanup(pool.Close)
			dialer := &openAIWSCaptureDialer{conn: conn}
			pool.setClientDialerForTest(dialer)
			s := &OpenAIGatewayService{cfg: cfg, openaiWSPool: pool, toolCorrector: NewCodexToolCorrector(), cache: &stubGatewayCache{}}
			rec := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(rec)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
			SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
			if test.native {
				SetOpenAIClientTransport(c, OpenAIClientTransportWS)
			}
			c.Set(codexTurnKey, &codexTurn{scope: "synthetic"})
			account := &Account{ID: 99, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 1}
			req := map[string]any{"model": "gpt-5.5", "input": []any{map[string]any{"role": "user", "content": "question"}}}
			if test.native {
				req["generate"] = false
			}
			c.Request.Header.Set(openAIWSTurnStateHeader, "unverified-client-value")
			out, err := s.forwardOpenAIWSV2(context.Background(), c, account, req, "", "", "synthetic-token", OpenAIWSProtocolDecision{Transport: OpenAIUpstreamTransportResponsesWebsocketV2, Reason: codexOAuthTransportReason}, true, test.stream, false, "gpt-5.5", "gpt-5.5", time.Now(), 1, "", nil)
			require.Empty(t, dialer.lastHeaders.Get(openAIWSTurnStateHeader))
			if test.native {
				require.NoError(t, err)
				require.Len(t, conn.writes, 1)
				require.True(t, out.CodexPrewarm)
				require.Contains(t, rec.Body.String(), `"id":"resp_warm"`)
				require.NotContains(t, rec.Body.String(), codexOAuthPrewarmConfirmedField)
				return
			}
			require.Len(t, conn.writes, 2)
			require.Equal(t, false, conn.writes[0]["generate"])
			require.Equal(t, "resp_warm", conn.writes[1]["previous_response_id"])
			require.Empty(t, conn.writes[1]["input"])
			require.NotContains(t, rec.Body.String(), "resp_warm")
			require.NotContains(t, rec.Body.String(), codexOAuthPrewarmConfirmedField)
			if test.disconnect {
				require.ErrorIs(t, err, ErrCodexUpstreamExecutionUncertain)
				return
			}
			if test.businessError != "" {
				require.ErrorIs(t, err, ErrCodexUpstreamExecutionUncertain)
				require.Contains(t, rec.Body.String(), "event: response.output_text.delta\ndata:")
				require.NotContains(t, rec.Body.String(), "event: error\n")
				require.NotContains(t, rec.Body.String(), test.businessError)
				return
			}
			require.NoError(t, err)
			require.True(t, out.CodexOAuthTurn)
			require.False(t, out.OpenAIWSMode)
			require.Equal(t, OpenAIUpstreamTransportResponsesWebsocketV2, out.ActualUpstreamTransport)
			if test.stream {
				require.Contains(t, rec.Body.String(), "event: response.output_text.delta\ndata:")
				return
			}
			require.Equal(t, "answer", gjson.Get(rec.Body.String(), "output.0.content.0.text").String())
		})
	}
}

func TestCodexOAuthDelivery_NamedRelayStream(t *testing.T) {
	var frames []string
	writer := newCodexOAuthWSWriter(nil, func(frame []byte) error {
		frames = append(frames, string(frame))
		return nil
	}, "relay-turn")
	writer.Header().Set("Content-Type", "text/event-stream")
	_, err := writer.Write([]byte("data: " + `{"type":"response.created","stream_id":"another"}` + "\n\n"))
	require.NoError(t, err)
	_, err = writer.Write([]byte("data: " + `{"type":"response.completed","response":{"id":"resp_warm"}}` + "\n\n"))
	require.NoError(t, err)
	require.Len(t, frames, 2)
	require.Equal(t, "another", gjson.Get(frames[0], "stream_id").String())
	require.Equal(t, "relay-turn", gjson.Get(frames[1], "stream_id").String())
}

func TestCodexOAuthDelivery_InterleavedOutput(t *testing.T) {
	var out codexOAuthOutput
	defer out.close()
	for _, e := range []string{
		`{"type":"response.output_text.delta","item_id":"m0","output_index":0,"content_index":1,"delta":"second"}`,
		`{"type":"response.function_call_arguments.delta","item_id":"tool1","call_id":"c1","output_index":1,"delta":"a"}`,
		`{"type":"response.output_text.delta","item_id":"m0","output_index":0,"content_index":0,"delta":"first"}`,
		`{"type":"response.function_call_arguments.delta","item_id":"tool1","output_index":1,"delta":"b"}`,
	} {
		require.NoError(t, out.observe([]byte(e), gjson.Get(e, "type").String()))
	}
	res := gjson.ParseBytes(out.restoreTerminal([]byte(`{"type":"response.completed","response":{"output":[],"status":"completed"}}`)))
	for path, expected := range map[string]string{"output.0.content.0.text": "first", "output.0.content.1.text": "second", "output.1.arguments": "ab", "output.1.call_id": "c1", "status": "completed"} {
		require.Equal(t, expected, res.Get("response."+path).String(), fmt.Sprint(path))
	}
}

type codexUpgradeRequiredDialer struct{ calls int }

func (d *codexUpgradeRequiredDialer) Dial(context.Context, string, http.Header, string) (openAIWSClientConn, int, http.Header, error) {
	d.calls++
	return nil, http.StatusUpgradeRequired, nil, errors.New("upstream requires HTTP")
}

func TestCodexOAuthDispatch_ForwardHandshakeFallback(t *testing.T) {
	for _, test := range []struct {
		name                      string
		expectedError, clientWarm bool
	}{
		{name: "independent request"}, {name: "connection reset after HTTP submission", expectedError: true}, {name: "explicit prewarm never becomes inference", clientWarm: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := newOpenAIWSV2TestConfig()
			cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 1
			pool := newOpenAIWSConnPool(cfg)
			t.Cleanup(pool.Close)
			dial := &codexUpgradeRequiredDialer{}
			pool.setClientDialerForTest(dial)
			up := &httpUpstreamRecorder{resp: &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": []string{"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("event: response.completed\ndata: {\"type\":\"response.completed\",\"response\":{\"id\":\"resp_http\",\"status\":\"completed\",\"output\":[{\"type\":\"message\",\"content\":[{\"type\":\"output_text\",\"text\":\"yes\"}]}],\"usage\":{\"input_tokens\":1,\"output_tokens\":1}}}\n\n"))}}
			if test.expectedError {
				up.err = io.ErrUnexpectedEOF
			}
			s := &OpenAIGatewayService{cfg: cfg, openaiWSPool: pool, toolCorrector: NewCodexToolCorrector(), cache: &stubGatewayCache{}, httpUpstream: up}
			account := &Account{ID: 99, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 1, Credentials: map[string]any{"access_token": "synthetic"}}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			ctx := context.WithValue(context.Background(), codexOAuthSettingKey{}, codexOAuthOn)
			c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil).WithContext(ctx)
			SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
			request := []byte(`{"model":"gpt-5.5","input":"a question"}`)
			if test.clientWarm {
				SetOpenAIClientTransport(c, OpenAIClientTransportWS)
				request = []byte(`{"model":"gpt-5.5","input":"a question","generate":false}`)
			}
			c.Set(codexTurnKey, &codexTurn{scope: "synthetic"})
			res, err := s.Forward(ctx, c, account, request)
			require.Equal(t, 1, dial.calls, "forward error: %v", err)
			if test.clientWarm {
				require.ErrorIs(t, err, errCodexOAuthPrewarmRequiresWebsocket)
				require.Empty(t, up.requests)
				return
			}
			require.Len(t, up.requests, 1)
			if test.expectedError {
				require.ErrorIs(t, err, ErrCodexUpstreamExecutionUncertain)
				return
			}
			require.NoError(t, err)
			require.Equal(t, OpenAIUpstreamTransportHTTPSSE, res.ActualUpstreamTransport)
			require.Equal(t, "response.completed", res.UpstreamTerminalEvent)
			require.Equal(t, "resp_http", res.ResponseID)
		})
	}
}

func TestCodexOAuthDispatch_ExplicitRejection(t *testing.T) {
	const ordinary = `{"model":"gpt-5.5","input":"hello"}`
	const withTools = `{"model":"gpt-5.5","tools":[{"type":"function","name":"echo","parameters":{"type":"object"}}],"input":"hello"}`
	const tooLarge = `{"type":"error","error":{"code":"websocket_message_too_large","type":"invalid_request_error","message":"refused frame"}}`
	const quota = `{"type":"codex.rate_limits","rate_limits":{"primary":{"used_percent":1}}}`
	const rateLimited = `{"type":"error","error":{"code":"rate_limit_exceeded","type":"rate_limit_error","message":"rate limited"}}`
	for _, tc := range []struct {
		name, request string
		events        []string
		prewarm       bool
		httpCalls     int
		err           error
	}{
		{"internal prewarm refused before business", ordinary, []string{tooLarge}, true, 1, nil},
		{"unaccepted create refused without prewarm", withTools, []string{tooLarge}, false, 1, nil},
		{"unbound quota can precede refusal", withTools, []string{quota, tooLarge}, false, 1, nil},
		{"unbound quota can precede rate limit", withTools, []string{quota, rateLimited}, false, 0, &UpstreamFailoverError{StatusCode: http.StatusTooManyRequests}},
		{"accepted create never retries", withTools, []string{`{"type":"response.created","response":{"id":"resp_started"}}`, tooLarge}, false, 0, ErrCodexUpstreamExecutionUncertain},
		{"accepted create never fails over on rate limit", withTools, []string{quota, `{"type":"response.created","response":{"id":"resp_started"}}`, rateLimited}, false, 0, ErrCodexUpstreamExecutionUncertain},
		{"queued create never retries", withTools, []string{quota, `{"type":"response.queued"}`, tooLarge}, false, 0, ErrCodexUpstreamExecutionUncertain},
		{"unknown typed frame may acknowledge create", withTools, []string{`{"type":"other.event"}`, tooLarge}, false, 0, ErrCodexUpstreamExecutionUncertain},
		{"unknown untyped frame may acknowledge create", withTools, []string{`{"event":"other"}`, tooLarge}, false, 0, ErrCodexUpstreamExecutionUncertain},
		{"bound quota may acknowledge create", withTools, []string{`{"type":"codex.rate_limits","response_id":"resp_started"}`, tooLarge}, false, 0, ErrCodexUpstreamExecutionUncertain},
		{"error bound to another response never retries", withTools, []string{`{"type":"error","response_id":"resp_other","error":{"code":"websocket_request_too_large"}}`}, false, 0, ErrCodexUpstreamExecutionUncertain},
		{"explicit prewarm never becomes inference", `{"model":"gpt-5.5","input":"hello","generate":false}`, []string{tooLarge}, true, 0, errCodexOAuthMessageTooLarge},
		{"delta cannot move to HTTP", `{"model":"gpt-5.5","previous_response_id":"resp_parent","input":"delta"}`, []string{tooLarge}, false, 0, errCodexExpired},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := newOpenAIWSV2TestConfig()
			pool := newOpenAIWSConnPool(cfg)
			t.Cleanup(pool.Close)
			conn := &openAIWSCaptureConn{}
			parent := gjson.Get(tc.request, "previous_response_id").String()
			if parent != "" {
				conn.events = append(conn.events, []byte(`{"type":"response.completed","response":{"id":"resp_parent","status":"completed","output":[]}}`))
			}
			for _, event := range tc.events {
				conn.events = append(conn.events, []byte(event))
			}
			pool.setClientDialerForTest(&openAIWSCaptureDialer{conn: conn})
			up := &httpUpstreamRecorder{resp: &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: " + `{"type":"response.completed","response":{"id":"resp_http","status":"completed","output":[]}}` + "\n\n"))}}
			s := &OpenAIGatewayService{cfg: cfg, openaiWSPool: pool, toolCorrector: NewCodexToolCorrector(), cache: &stubGatewayCache{}, httpUpstream: up}
			account := &Account{ID: 99, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 1, Credentials: map[string]any{"access_token": "synthetic"}}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			ctx := WithOpenAIModelDispatchBudget(context.WithValue(context.Background(), codexOAuthSettingKey{}, codexOAuthOn))
			c.Request = httptest.NewRequest(http.MethodGet, "/v1/responses", nil).WithContext(ctx)
			SetOpenAIClientTransport(c, OpenAIClientTransportWS)
			key := &APIKey{ID: 12, UserID: 20}
			if parent != "" {
				first, _ := gin.CreateTestContext(httptest.NewRecorder())
				first.Request = c.Request
				SetOpenAIClientTransport(first, OpenAIClientTransportWS)
				require.NoError(t, s.BeginCodexOAuthTurn(ctx, first, key, key.UserID, []byte(withTools), true))
				_, err := s.Forward(ctx, first, account, []byte(withTools))
				require.NoError(t, err)
				c.Set(codexTurnKey, currentCodexTurn(first))
			}
			require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, []byte(tc.request), true))
			res, err := s.Forward(ctx, c, account, []byte(tc.request))
			if expectedFailover, ok := tc.err.(*UpstreamFailoverError); ok {
				var failover *UpstreamFailoverError
				require.ErrorAs(t, err, &failover)
				require.Equal(t, expectedFailover.StatusCode, failover.StatusCode)
			} else {
				require.ErrorIs(t, err, tc.err)
			}
			if parent != "" {
				require.Len(t, conn.writes, 2)
				require.Equal(t, parent, conn.writes[1]["previous_response_id"])
			} else {
				require.Len(t, conn.writes, 1)
			}
			generate, present := conn.writes[len(conn.writes)-1]["generate"].(bool)
			require.Equal(t, tc.prewarm, present && !generate)
			require.Len(t, up.requests, tc.httpCalls)
			if tc.httpCalls != 0 {
				require.Equal(t, OpenAIUpstreamTransportHTTPSSE, res.ActualUpstreamTransport)
				require.Equal(t, "resp_http", res.ResponseID)
			}
		})
	}
}

func TestCodexOAuthDispatch_WSFailureDiagnostics(t *testing.T) {
	const request = `{"model":"gpt-5.5","tools":[{"type":"function","name":"echo","parameters":{"type":"object"}}],"input":"private-prompt"}`
	for _, tc := range []struct {
		name, prior, errorFrame              string
		accepted, shape, class, code, status string
		errorType, acceptance                string
		responseRef                          bool
	}{
		{
			name:       "accepted nested overload",
			prior:      `{"type":"response.created","response":{"id":"private-response"}}`,
			errorFrame: `{"type":"error","status":503,"response_id":"private-response","error":{"code":"server_is_overloaded","type":"service_unavailable_error","message":"private-message"}}`,
			accepted:   "response.created", shape: "nested", class: "capacity_shed", code: "server_is_overloaded", status: "503",
			errorType: "service_unavailable_error", acceptance: "response_event", responseRef: true,
		},
		{
			name:       "message-only overload with unknown top-level tokens",
			prior:      `{"type":"response.queued"}`,
			errorFrame: `{"type":"error","status":503.5,"status_code":"503","code":"private-code","error_type":"private-type","message":"Our servers are currently overloaded. Please try again later. private-message"}`,
			shape:      "top_level", class: "capacity_shed", code: "other",
			errorType: "other", acceptance: "earlier_frame",
		},
		{
			name:       "error frame reference only",
			errorFrame: `{"type":"error","response":{"id":"private-response"},"message":"private-message","error":{"code":"websocket_request_too_large","status_code":413}}`,
			shape:      "mixed", class: "message_too_large", code: "websocket_request_too_large", status: "413",
			acceptance: "error_response_reference", responseRef: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			core, logs := observer.New(zap.InfoLevel)
			ctx := logger.IntoContext(context.Background(), zap.New(core))
			ctx = WithOpenAIModelDispatchBudget(context.WithValue(ctx, codexOAuthSettingKey{}, codexOAuthOn))
			cfg := newOpenAIWSV2TestConfig()
			pool := newOpenAIWSConnPool(cfg)
			t.Cleanup(pool.Close)
			conn := &openAIWSCaptureConn{events: [][]byte{[]byte(`{"type":"codex.rate_limits"}`)}}
			if tc.prior != "" {
				conn.events = append(conn.events, []byte(tc.prior))
			}
			conn.events = append(conn.events, []byte(tc.errorFrame))
			pool.setClientDialerForTest(&openAIWSCaptureDialer{conn: conn})
			s := &OpenAIGatewayService{cfg: cfg, openaiWSPool: pool, toolCorrector: NewCodexToolCorrector(), cache: &stubGatewayCache{}}
			account := &Account{ID: 99, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 1, Credentials: map[string]any{"access_token": "private-token"}}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest(http.MethodGet, "/v1/responses", nil).WithContext(ctx)
			SetOpenAIClientTransport(c, OpenAIClientTransportWS)
			key := &APIKey{ID: 12, UserID: 20}
			require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, []byte(request), true))
			_, err := s.Forward(ctx, c, account, []byte(request))
			require.ErrorIs(t, err, ErrCodexUpstreamExecutionUncertain)
			require.Len(t, conn.writes, 1)
			entries := logs.FilterMessage("openai.codex_oauth.forward").All()
			require.Len(t, entries, 1)
			fields := entries[0].ContextMap()
			require.Equal(t, "upstream_error", fields["ws_failure_stage"])
			require.Equal(t, "execution_uncertain", fields["outcome"])
			require.Equal(t, tc.accepted, fields["ws_accepted_frame"])
			require.Equal(t, tc.accepted != "", fields["ws_accepted"])
			require.Equal(t, tc.shape, fields["ws_error_shape"])
			require.Equal(t, tc.class, fields["ws_error_class"])
			require.Equal(t, tc.code, fields["ws_error_code"])
			require.Equal(t, tc.errorType, fields["ws_error_type"])
			require.Equal(t, tc.acceptance, fields["ws_error_acceptance"])
			require.Equal(t, tc.responseRef, fields["ws_error_has_response_reference"])
			if tc.status == "" {
				require.NotContains(t, fields, "ws_error_status")
			} else {
				require.Equal(t, tc.status, fmt.Sprint(fields["ws_error_status"]))
			}
			require.NotContains(t, fmt.Sprint(fields), "private-")
		})
	}
}

type codexTransientDialer struct {
	conn  *openAIWSCaptureConn
	calls int
}

func (d *codexTransientDialer) Dial(context.Context, string, http.Header, string) (openAIWSClientConn, int, http.Header, error) {
	d.calls++
	if d.calls == 1 {
		return nil, 503, nil, errors.New("temporary handshake failure before create")
	}
	return d.conn, 0, nil, nil
}
func TestCodexOAuthDispatch_RetriesBeforeCreationOnly(t *testing.T) {
	cfg := newOpenAIWSV2TestConfig()
	cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 1
	cfg.Gateway.OpenAIWS.RetryBackoffInitialMS = 1
	pool := newOpenAIWSConnPool(cfg)
	t.Cleanup(pool.Close)
	conn := &openAIWSCaptureConn{events: [][]byte{
		[]byte(`{"type":"response.completed","response":{"id":"resp_pre","status":"completed","output":[]}}`),
		[]byte(`{"type":"response.completed","response":{"id":"resp_real","status":"completed","output":[],"usage":{"input_tokens":2,"output_tokens":5}}}`),
	}}
	dial := &codexTransientDialer{conn: conn}
	pool.setClientDialerForTest(dial)
	up := &httpUpstreamRecorder{}
	s := &OpenAIGatewayService{cfg: cfg, openaiWSPool: pool, toolCorrector: NewCodexToolCorrector(), cache: &stubGatewayCache{}, httpUpstream: up}
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	ctx := context.WithValue(context.Background(), codexOAuthSettingKey{}, codexOAuthOn)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil).WithContext(ctx)
	SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
	c.Set(codexTurnKey, &codexTurn{scope: "synthetic"})
	account := &Account{ID: 99, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Concurrency: 1, Credentials: map[string]any{"access_token": "synthetic"}}
	result, err := s.Forward(ctx, c, account, []byte(`{"model":"gpt-5.5","input":"a question"}`))
	require.NoError(t, err)
	require.Equal(t, 2, dial.calls)
	require.Len(t, conn.writes, 2)
	require.Equal(t, false, conn.writes[0]["generate"])
	require.Equal(t, "resp_real", result.ResponseID)
	require.Empty(t, up.requests)
}

type codexCancelWarmConn struct {
	openAIWSCaptureConn
	warm chan struct{}
}

func (c *codexCancelWarmConn) WriteJSON(ctx context.Context, v any) error {
	err := c.openAIWSCaptureConn.WriteJSON(ctx, v)
	if err == nil {
		select {
		case c.warm <- struct{}{}:
		default:
		}
	}
	return err
}

type codexIngressTestDialer struct{ conn openAIWSClientConn }

func (d codexIngressTestDialer) Dial(context.Context, string, http.Header, string) (openAIWSClientConn, int, http.Header, error) {
	return d.conn, 0, nil, nil
}

func TestCodexOAuthIngress_DisconnectStopsDispatch(t *testing.T) {
	cfg := newOpenAIWSV2TestConfig()
	cfg.Gateway.OpenAIWS.MaxConnsPerAccount = 1
	pool := newOpenAIWSConnPool(cfg)
	t.Cleanup(pool.Close)
	fake := &codexCancelWarmConn{
		openAIWSCaptureConn: openAIWSCaptureConn{readDelays: []time.Duration{5 * time.Second}, events: [][]byte{[]byte(`{"type":"response.completed","response":{"status":"completed","id":"resp_warm","output":[]}}`)}},
		warm:                make(chan struct{}, 1),
	}
	pool.setClientDialerForTest(codexIngressTestDialer{fake})
	s := &OpenAIGatewayService{cfg: cfg, openaiWSPool: pool, toolCorrector: NewCodexToolCorrector(), cache: &stubGatewayCache{}, httpUpstream: &httpUpstreamRecorder{}}
	account := &Account{ID: 99, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Concurrency: 1, Credentials: map[string]any{"access_token": "synthetic"}}
	finished := make(chan error, 1)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			finished <- err
			return
		}
		defer conn.CloseNow()
		ctx := context.WithValue(r.Context(), codexOAuthSettingKey{}, codexOAuthOn)
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		c.Request = r.WithContext(ctx)
		SetOpenAIClientTransport(c, OpenAIClientTransportWS)
		c.Set(codexTurnKey, &codexTurn{scope: "synthetic"})
		_, first, err := conn.Read(ctx)
		if err == nil {
			err = s.ProxyResponsesWebSocketFromClient(ctx, c, conn, account, "synthetic", first, nil)
		}
		finished <- err
	}))
	defer server.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	client, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
	require.NoError(t, err)
	defer client.CloseNow()
	require.NoError(t, client.Write(ctx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.5","input":"test"}`)))
	select {
	case <-fake.warm:
	case err := <-finished:
		t.Fatalf("exited before warmup: %v", err)
	case <-ctx.Done():
		t.Fatal("warmup never sent")
	}
	require.NoError(t, client.CloseNow())
	select {
	case <-finished:
	case <-ctx.Done():
		t.Fatal("waiting for upstream after client disconnected")
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	require.Len(t, fake.writes, 1)
	require.Equal(t, false, fake.writes[0]["generate"])
}
