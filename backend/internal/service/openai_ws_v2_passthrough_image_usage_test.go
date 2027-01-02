package service

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

// The billed turn result of a WS passthrough image generation must carry the
// image input tokens and the tool_usage.image_gen backfill, as HTTP does.
func TestOpenAIWSPassthroughTurnResultCarriesImageUsage(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cfg := &config.Config{}
	cfg.Security.URLAllowlist.Enabled = false
	cfg.Security.URLAllowlist.AllowInsecureHTTP = true
	cfg.Gateway.OpenAIWS.Enabled = true
	cfg.Gateway.OpenAIWS.APIKeyEnabled = true
	cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2 = true
	cfg.Gateway.OpenAIWS.ModeRouterV2Enabled = true
	cfg.Gateway.OpenAIWS.IngressModeDefault = OpenAIWSIngressModeCtxPool
	cfg.Gateway.OpenAIWS.DialTimeoutSeconds = 3
	cfg.Gateway.OpenAIWS.ReadTimeoutSeconds = 3
	cfg.Gateway.OpenAIWS.WriteTimeoutSeconds = 3

	upstreamConn := &openAIWSCaptureConn{
		events: [][]byte{
			[]byte(`{"type":"response.completed","response":{"id":"resp_ws_image","model":"gpt-5.4","output":[{"id":"ig_ws_1","type":"image_generation_call","status":"completed","result":"final-image"}],"usage":{"input_tokens":120,"output_tokens":70,"input_tokens_details":{"image_tokens":40}},"tool_usage":{"image_gen":{"input_tokens_details":{"image_tokens":900},"output_tokens_details":{"image_tokens":55}}}}}`),
		},
	}
	svc := &OpenAIGatewayService{
		cfg:                       cfg,
		httpUpstream:              &httpUpstreamRecorder{},
		cache:                     &stubGatewayCache{},
		openaiWSResolver:          NewOpenAIWSProtocolResolver(cfg),
		toolCorrector:             NewCodexToolCorrector(),
		openaiWSPassthroughDialer: &openAIWSCaptureDialer{conn: upstreamConn},
	}
	account := &Account{
		ID: 453, Name: "openai-ws-image-usage", Platform: PlatformOpenAI, Type: AccountTypeAPIKey,
		Status: StatusActive, Schedulable: true, Concurrency: 1,
		Credentials: map[string]any{"api_key": "sk-test"},
		Extra:       map[string]any{"openai_apikey_responses_websockets_v2_mode": OpenAIWSIngressModePassthrough},
	}

	resultCh := make(chan *OpenAIForwardResult, 1)
	hooks := &OpenAIWSIngressHooks{
		AfterTurn: func(_ int, result *OpenAIForwardResult, turnErr error) {
			if turnErr == nil && result != nil {
				resultCh <- result
			}
		},
	}
	wsServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := coderws.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer func() { _ = conn.CloseNow() }()
		ginCtx, _ := gin.CreateTestContext(httptest.NewRecorder())
		ginCtx.Request = r.Clone(r.Context())
		readCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		_, firstMessage, readErr := conn.Read(readCtx)
		cancel()
		if readErr != nil {
			return
		}
		_ = svc.ProxyResponsesWebSocketFromClient(r.Context(), ginCtx, conn, account, "sk-test", firstMessage, hooks)
	}))
	defer wsServer.Close()

	dialCtx, cancelDial := context.WithTimeout(context.Background(), 3*time.Second)
	clientConn, _, err := coderws.Dial(dialCtx, "ws"+strings.TrimPrefix(wsServer.URL, "http"), nil)
	cancelDial()
	require.NoError(t, err)
	defer func() { _ = clientConn.CloseNow() }()

	writeCtx, cancelWrite := context.WithTimeout(context.Background(), 3*time.Second)
	require.NoError(t, clientConn.Write(writeCtx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.4","tools":[{"type":"image_generation"}],"input":"draw"}`)))
	cancelWrite()
	readCtx, cancelRead := context.WithTimeout(context.Background(), 3*time.Second)
	_, _, readErr := clientConn.Read(readCtx)
	cancelRead()
	require.NoError(t, readErr)
	_ = clientConn.Close(coderws.StatusNormalClosure, "done")

	select {
	case result := <-resultCh:
		require.Equal(t, 120, result.Usage.InputTokens)
		require.Equal(t, 40, result.Usage.ImageInputTokens, "usage image input wins over the hosted tool breakdown")
		require.Equal(t, 55, result.Usage.ImageOutputTokens, "tool_usage.image_gen fills the missing image output counter")
	case <-time.After(5 * time.Second):
		t.Fatal("passthrough turn result was not reported")
	}
}

func TestOpenAIWSPassthroughInterruptedTurnAccountsOnlyDeliveredImages(t *testing.T) {
	gin.SetMode(gin.TestMode)
	for _, tc := range []struct {
		name, responseID string
		sendImage        bool
	}{
		{"delivered", "resp_second", true},
		{"preview_only", "resp_second", false},
		{"missing_id", "", true},
		{"previous_id", "resp_first", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			defer cancel()
			upstream := newStagedPassthroughConn()
			svc := newPassthroughLifecycleService(passthroughLifecycleConfig(), upstream)
			type callback struct {
				turn   int
				result *OpenAIForwardResult
				err    error
			}
			var turns []callback
			server, done := startPassthroughLifecycleServerWithHooks(t, ctx, svc, passthroughLifecycleAccount(), func(*gin.Context) *OpenAIWSIngressHooks {
				return &OpenAIWSIngressHooks{AfterTurn: func(turn int, result *OpenAIForwardResult, err error) {
					turns = append(turns, callback{turn, result, err})
				}}
			})
			defer server.Close()
			client := dialPassthroughLifecycleClient(t, server)
			defer client.CloseNow()
			send := func(payload string) {
				t.Helper()
				upstream.Send(payload)
				got, err := readPassthroughLifecycleFrame(t, client, 2*time.Second)
				require.NoError(t, err)
				require.JSONEq(t, payload, string(got))
			}
			requirePassthroughUpstreamWrite(t, upstream, time.Second)
			send(`{"type":"response.completed","response":{"id":"resp_first","model":"gpt-5.1","usage":{"input_tokens":10,"output_tokens":12},"output":[{"type":"image_generation_call","id":"img_first","size":"1024x1024","result":"first"}]}}`)
			require.NoError(t, client.Write(ctx, coderws.MessageText, []byte(`{"type":"response.create","model":"gpt-5.4","input":"second"}`)))
			requirePassthroughUpstreamWrite(t, upstream, time.Second)
			send(`{"type":"response.created","response":{"id":"` + tc.responseID + `","model":"gpt-5.4"}}`)
			send(`{"type":"response.image_generation_call.partial_image","partial_image_index":0,"partial_image_b64":"preview"}`)
			if tc.sendImage {
				send(`{"type":"response.output_item.done","item":{"id":"img_second","type":"image_generation_call","status":"completed","size":"2048x2048","result":"second"}}`)
			}
			upstream.Fail(io.EOF)
			_, err := readPassthroughLifecycleFrame(t, client, 2*time.Second)
			require.Error(t, err)
			select {
			case err := <-done:
				require.Error(t, err)
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.Len(t, turns, 2)
			require.NoError(t, turns[0].err)
			require.Equal(t, 1, turns[0].result.ImageCount)
			require.Equal(t, 2, turns[1].turn)
			require.Error(t, turns[1].err)
			partial := turns[1].result
			if !tc.sendImage || tc.responseID != "resp_second" {
				require.Nil(t, partial)
				return
			}
			require.NotNil(t, partial)
			require.Equal(t, "resp_second", partial.RequestID)
			require.Equal(t, "gpt-5.4", partial.Model)
			require.Equal(t, 1, partial.ImageCount)
			require.Equal(t, []string{"2048x2048"}, partial.ImageOutputSizes)
			require.Zero(t, partial.Usage)
			require.False(t, partial.SucceededForScheduling())
		})
	}
}
