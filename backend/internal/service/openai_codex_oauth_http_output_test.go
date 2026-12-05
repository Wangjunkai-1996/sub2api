//go:build unit

package service

import (
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestCodexOAuthHTTPFallbackDelivery(t *testing.T) {
	terminal := `{"type":"response.completed","response":{"id":"resp_one","status":"completed","output":[{"type":"message","id":"m","content":[{"type":"output_text","text":"first"}]}],"usage":{"input_tokens":11,"output_tokens":5}}}`
	sse := "data: " + `{"type":"response.output_text.delta","item_id":"m","output_index":0,"content_index":1,"delta":"second"}` + "\n\n" +
		"data: " + `{"type":"response.output_item.added","output_index":1,"item":{"id":"fc","type":"function_call","call_id":"c","name":"read","arguments":""}}` + "\n\n" +
		"data: " + `{"type":"response.function_call_arguments.delta","item_id":"fc","output_index":1,"delta":"{}"}` + "\n\n" +
		"data: " + terminal + "\n\n"
	for _, mode := range []string{"sse to json", "json failed receipt", "sse to json failed receipt", "stream failed receipt"} {
		t.Run(mode, func(t *testing.T) {
			s, key, account := newCodexSessionTest()
			c := codexTestRequest(53, "window")
			rec := httptest.NewRecorder()
			w, _ := gin.CreateTestContext(rec)
			c.Writer = w.Writer
			ctx := c.Request.Context()
			require.NoError(t, s.BeginCodexOAuthTurn(ctx, c, key, key.UserID, []byte(`{"input":[]}`), false))
			_, err := s.prepareCodexOAuthTurn(ctx, c, account, []byte(`{"model":"gpt-5.1","input":[]}`), "")
			require.NoError(t, err)
			state := &codexOAuthHTTPOutput{}
			c.Set(codexOAuthHTTPOutputKey, state)
			defer state.output.close()
			fail := strings.Contains(mode, "failed")
			if fail {
				store := s.cache.(*codexSessionTestCache)
				store.state[currentCodexTurn(c).nodeKey("resp_one")] = "conflict"
			}
			resp := &http.Response{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(sse))}
			requestID := ""
			var usage *OpenAIUsage
			if mode == "stream failed receipt" {
				res, e := s.handleStreamingResponse(ctx, resp, c, account, time.Now(), "gpt-5.1", "gpt-5.1")
				require.NotNil(t, res)
				usage, requestID, err = res.usage, res.responseID, e
			} else {
				if mode == "json failed receipt" {
					resp.Body = io.NopCloser(strings.NewReader(gjson.Get(terminal, "response").Raw))
					resp.Header.Set("Content-Type", "application/json")
				}
				res, e := s.handleNonStreamingResponseWithGuard(ctx, resp, c, account, "gpt-5.1", "gpt-5.1", nil)
				require.NotNil(t, res)
				usage, requestID, err = res.usage, res.responseID, e
			}
			require.Equal(t, "resp_one", requestID)
			require.Equal(t, 11, usage.InputTokens)
			require.Equal(t, 5, usage.OutputTokens)
			if fail {
				require.ErrorIs(t, err, errCodexState)
				require.NotContains(t, rec.Body.String(), "response.completed")
				return
			}
			require.NoError(t, err)
			for path, want := range map[string]string{"output.0.content.0.text": "first", "output.0.content.1.text": "second", "output.1.call_id": "c", "output.1.arguments": "{}"} {
				require.Equal(t, want, gjson.Get(rec.Body.String(), path).String(), fmt.Sprint(path))
			}
		})
	}
}
