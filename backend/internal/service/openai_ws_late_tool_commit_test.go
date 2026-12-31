//go:build unit

package service

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestWSReconnectLateToolCommit(t *testing.T) {
	ctx := t.Context()
	group := int64(7)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "/", nil)
	c.Set("api_key", &APIKey{ID: 15, GroupID: &group})
	c.Request.Header.Set("thread-id", "main")
	cfg := newWSFailLoudTestConfig()
	cfg.Gateway.OpenAIWS.NativeReconnectEnabled = true
	const frame = `{"type":"response.create","model":"gpt-5.1","store":false,"client_metadata":{"x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"first\"}"},"input":[{"role":"user","content":"go"},` + wsPinnedTool + `,{"type":"function_call_output","call_id":"old","output":"saved"}]}`
	proof := make(openAIWSReconnectBatch)
	require.True(t, proof.add(gjson.Parse(wsPinnedTool)))
	batch := proof.confirm("first", gjson.Parse("["+wsPinnedTool+"]"))
	require.NotEmpty(t, batch)
	active := &wsRouteTestCache{route: OpenAIWSSessionRoute{AccountID: 901, RouteID: 42, Revision: "native/901:42/done"}}
	svc := &OpenAIGatewayService{cfg: cfg, cache: active}
	store := svc.getOpenAIWSStateStore().(*defaultOpenAIWSStateStore)
	scope, _ := resolveOpenAIWSExecutionScope(c, []byte(frame), 15)
	key := openAIWSSessionPreemptKey{group, 15, scope}
	g, err := svc.readNativeWSRoute(ctx, store, key, "901:42")
	require.NoError(t, err)
	require.NoError(t, g.claim(ctx, "native"))
	require.NoError(t, g.beforeWrite(ctx, false, "first"))
	before := g.current
	require.NoError(t, g.complete(ctx, "old", "state", batch))
	committed := g.current
	committed.Owner = ""
	for _, name := range []string{"same write completed", "other write", "changed tool", "same user input", "different owner", "stopped", "lost cache", "changed binding", "unreleased", "released without commit", "mismatched batch", "cancelled"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			cur, next, input := before, committed, frame
			switch name {
			case "other write":
				next.Revision = "native/901:42/other/tools/" + batch
			case "changed tool":
				input = strings.Replace(frame, "edit", "send", 1)
			case "same user input":
				input = strings.Replace(frame, ","+wsPinnedTool+`,{"type":"function_call_output","call_id":"old","output":"saved"}`, "", 1)
			case "different owner":
				next.Owner = "native/901:42/other"
			case "stopped":
				cur.Revision = strings.Replace(cur.Revision, "/turn/", "/interrupted/", 1)
			case "changed binding":
				next.RouteID++
			case "unreleased":
				next.Owner = before.Owner
			case "released without commit":
				next = before
				next.Owner = ""
			case "mismatched batch":
				next.Revision += "00"
			case "cancelled":
				cancel()
			}
			cache := &wsDrainingRouteCache{first: cur, next: next, fail: name == "lost cache"}
			cache.route = next
			gateway := &OpenAIGatewayService{cfg: cfg, cache: cache}
			prepared, err := gateway.WithOpenAIWSReconnectRoute(ctx, c, []byte(input))
			r := openAIWSReconnectFromContext(prepared)
			if name != "same write completed" {
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				require.NotErrorIs(t, err, ErrOpenAIWSFreshTurnNotSent)
				require.Nil(t, r)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, r)
			require.True(t, r.matches(key, committed, "901:42"))
			require.False(t, r.matches(key, committed, "902:43"))
			require.False(t, r.canMove())
			one, err := gateway.readNativeWSRoute(prepared, r.store, key, "901:42")
			require.NoError(t, err)
			two, err := gateway.readNativeWSRoute(prepared, r.store, key, "901:42")
			require.NoError(t, err)
			require.NoError(t, one.claim(prepared, "native"))
			require.ErrorIs(t, two.claim(prepared, "native"), ErrOpenAIWSReconnectRejected)
			require.NoError(t, one.beforeWrite(prepared, false, "first"))
		})
	}
}
