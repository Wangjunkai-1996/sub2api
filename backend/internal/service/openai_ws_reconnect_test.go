//go:build unit

package service

import (
	"context"
	"errors"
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

// Keep the simulated owner separate from the durable route so the normal
// preemption release and refresh methods can exercise both lifetimes.
type wsRouteTestCache struct {
	openAIWSSessionPreemptCacheStub
	route OpenAIWSSessionRoute
}

func (c *wsRouteTestCache) ReadOpenAIWSSessionRoute(_ context.Context, group int64, keys OpenAIWSSessionRouteKeys) (OpenAIWSSessionRoute, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.route
	r.Owner = string(c.owners[c.key(group, keys.OwnerWindow)])
	return r, nil
}

func (c *wsRouteTestCache) CompareAndSwapOpenAIWSSessionRoute(_ context.Context, group int64, keys OpenAIWSSessionRouteKeys, old, next OpenAIWSSessionRoute, _ time.Duration) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := c.key(group, keys.OwnerWindow)
	cur := c.route
	cur.Owner = string(c.owners[key])
	if cur != old {
		return false, nil
	}
	if keys.OwnerWindow != "" {
		if c.owners == nil {
			c.owners = make(map[string][]byte)
		}
		c.owners[key] = []byte(next.Owner)
	}
	next.Owner = ""
	c.route = next
	return true, nil
}

func TestWSReconnectInFlight(t *testing.T) {
	ctx := context.Background()
	cache := &wsRouteTestCache{}
	store := NewOpenAIWSStateStore(nil).(*defaultOpenAIWSStateStore)
	store.routes = cache
	svc := &OpenAIGatewayService{cache: cache}
	key := openAIWSSessionPreemptKey{7, 15, "scope"}
	read := func(target string) *openAIWSRouteGuard {
		g, err := svc.readNativeWSRoute(ctx, store, key, target)
		require.NoError(t, err)
		return g
	}
	a := read("1:7")
	b := read("2:8")
	require.NoError(t, a.claim(ctx, "native"))
	require.ErrorIs(t, b.claim(ctx, "native"), ErrOpenAIWSReconnectRejected)
	require.ErrorIs(t, read("2:8").claim(ctx, "native"), ErrOpenAIWSReconnectRejected)
	require.NoError(t, a.beforeWrite(ctx, false, ""))
	// A disconnect before the first response leaves no successful pair.
	// Losing the owner must not turn this into a free cross-account retry.
	svc.releaseOpenAIWSSessionPreemptOwner(ctx, key, a.current.Owner)
	_, err := svc.readNativeWSRoute(ctx, store, key, "2:8")
	require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
	a = read("1:7")
	require.Empty(t, a.current.bindingID())
	require.NoError(t, a.claim(ctx, "native"))
	require.NoError(t, a.beforeWrite(ctx, false, ""))
	require.NoError(t, a.complete(ctx, "socket-A", "state-A", ""))
	svc.releaseOpenAIWSSessionPreemptOwner(ctx, key, a.current.Owner)
	b = read("2:8")
	require.NoError(t, b.claim(ctx, "native"))
	require.ErrorIs(t, read("1:7").claim(ctx, "native"), ErrOpenAIWSReconnectRejected)
	require.ErrorIs(t, read("2:8").claim(ctx, "native"), ErrOpenAIWSReconnectRejected)
	require.NoError(t, b.beforeWrite(ctx, false, ""))
	require.ErrorIs(t, a.complete(ctx, "stale", "stale", ""), ErrOpenAIWSReconnectRejected)
	require.NoError(t, b.complete(ctx, "socket-B", "state-B", ""))
	conn, state := read("2:8").localHints()
	require.Equal(t, "socket-B", conn)
	require.Equal(t, "state-B", state)
	store.BindSessionConn(7, "scope", "other", time.Minute)
	conn, state = read("2:8").localHints()
	require.Empty(t, conn)
	require.Empty(t, state)
	replacement := read("2:8")
	require.NoError(t, replacement.claim(ctx, "native"))
	require.ErrorIs(t, b.beforeWrite(ctx, false, ""), ErrOpenAIWSReconnectRejected)
	require.NoError(t, replacement.beforeWrite(ctx, false, ""))
	svc.releaseOpenAIWSSessionPreemptOwner(ctx, key, replacement.current.Owner)
	require.False(t, read("1:7").current.confirmed())
	require.Equal(t, "2:8", read("2:8").current.bindingID())
	recovered := read("2:8")
	require.NoError(t, recovered.claim(ctx, "native"))
	require.NoError(t, recovered.beforeWrite(ctx, false, ""))
	require.NoError(t, recovered.complete(ctx, "fresh", "ok", ""))
	svc.releaseOpenAIWSSessionPreemptOwner(ctx, key, recovered.current.Owner)
	require.True(t, read("1:7").current.confirmed())
	require.NoError(t, store.BindSessionEgress(ctx, 7, "scope", "2:8", time.Minute))
	require.False(t, read("1:7").current.confirmed(), "a later bridge success is not a native completion")
}

func TestWSReconnectToolTurn(t *testing.T) {
	const (
		start    = `{"type":"response.create","model":"gpt-5.4","store":false,"instructions":"local","client_metadata":{"x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"task1\"}"},`
		user     = `{"type":"message","role":"user","content":"fix and test"}`
		edit     = `{"type":"function_call","id":"fc_edit","name":"edit","call_id":"x","arguments":"{\"file\":\"a\",\"n\":1}"}`
		result   = `{"type":"function_call_output","id":"fco_edit","call_id":"x","output":"saved"}`
		testCall = `{"type":"function_call","name":"test","call_id":"y","arguments":"{}"}`
		repeat   = `{"type":"function_call","name":"edit","call_id":"z","arguments":"{ \"n\" : 1, \"file\" : \"a\" }"}`
		next     = start + `"previous_response_id":"resp_B","input":[{"type":"function_call_output","call_id":"y","output":"passed"}]}`
	)
	for _, scenario := range []string{"repeat after test", "new task", "conflicting terminal", "unconfirmed second batch", "reused ID on C", "inline attested", "inline drift"} {
		t.Run(scenario, func(t *testing.T) {
			cache := &wsRouteTestCache{openAIWSSessionPreemptCacheStub: openAIWSSessionPreemptCacheStub{GatewayCache: &stubGatewayCache{}}}
			// Independent services share only the route cache, as on a reconnect.
			connect := func(id int64, events ...string) (*coderws.Conn, *openAIWSCaptureConn, <-chan error) {
				t.Helper()
				cfg := newWSFailLoudTestConfig()
				cfg.Gateway.OpenAIWS.NativeReconnectEnabled = true
				up := &openAIWSCaptureConn{}
				for _, event := range events {
					up.events = append(up.events, []byte(event))
				}
				pool := newOpenAIWSConnPool(cfg)
				t.Cleanup(pool.Close)
				pool.setClientDialerForTest(&openAIWSCaptureDialer{conn: up})
				svc := &OpenAIGatewayService{cfg: cfg, cache: cache, openaiWSResolver: NewOpenAIWSProtocolResolver(cfg), toolCorrector: NewCodexToolCorrector(), openaiWSPool: pool}
				account := &Account{
					ID: id, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Concurrency: 2, Status: StatusActive, Schedulable: true,
					Extra:          map[string]any{"openai_oauth_responses_websockets_v2_enabled": true},
					SelectedEgress: &ResolvedAccountEgress{BindingID: StableAccountEgressBindingID(id, 7), RouteID: 7},
				}
				done := make(chan error, 1)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					group := int64(7)
					c, _ := gin.CreateTestContext(httptest.NewRecorder())
					c.Request = r
					c.Set("api_key", &APIKey{ID: 15, GroupID: &group})
					conn, err := coderws.Accept(w, r, nil)
					if err == nil {
						defer conn.CloseNow()
						ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
						defer cancel()
						_, frame, readErr := conn.Read(ctx)
						err = readErr
						if err == nil {
							err = svc.ProxyResponsesWebSocketFromClient(ctx, c, conn, account, "local", frame, nil)
						}
					}
					done <- err
				}))
				t.Cleanup(server.Close)
				client := dialOpenAIWSExecutionScopeClient(t, server.URL, "thread-test")
				t.Cleanup(func() { _ = client.CloseNow() })
				return client, up, done
			}
			terminalEdit := edit
			if scenario == "conflicting terminal" {
				terminalEdit = strings.Replace(edit, `"name":"edit"`, `"name":"other"`, 1)
			}
			if strings.HasPrefix(scenario, "inline ") {
				reason := wsPinnedReason
				if scenario == "inline drift" {
					reason = strings.Replace(reason, "opaque", "changed", 1)
				}
				a, _, done := connect(1,
					`{"type":"response.output_item.done","item":`+wsPinnedReason+`}`,
					`{"type":"response.output_item.done","item":`+edit+`}`,
					`{"type":"response.completed","response":{"id":"resp_A","output":[`+reason+`,`+edit+`]}}`)
				writeOpenAIWSExecutionScopeRequest(t, a, start+`"input":[`+user+`]}`)
				for range 2 {
					require.Equal(t, "response.output_item.done", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, a), "type").Str)
				}
				require.Equal(t, "resp_A", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, a), "response.id").Str)
				_ = a.CloseNow()
				require.NoError(t, <-done)
				_, batch, _ := strings.Cut(cache.route.Revision, "/tools/")
				if scenario == "inline drift" {
					require.Empty(t, batch)
					return
				}
				require.NotEmpty(t, batch)
				require.NotContains(t, batch, "opaque")
				full := start + `"input":[` + user + `,` + wsPinnedReason + `,` + edit + `,` + result + `]}`
				require.True(t, openAIWSPinnedToolFrame([]byte(full), batch))
				for _, drift := range []string{
					strings.Replace(full, "opaque", "other", 1),
					strings.Replace(full, wsPinnedReason+",", "", 1),
					strings.Replace(full, "saved", "", 1),
					strings.Replace(full, "task1", "task2", 1),
					strings.Replace(full, edit, repeat, 1),
				} {
					require.False(t, openAIWSPinnedToolFrame([]byte(drift), batch))
				}
				require.False(t, openAIWSIndependentFrame([]byte(full), "", batch))
				require.False(t, openAIWSIndependentFrame([]byte(strings.Replace(full, wsPinnedReason+",", "", 1)), "", batch))
				return
			}
			a, _, doneA := connect(1, `{"type":"response.output_item.done","item":`+edit+`}`, `{"type":"response.completed","response":{"id":"resp_A","output":[`+terminalEdit+`]}}`)
			writeOpenAIWSExecutionScopeRequest(t, a, start+`"input":[`+user+`]}`)
			require.Equal(t, "response.output_item.done", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, a), "type").Str)
			require.Equal(t, "resp_A", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, a), "response.id").Str)
			_ = a.CloseNow()
			require.NoError(t, <-doneA)
			events := []string{`{"type":"response.output_item.done","item":` + testCall + `}`, `{"type":"response.completed","response":{"id":"resp_B","output":[` + testCall + `]}}`}
			if scenario == "unconfirmed second batch" {
				events[1] = `{"type":"response.completed","response":{"id":"resp_B","output":[]}}`
			}
			if scenario == "new task" {
				events = append(events, `{"type":"response.completed","response":{"id":"resp_test"}}`)
			}
			events = append(events, `{"type":"response.completed","response":{"id":"resp_C","output":[`+repeat+`]}}`)
			b, up, doneB := connect(2, events...)
			writeOpenAIWSExecutionScopeRequest(t, b, start+`"input":[`+user+`,`+edit+`,`+result+`]}`)
			event := readOpenAIWSExecutionScopeEvent(t, b)
			if scenario == "conflicting terminal" {
				require.Equal(t, "full_input_required", gjson.GetBytes(event, "error.code").Str)
				require.ErrorIs(t, <-doneB, ErrOpenAIWSReconnectRejected)
				require.Empty(t, up.writes)
				return
			}
			require.Equal(t, "response.output_item.done", gjson.GetBytes(event, "type").Str)
			require.Equal(t, "resp_B", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, b), "response.id").Str)
			first := captureOpenAIWSWrite(t, up, 0)
			require.False(t, gjson.GetBytes(first, "input.1.id").Exists())
			require.Equal(t, "saved", gjson.GetBytes(first, "input.2.output").Str)
			writeOpenAIWSExecutionScopeRequest(t, b, next)
			if scenario == "new task" {
				require.Equal(t, "resp_test", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, b), "response.id").Str)
				writeOpenAIWSExecutionScopeRequest(t, b, strings.Replace(start, "task1", "task2", 1)+`"input":[`+user+`]}`)
				require.Equal(t, "z", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, b), "response.output.0.call_id").Str)
				_ = b.CloseNow()
				require.NoError(t, <-doneB)
			} else {
				last := readOpenAIWSExecutionScopeEvent(t, b)
				require.Equal(t, "tool_replay_blocked", gjson.GetBytes(last, "response.incomplete_details.reason").Str)
				require.NotContains(t, string(last), "call_id")
				require.ErrorIs(t, <-doneB, ErrOpenAIWSReconnectRejected)
				// A duplicate edit was withheld on B's second step. Only the
				// confirmed test batch on B can now support a new task on C.
				again := strings.Replace(testCall, `"y"`, `"fresh"`, 1)
				if scenario == "reused ID on C" {
					again = testCall
				}
				third, upC, doneC := connect(3, `{"type":"response.completed","response":{"id":"resp_D","output":[`+again+`]}}`)
				followup := strings.Replace(start, "task1", "task2", 1) + `"input":[` + user + `,` + edit + `,` + result + `,` + testCall + `,{"type":"function_call_output","call_id":"y","output":"passed"},{"type":"message","role":"user","content":"what did the tests show?"}]}`
				writeOpenAIWSExecutionScopeRequest(t, third, followup)
				out := readOpenAIWSExecutionScopeEvent(t, third)
				_ = third.CloseNow()
				errC := <-doneC
				if scenario == "unconfirmed second batch" {
					require.Equal(t, "full_input_required", gjson.GetBytes(out, "error.code").Str)
					require.ErrorIs(t, errC, ErrOpenAIWSReconnectRejected)
					require.Empty(t, upC.writes)
				} else if scenario == "reused ID on C" {
					require.Equal(t, "tool_replay_blocked", gjson.GetBytes(out, "response.incomplete_details.reason").Str)
					require.ErrorIs(t, errC, ErrOpenAIWSReconnectRejected)
				} else {
					require.Equal(t, "resp_D", gjson.GetBytes(out, "response.id").Str)
					require.Equal(t, "fresh", gjson.GetBytes(out, "response.output.0.call_id").Str)
					require.NoError(t, errC)
					require.Len(t, upC.writes, 1)
				}
			}
		})
	}
}

func TestWSReconnectNative(t *testing.T) {
	const request = `{"type":"response.create","model":"gpt-5.1","store":false,"instructions":"do this","input":[{"role":"user","content":"test"},{"role":"assistant","content":"done"},{"role":"user","content":"next"}]}`
	const codexInput = `[{"type":"message","id":"msg_dev","role":"developer","content":[{"type":"input_text","text":"rules"}]},
		{"type":"message","id":"msg_q","role":"user","content":[{"type":"input_text","text":"test"}]},
		{"type":"message","id":"msg_a","role":"assistant","content":[{"type":"output_text","text":"done"}]},
		{"type":"message","id":"msg_next","role":"user","content":[{"type":"input_text","text":"next"}]}]`
	const codex = `{"type":"response.create","model":"gpt-5.4","store":false,"instructions":"do this","input":` + codexInput + `}`
	const toolInput = `[{"type":"message","id":"msg_q","role":"user","content":"check"},
		{"type":"function_call","id":"fc_old","call_id":"call_a","name":"read","arguments":"{\"path\":\"a\"}","status":"completed"},
		{"type":"function_call_output","id":"fco_old","call_id":"call_a","output":"data"},
		{"type":"message","role":"assistant","content":"done"},{"type":"message","role":"user","content":"next"}]`
	const tools = `{"type":"response.create","stream_id":"st","model":"gpt-5.4","store":false,"instructions":"do this","input":` + toolInput + `}`
	const newTask = `{"type":"response.create","stream_id":"st","model":"gpt-5.4","store":false,"instructions":"do this","client_metadata":{"turn_id":"task2","x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"task2\"}"},"input":` + toolInput + `}`
	const repeat = `{"type":"function_call","call_id":"call_b","name":"read","arguments":"{\"path\":\"a\"}"}`
	const repeatedItem = `{"type":"response.output_item.done","item":` + repeat + `}`
	const repeatedTerminal = `{"type":"response.completed","response":{"id":"resp_B","output":[` + repeat + `],"usage":{"input_tokens":5,"output_tokens":1}}}`
	const warmup = `{"type":"response.create","model":"gpt-5.1","store":false,"generate":false,"input":[]}`
	const complete = `{"type":"response.completed","response":{"id":"resp_B","status":"completed","usage":{"input_tokens":5,"output_tokens":1}}}`
	const warmed = `{"type":"response.completed","response":{"id":"resp_warm","status":"completed"}}`
	const reject = `{"type":"response.failed","response":{"id":"resp_err","status":"failed","error":{"type":"invalid_request_error","message":"invalid input"}}}`
	const partial = `{"type":"response.completed","response":{"id":"resp_incomplete","status":"incomplete"}}`
	const unsafe = `{"type":"response.create","stream_id":"stream-1","event_id":"evt-1","model":"gpt-5.1","store":false,"input":[{"type":"function_call_output","call_id":"x","output":"done"}]}`
	for _, tc := range []struct {
		name, old      string
		frames, events []string
		commits        bool
	}{
		{"same", "2:8", []string{request}, []string{complete}, true},
		{"codex same", "2:8", []string{codex}, []string{complete}, true},
		{"codex cross", "1:7", []string{codex}, []string{complete}, true},
		{"codex after warmup", "1:7", []string{warmup, strings.Replace(codex, `"input"`, `"previous_response_id":"resp_warm","input"`, 1)}, []string{warmed, complete}, true},
		{"tools same", "2:8", []string{tools}, []string{repeatedTerminal}, true},
		{"tools cross", "1:7", []string{tools}, []string{complete}, true},
		{"tools new task", "1:7", []string{newTask}, []string{repeatedTerminal}, true},
		{"blocked new task old ID", "1:7", []string{newTask}, []string{strings.Replace(repeatedItem, "call_b", "call_a", 1)}, false},
		{"blocked inconsistent turn", "1:7", []string{strings.Replace(newTask, "task2", "other", 1)}, []string{repeatedItem}, false},
		{"tools after warmup", "1:7", []string{warmup, strings.Replace(tools, `"input"`, `"previous_response_id":"resp_warm","input"`, 1)}, []string{warmed, complete}, true},
		{"tools new arguments", "1:7", []string{tools}, []string{strings.Replace(repeatedTerminal, `\"a\"`, `\"b\"`, 1)}, true},
		{"blocked old call ID", "1:7", []string{tools}, []string{`{"type":"response.output_item.added","item":{"type":"function_call","call_id":"call_a","name":"write","arguments":""}}`}, false},
		{"blocked repeated command", "1:7", []string{tools}, []string{repeatedItem}, false},
		{"blocked terminal output", "1:7", []string{tools}, []string{repeatedTerminal}, false},
		{"blocked lost terminal", "1:7", []string{tools}, []string{repeatedItem}, false},
		{"blocked after text", "1:7", []string{tools}, []string{repeatedItem}, false},
		{"blocked top usage", "1:7", []string{tools}, []string{repeatedItem}, false},
		{"blocked alternate tool", "1:7", []string{tools}, []string{`{"type":"response.output_item.done","item":{"type":"local_shell_call","call_id":"call_a"}}`}, false},
		{"window only", "2:8", []string{request}, []string{complete}, true},
		{"first window", "", []string{request}, []string{complete}, true},
		{"missing response socket", "2:8", []string{strings.Replace(request, `"input"`, `"previous_response_id":"resp_old_B","input"`, 1)}, nil, false},
		{"api key", "1:7", []string{request}, nil, false},
		{"untracked", "1:7", []string{request}, nil, false},
		{"account", "1:8", []string{request}, []string{complete}, true},
		{"route", "2:7", []string{request}, nil, false},
		{"disabled", "1:7", []string{request}, nil, false},
		{"legacy same", "2:8", []string{request}, []string{complete}, true},
		{"legacy cross", "1:7", []string{request}, nil, false},
		{"unversioned", "1:7", []string{request}, nil, false},
		{"unknown", "1:7", []string{request}, nil, false},
		{"retry", "1:7", []string{unsafe}, nil, false},
		{"owner busy", "1:7", []string{request}, nil, false},

		{"both", "1:7", []string{request}, []string{complete}, true},
		{"top ID", "1:7", []string{request}, []string{`{"type":"response.completed","response_id":"resp_B","response":{"status":"completed"}}`}, true},
		{"wrong ID", "1:7", []string{request}, []string{`{"type":"response.completed","response_id":"resp_foreign","response":{"id":"resp_B","status":"completed"}}`}, false},
		{"wrong stream", "1:7", []string{request}, []string{`{"type":"response.completed","stream_id":"other","response":{"id":"resp_B","status":"completed"}}`}, false},
		{"lost text", "1:7", []string{request}, []string{`{"type":"response.output_text.delta","delta":"hello"}`}, false},
		{"lost tool", "1:7", []string{request}, []string{`{"type":"response.output_item.added","item":{"type":"function_call","call_id":"c","name":"edit","arguments":"{}"}}`}, false},
		{"bound quota", "2:8", []string{request}, []string{`{"type":"error","error":{"type":"usage_limit_reached","message":"The usage limit has been reached"}}`}, false},
		{"bound failed quota", "2:8", []string{request}, []string{`{"type":"response.failed","response":{"id":"resp_B","status":"failed","error":{"code":"usage_limit_reached","message":"The usage limit has been reached","resets_in_seconds":120}}}`}, false},
		{"first 429", "1:7", []string{request}, []string{`{"type":"error","status":429,"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"Rate limit exceeded"}}`}, false},
		{"billed 429", "2:8", []string{request}, []string{`{"type":"error","status":429,"usage":{"input_tokens":42},"error":{"type":"rate_limit_error","code":"rate_limit_exceeded","message":"Rate limit exceeded"}}`}, false},
		{"failed", "1:7", []string{request}, []string{reject}, false},
		{"incomplete", "1:7", []string{request}, []string{partial}, false},
		{"warmup only", "1:7", []string{warmup}, []string{warmed}, false},
		{"warmup chain", "1:7", []string{warmup, strings.Replace(request, `"input"`, `"previous_response_id":"resp_warm","input"`, 1)}, []string{warmed, complete}, true},
		{"reused warmup ID", "1:7", []string{warmup, request}, []string{warmed, warmed}, false},
		{"unsafe after warmup", "1:7", []string{warmup, unsafe}, []string{warmed}, false},
		{"unsafe", "1:7", []string{unsafe}, nil, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := newWSFailLoudTestConfig()
			cfg.Gateway.OpenAIWS.NativeReconnectEnabled = tc.name != "disabled"
			up := &openAIWSCaptureConn{}
			for _, event := range tc.events {
				up.events = append(up.events, []byte(event))
			}
			if tc.name == "billed 429" || tc.name == "bound quota" {
				up.events = append(up.events, []byte(reject))
			}
			blocked := strings.HasPrefix(tc.name, "blocked ")
			lostTerminal := tc.name == "blocked lost terminal"
			afterText := tc.name == "blocked after text"
			if afterText {
				up.events = append([][]byte{[]byte(`{"type":"response.output_text.delta","delta":"checking"}`)}, up.events...)
			}
			if tc.name == "blocked top usage" {
				up.events = append(up.events, []byte(`{"type":"response.done","response_id":"resp_B","usage":{"input_tokens":5,"output_tokens":1}}`))
			} else if blocked && !lostTerminal && tc.events[0] != repeatedTerminal {
				up.events = append(up.events, []byte(complete))
			}
			handshake := make(http.Header)
			handshake.Set(openAIWSTurnStateHeader, "state-B")
			dialer := &openAIWSCaptureDialer{conn: up, handshake: handshake}
			pool := newOpenAIWSConnPool(cfg)
			t.Cleanup(pool.Close)
			pool.setClientDialerForTest(dialer)
			store := NewOpenAIWSStateStore(nil).(*defaultOpenAIWSStateStore)
			cache := &wsRouteTestCache{openAIWSSessionPreemptCacheStub: openAIWSSessionPreemptCacheStub{GatewayCache: &stubGatewayCache{}}}
			svc := &OpenAIGatewayService{cfg: cfg, cache: cache, openaiWSResolver: NewOpenAIWSProtocolResolver(cfg), toolCorrector: NewCodexToolCorrector(), openaiWSPool: pool, openaiWSStateStore: store}
			account := &Account{
				ID: 2, Platform: PlatformOpenAI, Type: AccountTypeOAuth,
				Status: StatusActive, Schedulable: true, Concurrency: 2,
				Credentials:    map[string]any{"access_token": "token-B", "chatgpt_account_id": "new-identity"},
				Extra:          map[string]any{"openai_oauth_responses_websockets_v2_enabled": true},
				SelectedEgress: &ResolvedAccountEgress{BindingID: "2:8", RouteID: 8},
			}
			var quotaRepo *oauth429RateLimitRepo
			if tc.name == "bound quota" || tc.name == "bound failed quota" {
				quotaRepo = &oauth429RateLimitRepo{}
				svc.rateLimitService = NewRateLimitService(quotaRepo, nil, cfg, nil, nil)
			}
			if tc.name == "api key" || tc.name == "untracked" {
				account.SelectedEgress = nil
				if tc.name == "api key" {
					account.Type = AccountTypeAPIKey
					account.Credentials = map[string]any{"api_key": "local-key"}
					account.Extra = map[string]any{"responses_websockets_v2_enabled": true}
				}
			}
			if strings.HasPrefix(tc.name, "legacy") {
				account.SelectedEgress = nil
				account.LegacyEgressAdmission = &LegacyAccountEgressAdmission{AccountID: 2, BindingID: "2:8", RouteID: 8}
			}
			group := int64(7)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("GET", "/", nil)
			if strings.Contains(tc.name, "window") {
				c.Request.Header.Set(openAIWSWindowIDHeader, "thread-test:0")
			} else {
				c.Request.Header.Set("thread-id", "thread-test")
			}
			c.Request.Header.Set(openAIWSTurnStateHeader, "state-A")
			c.Set("api_key", &APIKey{ID: 15, GroupID: &group})
			scope, _ := resolveOpenAIWSExecutionScope(c, nil, 15)
			require.NotEmpty(t, scope)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			require.NoError(t, store.BindSessionEgress(ctx, group, scope, tc.old, time.Minute))
			cache.route.AccountID, cache.route.RouteID, _ = parseStableAccountEgressBindingID(tc.old)
			cache.route.Revision = "native/" + tc.old + "/start"
			switch tc.name {
			case "first window", "unversioned", "legacy same":
				cache.route.Revision = ""
			case "unknown":
				cache.route.Revision = "unconfirmed/lost"
			case "missing response socket":
				require.NoError(t, store.BindResponseEgress(ctx, group, "resp_old_B", "2:8", time.Minute))
				_, err := cache.ClaimOpenAIResponsesSessionWindow(ctx, group, openAIWSSessionPreemptCacheHash(15, scope), []byte("native/2:8/running"), time.Minute)
				require.NoError(t, err)
			case "owner busy":
				_, err := cache.ClaimOpenAIResponsesSessionWindow(ctx, group, openAIWSSessionPreemptCacheHash(15, scope), []byte("native/1:7/active"), time.Minute)
				require.NoError(t, err)
			}
			require.NoError(t, store.BindResponseAccount(ctx, group, "resp_A", 1, time.Minute))
			require.NoError(t, store.BindResponseEgress(ctx, group, "resp_A", "1:7", time.Minute))
			store.BindSessionTurnState(group, scope, "state-A", time.Minute)
			store.BindSessionConn(group, scope, "conn-A", time.Minute)
			hooks := &OpenAIWSIngressHooks{RetryAttempt: tc.name == "retry"}
			var usage []OpenAIUsage
			if blocked {
				hooks.AfterTurn = func(_ int, result *OpenAIForwardResult, _ error) {
					if result != nil {
						usage = append(usage, result.Usage)
					}
				}
			}
			closeOnly := len(tc.events) == 0 && tc.name != "unsafe" || strings.HasPrefix(tc.name, "wrong")
			done := make(chan error, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, err := coderws.Accept(w, r, nil)
				if err != nil {
					done <- err
					return
				}
				defer conn.CloseNow()
				_, frame, err := conn.Read(ctx)
				if err == nil {
					err = svc.ProxyResponsesWebSocketFromClient(ctx, c, conn, account, "token-B", frame, hooks)
				}
				done <- err
			}))
			defer server.Close()
			client, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
			require.NoError(t, err)
			defer client.CloseNow()
			for i, frame := range tc.frames {
				require.NoError(t, client.Write(ctx, coderws.MessageText, []byte(frame)))
				if closeOnly || (i == 1 && tc.name == "reused warmup ID") {
					_, _, readErr := client.Read(ctx)
					require.Error(t, readErr)
					break
				}
				_, event, readErr := client.Read(ctx)
				if readErr != nil {
					select {
					case cause := <-done:
						t.Fatalf("proxy: %v", cause)
					default:
						t.Fatal(readErr)
					}
				}
				if blocked {
					if afterText {
						require.Equal(t, "checking", gjson.GetBytes(event, "delta").String())
						_, event, readErr = client.Read(ctx)
						require.NoError(t, readErr)
					}
					require.Equal(t, "response.incomplete", gjson.GetBytes(event, "type").String())
					require.Equal(t, "tool_replay_blocked", gjson.GetBytes(event, "response.incomplete_details.reason").String())
					require.Equal(t, "st", gjson.GetBytes(event, "stream_id").String())
					require.NotContains(t, string(event), "call_id")
					require.Equal(t, !lostTerminal, gjson.GetBytes(event, "response.usage").Exists())
					if !lostTerminal {
						require.Equal(t, "resp_B", gjson.GetBytes(event, "response.id").String())
						require.Equal(t, int64(5), gjson.GetBytes(event, "response.usage.input_tokens").Int())
					}
					_, _, readErr = client.Read(ctx)
					require.Error(t, readErr, "no later tool or completion may reach the client")
				} else if i >= len(tc.events) {
					require.Equal(t, "full_input_required", gjson.GetBytes(event, "error.code").String())
					require.Equal(t, "stream-1", gjson.GetBytes(event, "stream_id").String())
					require.Equal(t, "evt-1", gjson.GetBytes(event, "event_id").String())
					require.Equal(t, int64(400), gjson.GetBytes(event, "status").Int())
					require.NotContains(t, string(event), "state-A")
				} else {
					require.Equal(t, gjson.Get(tc.events[i], "type").String(), gjson.GetBytes(event, "type").String())
					if tc.name == "bound quota" || tc.name == "bound failed quota" {
						require.Contains(t, string(event), "upstream_account_quota")
						require.Contains(t, string(event), "上游线路")
						require.NotContains(t, string(event), "usage_limit_reached")
						require.NotContains(t, string(event), "The usage limit")
						require.NotContains(t, string(event), "resets_in_seconds")
					}
				}
			}
			_ = client.CloseNow()
			select {
			case err = <-done:
				var refusal *OpenAIWSClientCloseError
				switch tc.name {
				case "route":
					require.ErrorAs(t, err, &refusal)
					require.Equal(t, 1, refusal.NotSentTurn, "confirmed previous completion, incompatible route before first write")
				case "retry", "unversioned", "unknown", "owner busy", "missing response socket", "lost text", "lost tool", "wrong ID", "wrong stream":
					if errors.As(err, &refusal) {
						require.Zero(t, refusal.NotSentTurn, "an ambiguous attempt cannot release the gateway claim")
					}
				}
				if closeOnly {
					require.Error(t, err)
					if tc.name == "disabled" {
						require.ErrorContains(t, err, "upstream session egress changed")
					} else if !strings.HasPrefix(tc.name, "wrong") {
						require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
					}
				} else if blocked {
					require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
					var closeErr *OpenAIWSClientCloseError
					require.ErrorAs(t, err, &closeErr)
					require.Equal(t, coderws.StatusNormalClosure, closeErr.StatusCode())
				} else if strings.HasPrefix(tc.name, "lost ") || tc.name == "reused warmup ID" {
					require.Error(t, err)
					var failover *UpstreamFailoverError
					require.NotErrorAs(t, err, &failover)
				} else if len(tc.events) < len(tc.frames) {
					require.ErrorContains(t, err, "full_input_required")
				} else {
					require.NoError(t, err)
				}
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.Len(t, up.writes, len(tc.events))
			if quotaRepo != nil {
				require.Equal(t, 1, quotaRepo.setRateLimitedCalls)
				require.True(t, svc.isOpenAIAccountRuntimeBlocked(account))
				if tc.name == "bound failed quota" {
					require.WithinDuration(t, time.Now().Add(120*time.Second), quotaRepo.lastRateLimitedUntil, 3*time.Second)
				}
			}
			if lostTerminal {
				require.Empty(t, usage)
			} else if blocked {
				require.Equal(t, []OpenAIUsage{{InputTokens: 5, OutputTokens: 1}}, usage)
			}
			if strings.HasPrefix(tc.name, "tools ") {
				got, err := marshalOpenAIUpstreamJSON(up.lastWrite["input"])
				require.NoError(t, err)
				want := toolInput
				if tc.old != "2:8" {
					want = strings.NewReplacer(`"id":"msg_q",`, "", `"id":"fc_old",`, "", `"id":"fco_old",`, "").Replace(want)
				}
				require.JSONEq(t, want, string(got))
			}
			if strings.HasPrefix(tc.name, "codex ") {
				got, err := marshalOpenAIUpstreamJSON(up.lastWrite["input"])
				require.NoError(t, err)
				if tc.old == "2:8" {
					require.JSONEq(t, codexInput, string(got))
				} else {
					require.JSONEq(t, `[{"type":"message","role":"developer","content":[{"type":"input_text","text":"rules"}]},
						{"type":"message","role":"user","content":[{"type":"input_text","text":"test"}]},
						{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]},
						{"type":"message","role":"user","content":[{"type":"input_text","text":"next"}]}]`, string(got))
				}
				if tc.name == "codex after warmup" {
					require.Equal(t, "resp_warm", up.lastWrite["previous_response_id"])
				}
			}
			if blocked || quotaRepo != nil || tc.name == "billed 429" || tc.name == "warmup only" || tc.name == "unsafe after warmup" {
				up.mu.Lock()
				closed := up.closed
				up.mu.Unlock()
				require.True(t, closed, "ambiguous or uncommitted socket must not return to pool")
			}
			if len(tc.events) > 0 {
				require.Equal(t, 1, dialer.DialCount())
				require.Equal(t, "Bearer token-B", dialer.lastHeaders.Get("Authorization"))
				if account.Type == AccountTypeOAuth {
					require.Equal(t, "new-identity", dialer.lastHeaders.Get("chatgpt-account-id"))
				}
				if (tc.old != "2:8" && tc.old != "") || tc.name == "same" {
					require.Empty(t, dialer.lastHeaders.Get(openAIWSTurnStateHeader))
				}
			} else {
				require.Zero(t, dialer.DialCount())
			}
			owner, err := store.GetResponseAccount(ctx, group, "resp_A")
			require.NoError(t, err)
			require.Equal(t, int64(1), owner)
			route, ok := store.GetSessionEgress(ctx, group, scope)
			require.True(t, ok)
			state, _ := store.GetSessionTurnState(group, scope)
			socket, _ := store.GetSessionConn(group, scope)
			if tc.commits {
				require.Equal(t, "2:8", route)
				require.Equal(t, !strings.Contains(tc.name, "window") && tc.name != "legacy same", cache.route.confirmed())
				require.Equal(t, "state-B", state)
				require.NotEqual(t, "conn-A", socket)
				require.Equal(t, "do this", up.lastWrite["instructions"])
			} else {
				require.Equal(t, tc.old, route)
				if len(tc.events) > 0 && tc.frames[0] != warmup {
					require.Equal(t, blocked && !lostTerminal && !afterText, cache.route.confirmed())
				}
				if tc.name == "missing response socket" {
					require.Equal(t, "native/2:8/running", string(cache.owners[cache.key(group, openAIWSSessionPreemptCacheHash(15, scope))]))
				}
				if tc.name == "owner busy" {
					require.Equal(t, "native/1:7/active", string(cache.owners[cache.key(group, openAIWSSessionPreemptCacheHash(15, scope))]))
				}
				require.Equal(t, "state-A", state)
				require.Equal(t, "conn-A", socket)
			}
		})
	}
}
