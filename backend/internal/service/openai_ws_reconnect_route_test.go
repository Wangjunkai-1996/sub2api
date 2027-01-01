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

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const wsResumeFull = `{"type":"response.create","model":"gpt-5.1","store":false,"instructions":"do this","input":[{"role":"user","content":"test"},{"role":"assistant","content":"done"},{"role":"user","content":"next"}]}`

func TestWSReconnectRouteSelectionAndDelivery(t *testing.T) {
	const warm = `{"type":"response.create","model":"gpt-5.1","store":false,"generate":false,"input":[]}`
	const completed = `{"type":"response.completed","response":{"id":"resp_final","status":"completed","usage":{"input_tokens":5,"output_tokens":1}}}`
	for _, tc := range []struct {
		name            string
		thread, prewarm bool
		status          AccountEgressStatus
	}{
		{"session only", false, false, ""},
		{"session after warmup", false, true, ""},
		{"thread after warmup", false, true, ""},
		{"busy thread after warmup", false, true, ""},
		{"wait for original", true, false, AccountEgressStatusFull},
		{"migrate", true, false, AccountEgressStatusRequiredBindingUnavailable},
		{"migrate idle disabled", true, false, ""},
		{"migrate idle unavailable", true, false, AccountEgressStatusRequiredBindingUnavailable},
		{"migrate declarations", true, false, AccountEgressStatusRequiredBindingUnavailable},
		{"migrate declarations after warmup", true, true, AccountEgressStatusRequiredBindingUnavailable},
		{"migrate after warmup", true, true, AccountEgressStatusRequiredBindingUnavailable},
		{"migrate after wait", true, false, AccountEgressStatusFull},
		{"migrate cooling account", true, false, ""},
		{"cooling account mismatched tool", true, false, ""},
		{"session cannot migrate", false, false, AccountEgressStatusRequiredBindingUnavailable},
		{"delta cannot migrate", true, false, AccountEgressStatusRequiredBindingUnavailable},
		{"changed while waiting", true, false, AccountEgressStatusFull},
		{"lost terminal", true, false, ""},
		{"new task after interruption", true, false, ""},
		{"pinned inline history", true, false, ""},
		{"late inline tool", true, false, ""},
		{"late inline release", true, false, ""},
		{"pinned inline repeated tool", true, false, ""},
		{"confirmed stop with inline history", true, false, ""},
		{"confirmed stop repeated tool", true, false, ""},
		{"cancel waiting", true, false, AccountEgressStatusFull},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
			defer cancel()
			group := int64(7)
			a := openAISessionEgressAffinityTestAccount()
			if tc.name == "migrate idle disabled" {
				a.Status = "disabled"
			}
			b := openAILegacyNonBatchFailoverTestAccount(902, 43, group, 0)
			for _, acc := range []*Account{a, b} {
				acc.GroupIDs = []int64{group}
				acc.Extra = map[string]any{"openai_oauth_responses_websockets_v2_enabled": true}
				acc.Credentials = map[string]any{"access_token": "token", "chatgpt_account_id": "test"}
			}
			cache := &wsRouteTestCache{
				openAIWSSessionPreemptCacheStub: openAIWSSessionPreemptCacheStub{GatewayCache: &egressAffinityGatewayCache{}},
				route:                           OpenAIWSSessionRoute{AccountID: a.ID, RouteID: 42, Revision: "native/901:42/confirmed"},
			}
			if !tc.thread {
				cache.route.Revision = "legacy/session"
			}
			var attempts []string
			slots := &egressAffinityConcurrencyCache{waitAllowed: true, accountEgressCacheStub: &accountEgressCacheStub{
				acquireFn: func(_ context.Context, req AccountEgressCacheAcquireRequest, n int) (AccountEgressAcquireResult, error) {
					attempts = append(attempts, req.RequiredBindingID)
					if tc.name == "cancel waiting" {
						cancel()
					}
					if n == 0 && tc.status != "" {
						return AccountEgressAcquireResult{Status: tc.status, LeaseID: req.LeaseID}, nil
					}
					candidate := req.Config.Candidates[0]
					if req.RequiredBindingID != "" {
						var ok bool
						candidate, ok = req.Config.Candidate(req.RequiredBindingID)
						if !ok {
							return AccountEgressAcquireResult{}, errors.New("wrong account")
						}
					}
					return AccountEgressAcquireResult{Status: AccountEgressStatusAcquired, LeaseID: req.LeaseID, BindingID: candidate.BindingID,
						RouteID: candidate.RouteID, IdentityID: candidate.IdentityID, ConfigVersion: req.Config.Version, AuthorityRevision: req.Config.AuthorityRevision,
						EffectiveCapacity: req.Config.EffectiveCapacity()}, nil
				},
			}}
			concurrency := NewConcurrencyService(slots)
			defer concurrency.accountEgressAllocator.Close()
			cfg := newWSFailLoudTestConfig()
			cfg.Gateway.OpenAIWS.NativeReconnectEnabled = true
			cfg.Gateway.Scheduling.StickySessionMaxWaiting = 2
			cfg.Gateway.Scheduling.StickySessionWaitTimeout = time.Second
			if tc.name == "migrate after wait" {
				cfg.Gateway.Scheduling.StickySessionWaitTimeout = time.Millisecond
			}
			pool := newOpenAIWSConnPool(cfg)
			defer pool.Close()
			up := &openAIWSCaptureConn{}
			dialer := &openAIWSCaptureDialer{conn: up}
			pool.setClientDialerForTest(dialer)
			svc := &OpenAIGatewayService{cfg: cfg, cache: cache, openaiWSPool: pool, openaiWSResolver: NewOpenAIWSProtocolResolver(cfg),
				toolCorrector: NewCodexToolCorrector(), concurrencyService: concurrency,
				settingService: NewSettingService(accountEgressSettingRepoStub{value: string(AccountEgressPoolRolloutEnforce)}, nil),
				accountRepo:    stubOpenAIAccountRepo{accounts: []Account{*a, *b}}}
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("GET", "/", nil)
			c.Set("api_key", &APIKey{ID: 15, GroupID: &group})
			c.Request.Header.Set("session-id", "shared")
			if tc.thread {
				c.Request.Header.Set("thread-id", "thread1")
			}
			full := wsResumeFull
			if strings.Contains(tc.name, "cooling account") {
				slots.coolingAccountID = a.ID
				const call = `{"type":"function_call","name":"edit","call_id":"call_1","arguments":"{}"}`
				var batch openAIWSToolDelivery
				require.True(t, batch.add(gjson.Parse(call)))
				proof := batch.confirm("task1", gjson.Parse("["+call+"]"))
				require.NotEmpty(t, proof)
				cache.route.Revision += "/tools/" + proof
				full = `{"type":"response.create","model":"gpt-5.1","store":false,"instructions":"do this","client_metadata":{"x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"task1\"}"},` +
					`"input":[{"role":"user","content":"edit"},` + call + `,{"type":"function_call_output","call_id":"call_1","output":"done"}]}`
				if tc.name == "cooling account mismatched tool" {
					full = strings.Replace(full, `"name":"edit"`, `"name":"other"`, 1)
				}
			}
			if strings.Contains(tc.name, "declarations") {
				full = strings.Replace(full, `"input":[`, `"input":[`+wsReconnectDeclaration+`,`, 1)
			}
			if strings.HasPrefix(tc.name, "confirmed stop") {
				cache.route.Revision = "unconfirmed/901:42/previous/interrupted/" + openAIWSRouteTurnDigest("first")
				full = `{"type":"response.create","model":"gpt-5.1","store":false,"instructions":"do this","client_metadata":{"x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"second\"}"},"input":[{"role":"user","content":"first"},{"type":"reasoning","id":"rs_a","encrypted_content":"opaque","summary":[]},{"role":"user","content":"next"}]}`
			}
			if tc.name == "confirmed stop repeated tool" {
				const call = `{"type":"function_call","call_id":"old","name":"edit","arguments":"{}"}`
				full = strings.Replace(full, `{"role":"user","content":"next"}`, call+`,{"type":"function_call_output","call_id":"old","output":"saved"},{"role":"assistant","content":"done"},{"role":"user","content":"next"}`, 1)
				up.events = append(up.events, []byte(`{"type":"response.output_item.done","item":`+call+`}`))
			}
			if strings.HasPrefix(tc.name, "pinned inline") {
				cache.route.Revision = "unconfirmed/901:42/lost/turn/" + openAIWSRouteTurnDigest("first")
				full = wsPinnedHistoryFrame
				if tc.name == "pinned inline repeated tool" {
					up.events = append(up.events, []byte(`{"type":"response.output_item.done","item":`+wsPinnedTool+`}`))
				}
			}
			if strings.HasPrefix(tc.name, "late inline ") {
				full = strings.Split(wsPinnedHistoryFrame, ","+wsPinnedFinal)[0] + "]}"
				var delivered openAIWSToolDelivery
				require.True(t, delivered.add(gjson.Parse(wsPinnedReason)))
				require.True(t, delivered.add(gjson.Parse(wsPinnedTool)))
				proof := delivered.confirm("second", gjson.Parse("["+wsPinnedReason+","+wsPinnedTool+"]"))
				require.NotEmpty(t, proof)
				const nonce = "f81d4fae-7dec-4fce-8101-506800000001"
				cache.route.Revision = "native/901:42/" + nonce + "/tools/" + proof
				active := cache.route
				active.Revision = "unconfirmed/901:42/" + nonce + "/turn/" + openAIWSRouteTurnDigest("second")
				if tc.name == "late inline release" {
					active.Revision = cache.route.Revision
				}
				active.Owner = "native/901:42/old"
				c.Request.Header.Set(openAIWSTurnStateHeader, "old-opaque-state")
				store := svc.getOpenAIWSStateStore().(*defaultOpenAIWSStateStore)
				store.routes = &wsDrainingRouteCache{first: active, next: cache.route}
			}
			frames := []string{full}
			if tc.name == "new task after interruption" || tc.name == "lost terminal" {
				newTask := strings.Replace(wsResumeFull, `"input"`, `"client_metadata":{"turn_id":"second","x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"second\"}"},"input"`, 1)
				frames[0] = strings.ReplaceAll(newTask, "second", "first")
				if tc.name == "new task after interruption" {
					cache.route.Revision = "unconfirmed/901:42/lost/turn/" + openAIWSRouteTurnDigest("first")
					_, err := svc.WithOpenAIWSReconnectRoute(ctx, c, []byte(frames[0]))
					require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
					frames[0] = newTask
				}
			}
			if tc.name == "delta cannot migrate" {
				frames[0] = `{"type":"response.create","model":"gpt-5.1","input":[{"role":"user","content":"next"}]}`
			}
			if tc.prewarm {
				frames = []string{warm, strings.Replace(full, `"input"`, `"previous_response_id":"resp_warm","input"`, 1)}
				if strings.HasSuffix(tc.name, "thread after warmup") {
					frames[1] = strings.Replace(frames[1], `"input"`, `"client_metadata":{"thread_id":"real-thread"},"input"`, 1)
					if tc.name == "busy thread after warmup" {
						scope, _ := resolveOpenAIWSExecutionScope(c, []byte(frames[1]), 15)
						_, e := cache.ClaimOpenAIResponsesSessionWindow(ctx, group, openAIWSSessionPreemptCacheHash(15, scope), []byte("native/901:42/live"), time.Minute)
						require.NoError(t, e)
					}
				}
				up.events = append(up.events, []byte(`{"type":"response.completed","response":{"id":"resp_warm","status":"completed"}}`))
			}
			if tc.name == "lost terminal" {
				up.events = append(up.events, []byte(`{"type":"response.output_text.delta","delta":"hello"}`))
			} else {
				up.events = append(up.events, []byte(completed))
			}
			if strings.HasPrefix(tc.name, "migrate idle") {
				scope, _ := resolveOpenAIWSExecutionScope(c, []byte(full), 15)
				key := openAIWSSessionPreemptKey{group, 15, scope}
				store := svc.getOpenAIWSStateStore().(*defaultOpenAIWSStateStore)
				old, e := svc.readNativeWSRoute(ctx, store, key, "901:42")
				require.NoError(t, e)
				require.NoError(t, old.claim(ctx, "native"))
				ready := make(chan struct{})
				done := make(chan error, 1)
				go func() {
					_, e := old.readNext(ctx, func(read context.Context) ([]byte, error) {
						close(ready)
						<-read.Done()
						return nil, read.Err()
					})
					svc.releaseOpenAIWSSessionPreemptOwner(ctx, key, old.current.Owner)
					done <- e
				}()
				<-ready
				t.Cleanup(func() { require.ErrorIs(t, <-done, errOpenAIWSSessionPreempted) })
			}
			prepared, err := svc.WithOpenAIWSReconnectRoute(ctx, c, []byte(frames[0]))
			require.NoError(t, err)
			if strings.HasPrefix(tc.name, "late inline ") {
				store := svc.getOpenAIWSStateStore().(*defaultOpenAIWSStateStore)
				store.routes = cache
				require.False(t, openAIWSReconnectFromContext(prepared).canMove())
			}
			selected, _, err := svc.SelectAccountWithSchedulerForCapability(prepared, &group, "", "shared", "gpt-5.1", nil, OpenAIUpstreamTransportResponsesWebsocketV2Ingress, OpenAIEndpointCapabilityChatCompletions, false, false, true, PlatformOpenAI)
			if tc.name == "session cannot migrate" || tc.name == "delta cannot migrate" || tc.name == "cancel waiting" || tc.name == "cooling account mismatched tool" {
				require.Error(t, err)
				require.Nil(t, selected)
				require.Equal(t, []string{"901:42"}, attempts)
				require.Equal(t, slots.waitIncrements, slots.waitDecrements)
				require.Zero(t, dialer.DialCount())
				return
			}
			require.NoError(t, err)
			require.NotNil(t, selected)
			require.True(t, selected.Acquired)
			defer selected.ReleaseFunc()
			binding := "901:42"
			if strings.HasPrefix(tc.name, "migrate") {
				binding = "902:43"
				if tc.name == "migrate idle disabled" {
					require.Equal(t, []string{""}, attempts)
				} else {
					require.Equal(t, []string{"901:42", ""}, attempts)
				}
			} else if tc.status == AccountEgressStatusFull {
				require.Equal(t, []string{"901:42", "901:42"}, attempts)
				require.Equal(t, 1, slots.waitIncrements)
				require.Equal(t, 1, slots.waitDecrements)
			} else {
				require.Equal(t, []string{"901:42"}, attempts)
			}
			require.Equal(t, binding, selected.Account.SelectedEgress.BindingID)
			if tc.name == "migrate declarations" || tc.name == "migrate cooling account" {
				repeated, _, e := svc.SelectAccountWithSchedulerForCapability(prepared, &group, "", "shared", "gpt-5.1", nil, OpenAIUpstreamTransportResponsesWebsocketV2Ingress, OpenAIEndpointCapabilityChatCompletions, false, false, true, PlatformOpenAI)
				require.ErrorIs(t, e, ErrOpenAIWSReconnectRejected)
				require.Nil(t, repeated)
				require.Equal(t, []string{"901:42", ""}, attempts)
			}
			if tc.name == "changed while waiting" {
				cache.route.Revision = "native/901:42/newer"
			}
			var charges []OpenAIUsage
			hooks := &OpenAIWSIngressHooks{AfterTurn: func(_ int, r *OpenAIForwardResult, _ error) {
				if r != nil && r.Usage != (OpenAIUsage{}) {
					charges = append(charges, r.Usage)
				}
			}}
			done := make(chan error, 1)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				conn, e := coderws.Accept(w, r, nil)
				if e == nil {
					defer conn.CloseNow()
					var frame []byte
					_, frame, e = conn.Read(ctx)
					if e == nil {
						e = svc.ProxyResponsesWebSocketFromClient(prepared, c, conn, selected.Account, "token", frame, hooks)
					}
				}
				done <- e
			}))
			defer server.Close()
			client, _, err := coderws.Dial(ctx, "ws"+strings.TrimPrefix(server.URL, "http"), nil)
			require.NoError(t, err)
			defer client.CloseNow()
			var event []byte
			for _, frame := range frames {
				require.NoError(t, client.Write(ctx, coderws.MessageText, []byte(frame)))
				_, event, err = client.Read(ctx)
				if err != nil {
					break
				}
			}
			_ = client.CloseNow()
			var proxyErr error
			select {
			case proxyErr = <-done:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			if tc.name == "busy thread after warmup" || tc.name == "changed while waiting" {
				require.ErrorIs(t, proxyErr, ErrOpenAIWSReconnectRejected)
				var refusal *OpenAIWSClientCloseError
				require.ErrorAs(t, proxyErr, &refusal)
				require.Zero(t, refusal.NotSentTurn)
				if tc.prewarm {
					require.Len(t, up.writes, 1)
					require.Equal(t, false, up.writes[0]["generate"])
					scope, _ := resolveOpenAIWSExecutionScope(c, []byte(frames[1]), 15)
					require.Equal(t, map[string][]byte{cache.key(group, openAIWSSessionPreemptCacheHash(15, scope)): []byte("native/901:42/live")}, cache.owners)
				} else {
					require.Zero(t, dialer.DialCount())
				}
				require.Empty(t, charges)
				return
			}
			require.Empty(t, cache.owners)
			if tc.name == "confirmed stop repeated tool" || tc.name == "pinned inline repeated tool" {
				require.ErrorIs(t, proxyErr, ErrOpenAIWSReconnectRejected)
				require.Equal(t, "tool_replay_blocked", gjson.GetBytes(event, "response.incomplete_details.reason").Str)
				require.NotContains(t, string(event), "call_id")
				require.Len(t, up.writes, 1)
				return
			}
			if tc.name == "lost terminal" {
				require.Error(t, proxyErr)
				var failover *UpstreamFailoverError
				require.NotErrorAs(t, proxyErr, &failover)
				require.Len(t, up.writes, 1)
				require.Empty(t, charges)
				for _, frame := range []string{wsResumeFull, frames[0]} {
					_, err = svc.WithOpenAIWSReconnectRoute(ctx, c, []byte(frame))
					require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				}
				fresh, err := svc.WithOpenAIWSReconnectRoute(ctx, c, []byte(strings.ReplaceAll(frames[0], "first", "second")))
				require.NoError(t, err)
				original := openAIWSReconnectFromContext(fresh)
				require.Equal(t, binding, original.pin.bindingID())
				require.False(t, original.canMove())
				return
			}
			require.NoError(t, proxyErr)
			require.NoError(t, err)
			if strings.HasPrefix(tc.name, "late inline ") {
				require.Empty(t, c.GetHeader(openAIWSTurnStateHeader))
			}
			require.Equal(t, "resp_final", gjson.GetBytes(event, "response.id").Str)
			require.Len(t, up.writes, len(frames))
			require.Equal(t, 1, dialer.DialCount())
			if tc.prewarm {
				require.Equal(t, false, up.writes[0]["generate"])
			}
			require.NotEqual(t, false, up.lastWrite["generate"])
			got, e := marshalOpenAIUpstreamJSON(up.lastWrite["input"])
			require.NoError(t, e)
			require.JSONEq(t, gjson.Get(strings.Replace(full, wsReconnectLabel, "", 1), "input").Raw, string(got))
			require.Equal(t, []OpenAIUsage{{InputTokens: 5, OutputTokens: 1}}, charges)
			require.Equal(t, binding, cache.route.bindingID())
			require.Equal(t, tc.thread || tc.name == "thread after warmup", cache.route.confirmed())
		})
	}
}

func TestWSReconnectVerifiedScope(t *testing.T) {
	scope := func(user, token int64, origin string) string {
		c, _ := gin.CreateTestContext(httptest.NewRecorder())
		ctx := context.WithValue(context.Background(), ctxkey.NewAPIUserID, user)
		ctx = context.WithValue(ctx, ctxkey.NewAPITokenID, token)
		ctx = context.WithValue(ctx, ctxkey.NewAPIOrigin, origin)
		c.Request = httptest.NewRequest("GET", "/", nil).WithContext(ctx)
		c.Request.Header.Set("thread-id", "shared")
		id, _ := resolveOpenAIWSExecutionScope(c, nil, 15)
		return id
	}
	first := scope(1, 1, "gateway")
	require.Equal(t, first, scope(1, 1, "gateway"))
	require.NotEqual(t, first, scope(1, 2, "gateway"))
	require.NotEqual(t, first, scope(2, 1, "gateway"))
	require.NotEqual(t, first, scope(1, 1, "other"))
	require.NotEqual(t, first, scope(0, 0, ""))
}

func TestWSReconnectIdleHandoff(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	group := int64(7)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "/", nil)
	c.Set("api_key", &APIKey{ID: 15, GroupID: &group})
	c.Request.Header.Set("thread-id", "main")
	scope, _ := resolveOpenAIWSExecutionScope(c, nil, 15)
	key := openAIWSSessionPreemptKey{group, 15, scope}
	cfg := newWSFailLoudTestConfig()
	cfg.Gateway.OpenAIWS.NativeReconnectEnabled = true
	cache := &wsRouteTestCache{openAIWSSessionPreemptCacheStub: openAIWSSessionPreemptCacheStub{GatewayCache: &egressAffinityGatewayCache{}}}
	svc := &OpenAIGatewayService{cfg: cfg, cache: cache}
	store := svc.getOpenAIWSStateStore().(*defaultOpenAIWSStateStore)
	g, err := svc.readNativeWSRoute(ctx, store, key, "901:42")
	require.NoError(t, err)
	require.NoError(t, g.claim(ctx, "native"))
	defer svc.releaseOpenAIWSSessionPreemptOwner(context.Background(), key, g.current.Owner)
	prepare := func() (context.Context, error) { return svc.WithOpenAIWSReconnectRoute(ctx, c, []byte(wsResumeFull)) }
	require.NoError(t, g.beforeWrite(ctx, false, ""))
	_, err = prepare()
	require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected, "active generation")
	require.NoError(t, g.complete(ctx, "socket", "state", ""))
	_, err = prepare()
	require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected, "a completion alone does not prove that the reader is idle")
	started := make(chan struct{})
	done := make(chan error, 1)
	go func() {
		_, e := g.readNext(ctx, func(read context.Context) ([]byte, error) {
			close(started)
			<-read.Done()
			return []byte(wsResumeFull), nil
		})
		done <- e
	}()
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	left, err := prepare()
	require.NoError(t, err)
	right, err := prepare()
	require.NoError(t, err)
	one, two := openAIWSReconnectFromContext(left), openAIWSReconnectFromContext(right)
	require.False(t, one.canMove())
	require.NoError(t, one.releaseIdleReader())
	require.ErrorIs(t, two.releaseIdleReader(), ErrOpenAIWSReconnectRejected)
	select {
	case err = <-done:
		require.ErrorIs(t, err, errOpenAIWSSessionPreempted)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	_, err = prepare()
	require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
}

type wsUnavailableRouteCache struct{ wsRouteTestCache }

// Simulate a second slot observing the owner while the old slot drains.
// No local idle-reader registration or process-local preemption is shared.
type wsDrainingRouteCache struct {
	wsRouteTestCache
	first OpenAIWSSessionRoute
	next  OpenAIWSSessionRoute
	fail  bool
}

func (c *wsDrainingRouteCache) ReadOpenAIWSSessionRoute(_ context.Context, _ int64, _ OpenAIWSSessionRouteKeys) (OpenAIWSSessionRoute, error) {
	if c.first.Owner != "" {
		initial := c.first
		c.first = OpenAIWSSessionRoute{}
		return initial, nil
	}
	if c.fail {
		return OpenAIWSSessionRoute{}, errors.New("lost route cache")
	}
	return c.next, nil
}

func TestWSReconnectRemoteHandoff(t *testing.T) {
	group := int64(7)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "/", nil)
	c.Set("api_key", &APIKey{ID: 15, GroupID: &group})
	c.Request.Header.Set("thread-id", "main")
	cfg := newWSFailLoudTestConfig()
	cfg.Gateway.OpenAIWS.NativeReconnectEnabled = true
	for _, name := range []string{"clean release", "new owner", "new revision", "write started", "lost cache", "expired", "canceled", "pending tools"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			old := OpenAIWSSessionRoute{AccountID: 901, RouteID: 42, Revision: "native/901:42/done", Owner: "native/901:42/old"}
			next := old
			next.Owner = ""
			switch name {
			case "new owner":
				next.Owner = "native/901:42/other"
			case "new revision":
				next.Revision = "native/901:42/new"
			case "write started":
				next.Revision = "unconfirmed/901:42/write"
			case "expired":
				next = OpenAIWSSessionRoute{}
			case "canceled":
				cancel()
			case "pending tools":
				old.Revision += "/tools/turn/batch"
				next.Revision = old.Revision
			}
			cache := &wsDrainingRouteCache{first: old, next: next, fail: name == "lost cache"}
			svc := &OpenAIGatewayService{cfg: cfg, cache: cache}
			prepared, err := svc.WithOpenAIWSReconnectRoute(ctx, c, []byte(wsResumeFull))
			if name != "clean release" {
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				require.Nil(t, openAIWSReconnectFromContext(prepared))
				return
			}
			require.NoError(t, err)
			route := openAIWSReconnectFromContext(prepared)
			require.True(t, route.canFallback(ctx, ErrAccountEgressNoRoute))
			require.True(t, route.matches(route.key, next, "902:43"))
			require.False(t, route.matches(route.key, old, "902:43"))
			require.False(t, route.canFallback(ctx, ErrAccountEgressConfigStale))
		})
	}
}

func TestWSReconnectFreshTurnHandoff(t *testing.T) {
	group := int64(7)
	cfg := newWSFailLoudTestConfig()
	cfg.Gateway.OpenAIWS.NativeReconnectEnabled = true
	newTask := strings.Replace(wsResumeFull, `"input"`, `"client_metadata":{"turn_id":"second","x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"second\"}"},"input"`, 1)
	for _, name := range []string{"released", "first turn interrupted", "held", "changed owner", "changed revision", "changed binding", "read error", "cancelled", "same turn", "no prior turn", "wrong owner", "warmup", "tool result", "same turn tool", "busy tool", "idle tool", "tool followup", "missing output", "private reference", "parent delta"} {
		t.Run(name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequest("GET", "/", nil)
			c.Set("api_key", &APIKey{ID: 15, GroupID: &group})
			c.Request.Header.Set("thread-id", "thread1")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			frame := newTask
			old := OpenAIWSSessionRoute{AccountID: 901, RouteID: 42, Revision: "unconfirmed/901:42/lost/turn/" + openAIWSRouteTurnDigest("first"), Owner: "native/901:42/active"}
			switch name {
			case "first turn interrupted":
				old.AccountID, old.RouteID = 0, 0
				old.Revision = strings.Replace(old.Revision, "/turn/", "/interrupted/", 1)
				frame = strings.Replace(frame, `{"role":"user","content":"test"},{"role":"assistant","content":"done"},`, "", 1)
			case "same turn":
				frame = strings.ReplaceAll(frame, "second", "first")
			case "no prior turn":
				old.Revision = "unconfirmed/901:42/lost"
			case "wrong owner":
				old.Owner = "native/901:43/active"
			case "warmup":
				frame = strings.Replace(frame, `"input":`, `"generate":false,"input":`, 1)
			case "tool result", "same turn tool", "busy tool", "idle tool", "tool followup", "missing output":
				frame = strings.Replace(frame, `{"role":"user","content":"next"}`, `{"role":"user","content":"next"},{"type":"function_call","name":"lookup","call_id":"call_x","arguments":"{}"},{"type":"function_call_output","call_id":"call_x","output":"ok"}`, 1)
				if name == "same turn tool" {
					frame = strings.ReplaceAll(frame, "second", "first")
				}
				if name == "tool followup" || name == "missing output" {
					old.Owner = ""
					if name == "tool followup" {
						frame = strings.Replace(frame, `"output":"ok"}]`, `"output":"ok"},{"role":"user","content":"continue"}]`, 1)
					} else {
						frame = strings.Replace(frame, `,{"type":"function_call_output","call_id":"call_x","output":"ok"}`, "", 1)
					}
				}
				if name == "idle tool" {
					old.Owner = ""
				}
			case "private reference":
				frame = strings.Replace(frame, `"input":[`, `"input":[{"type":"item_reference","id":"private"},`, 1)
			case "parent delta":
				frame = strings.Replace(frame, `"input":`, `"previous_response_id":"parent","input":`, 1)
			}
			next := old
			next.Owner = ""
			switch name {
			case "held", "busy tool":
				next = old
			case "changed owner":
				next.Owner = "native/901:42/other"
			case "changed revision":
				next.Revision = strings.Replace(old.Revision, "lost", "other", 1)
			case "changed binding":
				next.RouteID++
			case "cancelled":
				cancel()
			}
			cache := &wsDrainingRouteCache{first: old, next: next, fail: name == "read error"}
			cache.route = next
			svc := &OpenAIGatewayService{cfg: cfg, cache: cache}
			prepared, err := svc.WithOpenAIWSReconnectRoute(ctx, c, []byte(frame))
			r := openAIWSReconnectFromContext(prepared)
			if name == "parent delta" {
				require.NoError(t, err)
				require.Nil(t, r)
				require.Equal(t, old, cache.first, "normal continuation must not consult the reconnect route")
				return
			}
			if name != "released" && name != "first turn interrupted" {
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				reasons := map[string]string{"tool result": "unverified_tool_batch", "idle tool": "unverified_tool_batch", "private reference": "item_reference", "tool followup": "tool_followup_unverified", "missing output": "incomplete_tool_batch"}
				if want, ok := reasons[name]; ok {
					preview := openAIWSReconnectRoute{observed: next}
					require.False(t, preview.admitFreshTurn(c, []byte(frame), "thread1"))
					require.Equal(t, want, preview.freshBlock)
					require.ErrorIs(t, err, ErrOpenAIWSFreshTurnNotSent)
				} else {
					require.NotErrorIs(t, err, ErrOpenAIWSFreshTurnNotSent)
				}
				require.Nil(t, r)
				require.Empty(t, cache.owners)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, r)
			require.True(t, r.matches(r.key, next, "901:42"))
			require.False(t, r.matches(r.key, next, "902:43"))
			require.False(t, r.matches(r.key, old, "901:42"))
			one, err := svc.readNativeWSRoute(prepared, r.store, r.key, "901:42")
			require.NoError(t, err)
			two, err := svc.readNativeWSRoute(prepared, r.store, r.key, "901:42")
			require.NoError(t, err)
			require.NoError(t, one.claim(prepared, "native"))
			require.ErrorIs(t, two.claim(prepared, "native"), ErrOpenAIWSReconnectRejected)
			require.NoError(t, one.beforeWrite(prepared, false, "second"))
		})
	}
}

func (*wsUnavailableRouteCache) ReadOpenAIWSSessionRoute(context.Context, int64, OpenAIWSSessionRouteKeys) (OpenAIWSSessionRoute, error) {
	return OpenAIWSSessionRoute{}, errors.New("cache unavailable")
}
func TestWSReconnectRouteEvidence(t *testing.T) {
	group := int64(7)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "/", nil)
	c.Set("api_key", &APIKey{ID: 15, GroupID: &group})
	ctx := context.Background()
	cfg := newWSFailLoudTestConfig()
	cfg.Gateway.OpenAIWS.NativeReconnectEnabled = true
	svc := &OpenAIGatewayService{cfg: cfg, cache: &wsUnavailableRouteCache{}}
	for _, frame := range []string{wsResumeFull, `{"prompt_cache_key":"same"}`} {
		plain, err := svc.WithOpenAIWSReconnectRoute(ctx, c, []byte(frame))
		require.NoError(t, err)
		require.Nil(t, openAIWSReconnectFromContext(plain))
	}
	c.Request.Header.Set("thread-id", "real")
	_, err := svc.WithOpenAIWSReconnectRoute(ctx, c, []byte(wsResumeFull))
	require.ErrorContains(t, err, "cache unavailable")
	plain, err := svc.WithOpenAIWSReconnectRoute(ctx, c, []byte(`{"previous_response_id":"resp_1"}`))
	require.NoError(t, err)
	require.Nil(t, openAIWSReconnectFromContext(plain), "strict continuation must use its own binding")
}

// A legacy route can be used on its original binding after the reader exits.
// A change to anything other than that owner's departure fences the create.
func TestWSReconnectPinnedRelease(t *testing.T) {
	group := int64(7)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest("GET", "/", nil)
	c.Set("api_key", &APIKey{ID: 15, GroupID: &group})
	c.Request.Header.Set("thread-id", "main")
	cfg := newWSFailLoudTestConfig()
	cfg.Gateway.OpenAIWS.NativeReconnectEnabled = true
	for _, name := range []string{"released", "bridge released", "strict writer", "empty revision", "ambiguous owner", "owner changed", "legacy changed", "new write", "wrong binding", "no revision", "cancel", "lost cache", "incomplete", "expired"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			frame := wsResumeFull
			old := OpenAIWSSessionRoute{AccountID: 901, RouteID: 42, Revision: "legacy/one", Owner: "native/901:42/old"}
			if name == "bridge released" {
				old.Revision = "bridge/901:42/one"
				old.Owner = "bridge/901:42/old"
			}
			if name == "wrong binding" {
				old.Owner = "native/901:43/other"
			}
			if name == "strict writer" {
				old.Owner = "strict/901:42/old"
			}
			if name == "empty revision" {
				old.Revision = "legacy/"
			}
			if name == "ambiguous owner" {
				old.Owner = "native/901:42/"
			}
			if name == "no revision" {
				old.Revision = ""
			}
			next := old
			next.Owner = ""
			switch name {
			case "owner changed":
				next.Owner = "native/901:42/other"
			case "legacy changed":
				next.Revision = "legacy/two"
			case "new write":
				next.Revision = "unconfirmed/901:42/other"
			case "cancel":
				cancel()
			case "expired":
				next = OpenAIWSSessionRoute{}
			case "incomplete":
				frame = strings.Replace(frame, `{"role":"assistant","content":"done"},`, "", 1)
			}
			cache := &wsDrainingRouteCache{first: old, next: next, fail: name == "lost cache"}
			cache.route = next
			svc := &OpenAIGatewayService{cfg: cfg, cache: cache}
			prepared, err := svc.WithOpenAIWSReconnectRoute(ctx, c, []byte(frame))
			r := openAIWSReconnectFromContext(prepared)
			if name != "released" && name != "bridge released" {
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				if name == "lost cache" {
					require.ErrorIs(t, err, ErrResponsesRouteRead)
					require.NotErrorIs(t, err, ErrResponsesOwnerUnresolved)
				}
				require.Nil(t, r)
				return
			}
			require.NoError(t, err)
			require.NotNil(t, r)
			require.True(t, r.matches(r.key, next, "901:42"))
			require.False(t, r.matches(r.key, old, "901:42"))
			require.False(t, r.matches(r.key, next, "902:43"))
			require.False(t, r.canFallback(ctx, ErrAccountEgressNoRoute))
			guard, err := svc.readNativeWSRoute(prepared, r.store, r.key, "901:42")
			require.NoError(t, err)
			require.NoError(t, guard.claim(prepared, "native"))
			require.NoError(t, guard.beforeWrite(prepared, false, "new"))
		})
	}
}

// A real Codex client preserves a long direct message ID on a cold reconnect.
// These labels are not response references and never authorize migration.
func TestWSFreshTaskOriginLabels(t *testing.T) {
	long := "msg_" + strings.Repeat("a", 68)
	final := strings.Replace(wsPinnedFinal, "{", `{"type":"message","id":"`+long+`",`, 1)
	call := `{"type":"custom_tool_call","id":"ctc_test","name":"edit","call_id":"x","input":"{}"}`
	result := `{"type":"custom_tool_call_output","id":"ctco_test","call_id":"x","output":"ok"}`
	search := `{"type":"web_search_call","id":"ws_test","status":"completed","action":{"type":"search","query":"find"}}`
	next := `,{"role":"user","content":"next"}`
	for _, tc := range []struct {
		name, history string
		allow         bool
	}{
		{"long_message", final + next, true},
		{"custom_pair", call + "," + result + "," + wsPinnedFinal + next, true},
		{"search", search + "," + wsPinnedFinal + next, true},
		{"private", wsPinnedReason + "," + final + next, true},
		{"public_summary", priorDecorated + "," + final + next, true},
		{"bad_prefix", strings.Replace(final, "msg_", "fc_", 1) + next, false},
		{"too_long", strings.Replace(final, long, "msg_"+strings.Repeat("a", 125), 1) + next, false},
		{"duplicate_label", final + "," + final + next, false},
		{"duplicate_key", strings.Replace(final, "{", `{"id":"msg_a",`, 1) + next, false},
		{"nested_reference", strings.Replace(final, "{", `{"extra":{"file_id":"file_a"},`, 1) + next, false},
		{"reference", final + `,{"type":"item_reference","id":"msg_a"}` + next, false},
		{"open_batch", call + next, false},
		{"missing_answer", call + "," + result + next, false},
		{"unproven_tool", final + next + "," + call + "," + result, false},
		{"pending_search", search + next, false},
		{"incomplete_search", strings.Replace(search, "completed", "in_progress", 1) + "," + final + next, false},
		{"duplicate_call", call + "," + result + "," + strings.ReplaceAll(call+","+result, "_test", "_another") + "," + final + next, false},
		{"commentary", strings.Replace(final, "final_answer", "commentary", 1) + next, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHandoffFixture(t)
			f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = true
			frame := []byte(strings.Replace(handoffPrefix, "{", `{"type":"response.create",`, 1) + handoffQuestion + "," + tc.history + "]}")
			f.cache.route.Revision = "unconfirmed/901:42/00000000-0000-4000-a000-000000000001/turn/" + openAIWSRouteTurnDigest("older")
			before := f.cache.route
			ctx, err := f.svc.WithOpenAIWSReconnectRoute(f.ctx, f.request("GET"), frame)
			require.Equal(t, before, f.cache.route)
			if !tc.allow {
				switch tc.name {
				case "bad_prefix", "too_long", "duplicate_label", "duplicate_key":
					require.ErrorIs(t, err, ErrResponsesInvalidHistory)
				default:
					require.ErrorIs(t, err, ErrOpenAIWSFreshTurnNotSent)
				}
				require.Nil(t, openAIWSReconnectFromContext(ctx))
				return
			}
			require.NoError(t, err)
			r := openAIWSReconnectFromContext(ctx)
			require.NotNil(t, r)
			require.True(t, r.needsCleanSocket())
			require.False(t, r.canMove())
			require.True(t, r.allowsTarget("901:42"))
			require.False(t, r.allowsTarget("902:43"))
			require.False(t, openAIWSIndependentFrame(frame, "", ""))
			f.cache.route.Revision = strings.Replace(before.Revision, openAIWSRouteTurnDigest("older"), openAIWSRouteTurnDigest("step"), 1)
			_, err = f.svc.WithOpenAIWSReconnectRoute(f.ctx, f.request("GET"), frame)
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			require.NotErrorIs(t, err, ErrOpenAIWSFreshTurnNotSent)
		})
	}
}

func TestWSOriginInputCompatibility(t *testing.T) {
	raw := []byte(handoffPrefix + handoffQuestion + "," + wsPinnedReason + "," + wsPinnedTool + "," + handoffResult + `,{"type":"message","id":"msg_` + strings.Repeat("a", 68) + `","role":"assistant","content":"done"},` + handoffQuestion + "]}")
	cleaned, changed, err := sanitizeOpenAIResponsesInputItemIDs(raw)
	require.NoError(t, err)
	require.True(t, changed)
	require.True(t, originInputMatches(raw, raw))
	require.True(t, originInputMatches(raw, cleaned))
	for _, field := range []string{"opaque", "saved", "{}", "old", "done"} {
		changed := strings.Replace(string(cleaned), field, "changed", 1)
		require.NotEqual(t, string(cleaned), changed)
		require.False(t, originInputMatches(raw, []byte(changed)), field)
	}
}
