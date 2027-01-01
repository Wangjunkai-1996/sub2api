//go:build unit

package service

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const (
	handoffQuestion = `{"role":"user","content":"edit"}`
	handoffResult   = `{"type":"function_call_output","call_id":"old","output":"saved"}`
	handoffPrefix   = `{"model":"gpt-5.1","stream":true,"store":false,"instructions":"do this","client_metadata":{"x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"step\"}"},"input":[`
	handoffPrior    = `{"role":"user","content":"read"},{"type":"reasoning","summary":[{"type":"summary_text","text":"read"}]},` + wsPinnedFinal + `,`
	handoffFinal    = `{"type":"response.completed","response":{"id":"resp_final","status":"completed","output":[],"usage":{"input_tokens":10,"output_tokens":2}}}`
)

func handoffToolEvents(inline bool) []string {
	items := wsPinnedTool
	events := []string{}
	if inline {
		items = wsPinnedReason + "," + items
		events = append(events, `{"type":"response.output_item.done","item":`+wsPinnedReason+`}`)
	}
	return append(events, `{"type":"response.output_item.done","item":`+wsPinnedTool+`}`, `{"type":"response.completed","response":{"id":"resp_edit","status":"completed","output":[`+items+`],"usage":{"input_tokens":10,"output_tokens":2}}}`)
}

type handoffFixture struct {
	svc      *OpenAIGatewayService
	cache    *wsRouteTestCache
	accounts []Account
	group    int64
	ctx      context.Context
}

func newHandoffFixture(t *testing.T) *handoffFixture {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	ctx = context.WithValue(ctx, ctxkey.NewAPIUserID, int64(1))
	ctx = context.WithValue(ctx, ctxkey.NewAPITokenID, int64(2))
	ctx = context.WithValue(ctx, ctxkey.NewAPIOrigin, "gateway")
	cache := &wsRouteTestCache{openAIWSSessionPreemptCacheStub: openAIWSSessionPreemptCacheStub{GatewayCache: &egressAffinityGatewayCache{}},
		route: OpenAIWSSessionRoute{AccountID: 901, RouteID: 42, Revision: "native/901:42/confirmed"}}
	slots := &egressAffinityConcurrencyCache{accountEgressCacheStub: &accountEgressCacheStub{
		acquireFn: func(_ context.Context, req AccountEgressCacheAcquireRequest, _ int) (AccountEgressAcquireResult, error) {
			x := req.Config.Candidates[0]
			if req.RequiredBindingID != "" && req.RequiredBindingID != x.BindingID {
				return AccountEgressAcquireResult{}, errors.New("wrong binding")
			}
			return AccountEgressAcquireResult{Status: AccountEgressStatusAcquired, LeaseID: req.LeaseID, BindingID: x.BindingID, RouteID: x.RouteID, IdentityID: x.IdentityID, ConfigVersion: req.Config.Version, AuthorityRevision: req.Config.AuthorityRevision, EffectiveCapacity: req.Config.EffectiveCapacity()}, nil
		}}}
	concurrency := NewConcurrencyService(slots)
	t.Cleanup(concurrency.accountEgressAllocator.Close)
	cfg := newWSFailLoudTestConfig()
	cfg.Gateway.OpenAIWS.NativeReconnectEnabled = true
	pool := newOpenAIWSConnPool(cfg)
	t.Cleanup(pool.Close)
	accounts := []Account{*openAILegacyNonBatchFailoverTestAccount(901, 42, 7, 0), *openAILegacyNonBatchFailoverTestAccount(902, 43, 7, 1)}
	for i := range accounts {
		accounts[i].Extra = map[string]any{"openai_oauth_responses_websockets_v2_enabled": true}
		accounts[i].Credentials = map[string]any{"access_token": "local", "chatgpt_account_id": "test"}
	}
	svc := &OpenAIGatewayService{cfg: cfg, cache: cache, openaiWSPool: pool, openaiWSResolver: NewOpenAIWSProtocolResolver(cfg), toolCorrector: NewCodexToolCorrector(), concurrencyService: concurrency,
		settingService: NewSettingService(accountEgressSettingRepoStub{value: string(AccountEgressPoolRolloutEnforce)}, nil),
		accountRepo:    stubOpenAIAccountRepo{accounts: accounts}}
	return &handoffFixture{svc, cache, accounts, 7, ctx}
}

func (f *handoffFixture) request(method string) *gin.Context {
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = httptest.NewRequest(method, "/v1/responses", nil).WithContext(f.ctx)
	c.Set("api_key", &APIKey{ID: 15, GroupID: &f.group})
	c.Request.Header.Set("thread-id", "thread")
	c.Request.Header.Set("session-id", "shared")
	return c
}

func (f *handoffFixture) exhaust() {
	until := time.Now().Add(7 * 24 * time.Hour)
	f.accounts[0].RateLimitResetAt = &until
	f.svc.BlockAccountScheduling(&f.accounts[0], until, "429")
}

func (f *handoffFixture) post(t *testing.T, body string, events []string) {
	t.Helper()
	peer := &httpUpstreamSequenceRecorder{responses: []*http.Response{{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: " + strings.Join(events, "\n\ndata: ") + "\n\n"))}}}
	f.svc.httpUpstream = peer
	ctx, c, account, finish := f.selectHTTP(t, body)
	defer finish()
	require.EqualValues(t, 902, account.ID)
	result, err := f.svc.Forward(ctx, c, account, []byte(body))
	require.NoError(t, err)
	require.Equal(t, 1, peer.callCount)
	require.NotNil(t, result)
	require.Positive(t, result.Usage.OutputTokens)
	if len(body) < 2048 {
		t.Logf("handoff_measured POST account=%d writes=%d input=%s", account.ID, peer.callCount, gjson.GetBytes(peer.bodies[0], "input").Raw)
	}
}

func (f *handoffFixture) selectWS(t *testing.T, c *gin.Context, body string) (context.Context, *AccountSelectionResult, error) {
	t.Helper()
	ctx, err := f.svc.WithOpenAIWSReconnectRoute(f.ctx, c, []byte(body))
	if err != nil {
		return ctx, nil, err
	}
	sel, _, err := f.svc.SelectAccountWithSchedulerForCapability(ctx, &f.group, "", f.svc.GenerateSessionHash(c, []byte(body)), "gpt-5.1", nil, OpenAIUpstreamTransportResponsesWebsocketV2Ingress, OpenAIEndpointCapabilityChatCompletions, false, false, true, PlatformOpenAI)
	return ctx, sel, err
}

func (f *handoffFixture) connect(t *testing.T, ctx context.Context, c *gin.Context, account *Account, frame string, hooks *OpenAIWSIngressHooks) (*coderws.Conn, <-chan error) {
	t.Helper()
	done := make(chan error, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		conn, err := coderws.Accept(w, req, nil)
		if err == nil {
			defer conn.CloseNow()
			err = f.svc.ProxyResponsesWebSocketFromClient(ctx, c, conn, account, "local", []byte(frame), hooks)
		}
		done <- err
	}))
	t.Cleanup(srv.Close)
	client := dialOpenAIWSExecutionScopeClient(t, srv.URL, "thread")
	t.Cleanup(func() { _ = client.CloseNow() })
	return client, done
}

// Send the supplied turn through the real ingress and a recording upstream.
func (f *handoffFixture) stream(t *testing.T, ctx context.Context, c *gin.Context, account *Account, frame string, events []string, exhaust bool, expected ...string) {
	t.Helper()
	up := &openAIWSCaptureConn{}
	for _, event := range events {
		up.events = append(up.events, []byte(event))
	}
	dial := &openAIWSCaptureDialer{conn: up}
	f.svc.openaiWSPool.setClientDialerForTest(dial)
	if !exhaust {
		c.Request.Header.Set(openAIWSTurnStateHeader, "state-of-old-account")
	}
	usageCallbacks := 0
	hooks := &OpenAIWSIngressHooks{AfterTurn: func(turn int, r *OpenAIForwardResult, _ error) {
		if r != nil && r.Usage.OutputTokens > 0 {
			usageCallbacks++
			if exhaust {
				f.exhaust()
			}
		}
	}}
	client, done := f.connect(t, ctx, c, account, frame, hooks)
	for _, event := range events {
		got := readOpenAIWSExecutionScopeEvent(t, client)
		require.Equal(t, gjson.Get(event, "type").Str, gjson.GetBytes(got, "type").Str)
	}
	if exhaust {
		writeOpenAIWSExecutionScopeRequest(t, client, `{"type":"response.create","model":"gpt-5.1","store":false,"previous_response_id":"resp_edit","input":[`+handoffResult+`]}`)
	} else {
		_ = client.CloseNow()
	}
	select {
	case err := <-done:
		if exhaust {
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
		} else {
			require.NoError(t, err)
		}
	case <-ctx.Done():
		t.Fatal("ingress stalled")
	}
	require.Len(t, up.writes, 1)
	require.Equal(t, 1, usageCallbacks)
	require.Equal(t, 1, dial.dialCount)
	raw, err := json.Marshal(up.writes[0]["input"])
	require.NoError(t, err)
	t.Logf("handoff_measured WS account=%d writes=%d input=%s", account.ID, len(up.writes), raw)
	if !exhaust {
		require.Empty(t, dial.lastHeaders.Get(openAIWSTurnStateHeader))
		if len(expected) != 0 {
			frame = expected[0]
		}
		require.JSONEq(t, gjson.Get(frame, "input").Raw, string(raw))
	}
}

func TestWSQuotaHandoff(t *testing.T) {
	for _, name := range []string{"http_progress", "quota_during_turn"} {
		t.Run(name, func(t *testing.T) {
			f := newHandoffFixture(t)
			prefix := handoffPrefix + handoffQuestion
			calls := wsPinnedReason + "," + wsPinnedTool
			if name == "http_progress" {
				f.exhaust()
				f.post(t, prefix+`]}`, handoffToolEvents(true))
			} else {
				prefix = handoffPrefix + handoffPrior + handoffQuestion
				calls = wsPinnedTool
				c := f.request("GET")
				first := strings.Replace(prefix+`]}`, `{`, `{"type":"response.create",`, 1)
				ctx, sel, err := f.selectWS(t, c, first)
				require.NoError(t, err)
				require.EqualValues(t, 901, sel.Account.ID)
				f.stream(t, ctx, c, sel.Account, first, handoffToolEvents(false), true)
				sel.ReleaseFunc()
				require.Contains(t, f.cache.route.Revision, "/tools/")
			}
			frame := strings.Replace(prefix+","+calls+","+handoffResult+`]}`, `{`, `{"type":"response.create",`, 1)
			c := f.request("GET")
			ctx, sel, err := f.selectWS(t, c, frame)
			if err != nil {
				t.Logf("handoff_measured %s reconnect_rejected=1 upstream_writes=0", name)
			}
			require.NoError(t, err)
			require.NotNil(t, sel)
			defer sel.ReleaseFunc()
			require.EqualValues(t, 902, sel.Account.ID)
			f.stream(t, ctx, c, sel.Account, frame, []string{handoffFinal}, false)
			require.True(t, f.cache.route.confirmed())
			require.EqualValues(t, 902, f.cache.route.AccountID)
			t.Logf("handoff_measured %s reconnect_rejected=0 upstream_writes=1 terminal=1 usage_callback=1", name)
		})
	}
}

const handoffPost = handoffPrefix + handoffQuestion + `]}`
const handoffResume = handoffPrefix + handoffQuestion + "," + wsPinnedReason + "," + wsPinnedTool + "," + handoffResult + `]}`

func TestHTTPToolReceiptScope(t *testing.T) {
	f := newHandoffFixture(t)
	f.exhaust()
	f.post(t, handoffPost, handoffToolEvents(true))
	require.EqualValues(t, 902, f.cache.route.AccountID)
	require.Contains(t, f.cache.route.Revision, "/tools/")
	require.NotContains(t, f.cache.route.Revision, "opaque")
	for _, tc := range []struct{ name, from, to string }{
		{"model", "gpt-5.1", "gpt-5.2"},
		{"turn", "step", "changed"},
		{"history", handoffQuestion, `{"role":"user","content":"other"}`},
		{"arguments", `"arguments":"{}"`, `"arguments":"[]"`},
		{"cipher", "opaque", "other"},
		{"injected", wsPinnedReason, wsPinnedReason + "," + wsPinnedReason},
		{"output", handoffResult, `{"type":"function_call_output","call_id":"other","output":"saved"}`},
		{"duplicate", handoffResult, handoffResult + "," + handoffResult},
		{"reference", wsPinnedReason, `{"type":"item_reference","id":"rs_a"}`},
		{"principal", "", ""},
		{"unverified", "", ""},
		{"thread", "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := f.request("GET")
			switch tc.name {
			case "principal":
				c.Request = c.Request.WithContext(context.WithValue(f.ctx, ctxkey.NewAPITokenID, int64(7)))
			case "unverified":
				c.Request = c.Request.WithContext(t.Context())
			case "thread":
				c.Request.Header.Set("thread-id", "other")
			}
			body := strings.Replace(handoffResume, tc.from, tc.to, 1)
			_, sel, err := f.selectWS(t, c, body)
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			require.Nil(t, sel)
		})
	}
	// Even a matching receipt cannot escape a subsequently disabled target.
	f.accounts[1].Status = "disabled"
	_, sel, err := f.selectWS(t, f.request("GET"), handoffResume)
	require.Error(t, err)
	require.Nil(t, sel)
}

func TestResponsesCommentaryID(t *testing.T) {
	const note = `{"type":"message","role":"assistant","phase":"commentary","content":[{"type":"output_text","text":"checking"}]}`
	const id = "msg_019deaaa-1b42-7bee-bc2b-d4aba0c00293"
	labeled := strings.Replace(note, "{", `{"id":"`+id+`",`, 1)
	for _, providerID := range []bool{false, true} {
		t.Run(map[bool]string{false: "client_label", true: "provider_label"}[providerID], func(t *testing.T) {
			f := newHandoffFixture(t)
			f.cache.route = OpenAIWSSessionRoute{}
			f.exhaust()
			delivered := note
			if providerID {
				delivered = strings.Replace(labeled, id, "msg_source", 1)
			}
			events := handoffToolEvents(false)
			events[1] = strings.Replace(events[1], wsPinnedTool, delivered+","+wsPinnedTool, 1)
			events = append([]string{`{"type":"response.output_item.done","item":` + delivered + `}`}, events...)
			f.post(t, handoffPost, events)
			before := f.cache.route
			require.Contains(t, before.Revision, "/tools/")
			body := handoffPrefix + handoffQuestion + "," + labeled + "," + wsPinnedTool + "," + handoffResult + `]}`
			for _, bad := range []string{
				strings.Replace(body, "checking", "other", 1),
				strings.Replace(body, "edit", "changed", 1),
				strings.Replace(body, id, "msg_unknown", 1),
				strings.Replace(body, `"arguments":"{}"`, `"arguments":"[]"`, 1),
				strings.Replace(body, `"id":`, `"id":"msg_other","id":`, 1),
				strings.Replace(body, "step", "different", 1),
			} {
				_, _, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(bad))
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				require.Equal(t, before, f.cache.route)
				require.Empty(t, f.cache.owners)
			}
			ctx, done, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			if providerID {
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				return
			}
			require.NoError(t, err)
			r := openAIHTTPRoute(ctx)
			require.False(t, r.canMove())
			require.True(t, r.post.verifiedPinned)
			require.True(t, RequiresOpenAIResponsesBinding(ctx))
			_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			done()
			require.Equal(t, before, f.cache.route)
			ws, err := f.svc.WithOpenAIWSReconnectRoute(f.ctx, f.request("GET"), []byte(body))
			require.NoError(t, err)
			require.False(t, openAIWSReconnectFromContext(ws).canMove())
			f.post(t, body, []string{handoffFinal})
			require.True(t, f.cache.route.pinnedHistory())
			require.Empty(t, f.cache.owners)
		})
	}
}

func TestHTTPToolReceiptDelivery(t *testing.T) {
	for _, name := range []string{"missing_done", "synthesized_output", "mismatch", "duplicate", "comment_mismatch"} {
		t.Run(name, func(t *testing.T) {
			f := newHandoffFixture(t)
			f.exhaust()
			events := handoffToolEvents(true)
			switch name {
			case "comment_mismatch":
				const note = `{"type":"message","role":"assistant","phase":"commentary","content":"reading"}`
				events = handoffToolEvents(false)
				events[1] = strings.Replace(events[1], wsPinnedTool, strings.Replace(note, "reading", "changed", 1)+","+wsPinnedTool, 1)
				events = append([]string{`{"type":"response.output_item.done","item":` + note + `}`}, events...)
			case "missing_done":
				events = events[1:]
			case "synthesized_output":
				events[2] = handoffFinal
			case "mismatch":
				events[2] = strings.Replace(events[2], "opaque", "different", 1)
			case "duplicate":
				events = append(events[:2], events[1], events[2])
			}
			f.post(t, handoffPost, events)
			require.NotContains(t, f.cache.route.Revision, "/tools/")
		})
	}
}

func TestWSHandoffHistoryLimits(t *testing.T) {
	const summary = `{"type":"reasoning","summary":[{"type":"summary_text","text":"read"}]}`
	body := handoffPrefix + handoffPrior + handoffQuestion + "," + wsPinnedTool + "," + handoffResult + `]}`
	batch := make(openAIWSReconnectBatch)
	require.True(t, batch.add(gjson.Parse(wsPinnedTool)))
	proof := batch.digest("step")
	require.True(t, openAIWSIndependentFrame([]byte(body), "", proof))
	for _, tc := range []struct{ name, from, to string }{
		{"encrypted", summary, wsPinnedReason},
		{"open", wsPinnedFinal + ",", ""},
		{"current", wsPinnedTool, summary + "," + wsPinnedTool},
		{"unfinished", "final_answer", "commentary"},
		{"duplicate", summary, `{"type":"reasoning","summary":[],"summary":[{"type":"summary_text","text":"ok"}]}`},
		{"resource", summary, `{"type":"input_file","file_id":"file"}`},
		{"item", summary, `{"type":"item_reference","id":"rs_a"}`},
		{"pending", summary, `{"type":"reasoning","summary":[],"status":"in_progress"}`},
		{"unknown", `"text":"read"`, `"text":"read","ref":"other"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte(strings.Replace(body, tc.from, tc.to, 1))
			require.False(t, openAIWSIndependentFrame(raw, "", proof))
		})
	}
}

func TestWSHandoffLookupFailure(t *testing.T) {
	f := newHandoffFixture(t)
	f.svc.accountRepo = stubOpenAIAccountRepo{accounts: f.accounts[1:]}
	ctx, sel, err := f.selectWS(t, f.request("GET"), wsResumeFull)
	require.ErrorContains(t, err, "account not found")
	require.Nil(t, sel)
	require.Zero(t, openAIWSReconnectFromContext(ctx).alternate.Load())
}

func TestHTTPToolReceiptEligibility(t *testing.T) {
	for _, name := range []string{"unverified", "unconfirmed", "native_batch", "no_token", "disabled"} {
		t.Run(name, func(t *testing.T) {
			f := newHandoffFixture(t)
			f.exhaust()
			switch name {
			case "unverified":
				f.ctx = t.Context()
			case "unconfirmed":
				f.cache.route.Revision = "unconfirmed/901:42/unknown"
			case "native_batch":
				f.cache.route.Revision += "/tools/pending"
			case "no_token":
				f.ctx = context.WithValue(f.ctx, ctxkey.NewAPITokenID, int64(0))
			case "disabled":
				f.svc.cfg.Gateway.OpenAIWS.NativeReconnectEnabled = false
			}
			before := f.cache.route
			c := f.request("POST")
			SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
			ctx, finish, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, c, []byte(handoffPost))
			if err == nil {
				defer finish()
			}
			if name == "unconfirmed" {
				require.NoError(t, err)
				route := openAIWSReconnectFromContext(ctx)
				require.NotEmpty(t, route.post.current.Owner)
				require.Empty(t, route.pin)
				require.False(t, route.canMove())
				_, _, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(handoffPost))
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			} else if name == "native_batch" {
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			} else {
				require.NoError(t, err)
				require.Nil(t, openAIWSReconnectFromContext(ctx))
			}
			require.Equal(t, before, f.cache.route)
		})
	}
}

func TestWSQuotaHandoffOpaque(t *testing.T) {
	f := newHandoffFixture(t)
	c := f.request("GET")
	first := strings.Replace(handoffPost, `{`, `{"type":"response.create",`, 1)
	ctx, sel, err := f.selectWS(t, c, first)
	require.NoError(t, err)
	require.EqualValues(t, 901, sel.Account.ID)
	f.stream(t, ctx, c, sel.Account, first, handoffToolEvents(true), true)
	sel.ReleaseFunc()
	require.Contains(t, f.cache.route.Revision, "/inline/")
	frame := strings.Replace(handoffResume, `{`, `{"type":"response.create",`, 1)
	ctx, sel, err = f.selectWS(t, f.request("GET"), frame)
	require.Error(t, err)
	require.Nil(t, sel)
	require.Zero(t, openAIWSReconnectFromContext(ctx).alternate.Load())
	require.EqualValues(t, 901, f.cache.route.AccountID)
}

func TestHTTPToolReceiptBeforeWrite(t *testing.T) {
	for _, name := range []string{"input_changed", "route_changed"} {
		t.Run(name, func(t *testing.T) {
			f := newHandoffFixture(t)
			f.exhaust()
			f.post(t, handoffPost, handoffToolEvents(true))
			frame := strings.Replace(handoffResume, `{`, `{"type":"response.create",`, 1)
			c := f.request("GET")
			ctx, sel, err := f.selectWS(t, c, frame)
			require.NoError(t, err)
			defer sel.ReleaseFunc()
			if name == "input_changed" {
				frame = strings.Replace(frame, handoffQuestion, `{"role":"user","content":"changed"}`, 1)
			} else {
				f.cache.route.Revision = "native/901:42/advanced"
			}
			dial := &openAIWSCaptureDialer{conn: &openAIWSCaptureConn{}}
			f.svc.openaiWSPool.setClientDialerForTest(dial)
			_, done := f.connect(t, ctx, c, sel.Account, frame, nil)
			select {
			case err := <-done:
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			case <-ctx.Done():
				t.Fatal("stalled")
			}
			require.Zero(t, dial.dialCount)
			require.Empty(t, dial.conn.writes)
		})
	}
}

func TestHTTPToolReceiptLargeHistory(t *testing.T) {
	f := newHandoffFixture(t)
	f.exhaust()
	question := strings.Replace(handoffQuestion, "edit", strings.Repeat("w", 4<<20), 1)
	f.post(t, strings.Replace(handoffPost, handoffQuestion, question, 1), handoffToolEvents(true))
	frame := strings.Replace(handoffResume, handoffQuestion, question, 1)
	_, sel, err := f.selectWS(t, f.request("GET"), frame)
	require.NoError(t, err)
	defer sel.ReleaseFunc()
	require.EqualValues(t, 902, sel.Account.ID)
	require.Less(t, len(f.cache.route.Revision), 512)
}

type heldResponsesUpstream struct {
	*httpUpstreamSequenceRecorder
	started, proceed chan struct{}
}

func (r *heldResponsesUpstream) Do(req *http.Request, proxyURL string, accountID int64, capacity int) (*http.Response, error) {
	resp, err := r.httpUpstreamSequenceRecorder.Do(req, proxyURL, accountID, capacity)
	close(r.started)
	select {
	case <-r.proceed:
	case <-req.Context().Done():
		return nil, req.Context().Err()
	}
	return resp, err
}

func (f *handoffFixture) selectHTTP(t *testing.T, body string) (context.Context, *gin.Context, *Account, func()) {
	t.Helper()
	c := f.request("POST")
	SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
	ctx, finish, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, c, []byte(body))
	require.NoError(t, err)
	finish = sync.OnceFunc(finish)
	t.Cleanup(finish)
	sel, _, err := f.svc.SelectAccountWithSchedulerForCapability(ctx, &f.group, "", f.svc.GenerateSessionHash(c, []byte(body)), "gpt-5.1", nil, OpenAIUpstreamTransportAny, OpenAIEndpointCapabilityChatCompletions, false, false, true, PlatformOpenAI)
	require.NoError(t, err)
	t.Cleanup(sel.ReleaseFunc)
	return ctx, c, sel.Account, finish
}

func TestResponsesDispatch(t *testing.T) {
	for _, name := range []string{"HTTP_WS", "three_HTTP", "not_sent", "portable"} {
		t.Run(name, func(t *testing.T) {
			f := newHandoffFixture(t)
			f.exhaust()
			if name == "not_sent" {
				f.post(t, handoffPost, handoffToolEvents(true))
				before := f.cache.route
				ctx, c, account, finish := f.selectHTTP(t, handoffResume)
				peer := &httpUpstreamSequenceRecorder{}
				f.svc.httpUpstream = peer
				ctx = WithOpenAIModelDispatchBudget(ctx)
				for range maxOpenAIModelDispatches {
					require.NoError(t, takeOpenAIModelDispatch(ctx, account.ID))
				}
				_, err := f.svc.Forward(ctx, c, account, []byte(handoffResume))
				require.ErrorIs(t, err, ErrOpenAIModelDispatchBudgetExhausted)
				finish()
				require.Equal(t, before, f.cache.route)
				require.Zero(t, peer.callCount)
				frame := strings.Replace(handoffResume, `{`, `{"type":"response.create",`, 1)
				ws := f.request("GET")
				ctx, s, err := f.selectWS(t, ws, frame)
				require.NoError(t, err)
				defer s.ReleaseFunc()
				f.stream(t, ctx, ws, s.Account, frame, []string{handoffFinal}, false)
				t.Log("handoff_measured not_sent HTTP_writes=0 WS_writes=1 prior_proof_retained=true resumed_terminal=1")
				return
			}
			if name == "portable" {
				f.post(t, handoffPost, handoffToolEvents(false))
				extra := openAILegacyNonBatchFailoverTestAccount(903, 44, f.group, 2)
				extra.Extra = f.accounts[1].Extra
				extra.Credentials = f.accounts[1].Credentials
				f.accounts[1].Status = "disabled"
				f.svc.accountRepo = stubOpenAIAccountRepo{accounts: append(f.accounts, *extra)}
				body := handoffPrefix + handoffQuestion + "," + wsPinnedTool + "," + handoffResult + `]}`
				_, _, post, finish := f.selectHTTP(t, body)
				finish()
				require.EqualValues(t, 903, post.ID)
				frame := strings.Replace(body, `{`, `{"type":"response.create",`, 1)
				ws := f.request("GET")
				ctx, sel, err := f.selectWS(t, ws, frame)
				require.NoError(t, err)
				defer sel.ReleaseFunc()
				require.Equal(t, post.ID, sel.Account.ID)
				require.True(t, openAIWSReconnectFromContext(ctx).canMove())
				f.stream(t, ctx, ws, sel.Account, frame, []string{handoffFinal}, false)
				t.Log("handoff_measured portable HTTP_choice=903 WS_choice=903 WS_terminal=1")
				return
			}
			body := handoffPrefix + handoffQuestion + "," + wsPinnedFinal + "," + handoffQuestion + `]}`
			frame := strings.Replace(body, `{`, `{"type":"response.create",`, 1)
			// A WS request can be selected before HTTP wins the admission CAS.
			ws := f.request("GET")
			pre, sel, err := f.selectWS(t, ws, frame)
			require.NoError(t, err)
			defer sel.ReleaseFunc()
			ctx, c, account, finish := f.selectHTTP(t, body)
			peer := &heldResponsesUpstream{&httpUpstreamSequenceRecorder{responses: []*http.Response{{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: " + handoffFinal + "\n\n"))}}}, make(chan struct{}), make(chan struct{})}
			f.svc.httpUpstream = peer
			done := make(chan error, 1)
			go func() { _, err := f.svc.Forward(ctx, c, account, []byte(body)); done <- err }()
			select {
			case <-peer.started:
			case err := <-done:
				t.Fatalf("early HTTP end %v", err)
			case <-f.ctx.Done():
				t.Fatal("timeout")
			}
			defer func() {
				close(peer.proceed)
				require.NoError(t, <-done)
				finish()
				require.Equal(t, 1, peer.callCount)
				require.EqualValues(t, 902, f.cache.route.AccountID)
				input := gjson.GetBytes(peer.bodies[0], "input").Raw
				require.JSONEq(t, gjson.Get(body, "input").Raw, input)
				t.Logf("handoff_measured concurrent=%s account=%d writes=%d input=%s", name, account.ID, peer.callCount, input)
				require.Empty(t, f.cache.owners)
			}()
			if name == "HTTP_WS" {
				_, later, err := f.selectWS(t, f.request("GET"), frame)
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				require.Nil(t, later)
				dial := &openAIWSCaptureDialer{conn: &openAIWSCaptureConn{}}
				f.svc.openaiWSPool.setClientDialerForTest(dial)
				_, end := f.connect(t, pre, ws, sel.Account, frame, nil)
				select {
				case err := <-end:
					require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				case <-f.ctx.Done():
					t.Fatal("stalled")
				}
				require.Empty(t, dial.conn.writes)
				t.Log("handoff_measured HTTP_WS HTTP_writes=1 WS_writes=0")
			} else {
				for range 2 {
					_, _, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
					require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				}
				t.Log("handoff_measured three_HTTP HTTP_writes=1 competing_blocked=2")
			}
		})
	}
}

func TestResponsesSharedPreference(t *testing.T) {
	for _, preferred := range []int64{902, 903} {
		t.Run(StableAccountEgressBindingID(preferred, 1), func(t *testing.T) {
			f := newHandoffFixture(t)
			f.exhaust()
			extra := openAILegacyNonBatchFailoverTestAccount(903, 44, f.group, 30)
			extra.Extra = f.accounts[1].Extra
			extra.Credentials = f.accounts[1].Credentials
			f.svc.accountRepo = stubOpenAIAccountRepo{accounts: append(f.accounts, *extra)}
			body := handoffPrefix + handoffQuestion + "," + wsPinnedFinal + "," + handoffQuestion + `]}`
			frame := strings.Replace(body, `{`, `{"type":"response.create",`, 1)
			ws := f.request("GET")
			hash := f.svc.GenerateSessionHash(f.request("POST"), []byte(body))
			require.Equal(t, hash, f.svc.GenerateSessionHash(ws, []byte(frame)))
			require.NoError(t, f.svc.setStickySessionAccountID(f.ctx, &f.group, hash, preferred, time.Hour))
			_, sel, err := f.selectWS(t, ws, frame)
			require.NoError(t, err)
			require.Equal(t, preferred, sel.Account.ID)
			sel.ReleaseFunc()
			_, _, post, _ := f.selectHTTP(t, body)
			require.Equal(t, preferred, post.ID)
			t.Logf("handoff_measured preferred=%d WS=%d HTTP=%d", preferred, sel.Account.ID, post.ID)
		})
	}
}

func TestResponsesFirstPOST(t *testing.T) {
	f := newHandoffFixture(t)
	f.exhaust()
	f.cache.route = OpenAIWSSessionRoute{}
	f.post(t, handoffPost, handoffToolEvents(false))
	require.True(t, f.cache.route.confirmed())
	require.Empty(t, f.cache.owners)
	body := handoffPrefix + handoffQuestion + "," + wsPinnedTool + "," + handoffResult + `]}`
	f.post(t, body, []string{`{"type":"response.output_item.done","item":{"type":"message","role":"assistant","content":"done"}}`, handoffFinal})
	require.NotContains(t, f.cache.route.Revision, "/tools/")
	require.Empty(t, f.cache.owners)
}

func TestResponsesHTTPFallback(t *testing.T) {
	for _, managed := range []bool{false, true} {
		t.Run(map[bool]string{false: "control", true: "managed"}[managed], func(t *testing.T) {
			f := newHandoffFixture(t)
			f.exhaust()
			f.svc.cfg.Gateway.OpenAIWS.NativeReconnectEnabled = managed
			body := handoffPrefix + `{"role":"user","content":"read"},` + wsPinnedReason + "," + wsPinnedFinal + "," + handoffQuestion + `]}`
			f.post(t, body, []string{handoffFinal})
			t.Log("handoff_measured fallback selected=902 terminal=1")
			if managed {
				peer := f.svc.httpUpstream.(*httpUpstreamSequenceRecorder)
				require.NotContains(t, string(peer.bodies[0]), "opaque")
				require.Contains(t, string(peer.bodies[0]), "edit")
			}
		})
	}
}

func TestResponsesHTTPFallbackBounds(t *testing.T) {
	for _, tc := range []struct{ name, history string }{
		{"open", wsPinnedReason},
		{"file", `{"type":"input_file","file_id":"file"}` + "," + wsPinnedFinal},
		{"reference", `{"type":"item_reference","id":"rs_a"}` + "," + wsPinnedFinal},
		{"incomplete", wsPinnedReason + "," + strings.Replace(wsPinnedFinal, "final_answer", "commentary", 1)},
	} {
		for _, entry := range []string{"explicit", "untagged"} {
			t.Run(entry+"/"+tc.name, func(t *testing.T) {
				f := newHandoffFixture(t)
				f.exhaust()
				body := []byte(handoffPrefix + handoffQuestion + "," + tc.history + "," + handoffQuestion + `]}`)
				c := f.request("POST")
				if entry == "explicit" {
					SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
				}
				ctx, finish, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, c, body)
				require.NoError(t, err)
				defer finish()
				sel, _, err := f.svc.SelectAccountWithSchedulerForCapability(ctx, &f.group, "", "shared", "gpt-5.1", nil, OpenAIUpstreamTransportAny, OpenAIEndpointCapabilityChatCompletions, false, false, true)
				require.Error(t, err)
				require.Nil(t, sel)
			})
		}
	}
}

func TestResponsesSentUnknown(t *testing.T) {
	for _, mode := range []string{"empty", "passthrough", "reset"} {
		t.Run(mode, func(t *testing.T) {
			f := newHandoffFixture(t)
			f.exhaust()
			f.post(t, handoffPost, handoffToolEvents(true))
			f.accounts[1].Extra["openai_passthrough"] = mode == "passthrough"
			ctx, c, account, finish := f.selectHTTP(t, handoffResume)
			peer := &httpUpstreamSequenceRecorder{responses: []*http.Response{{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(""))}}}
			attempts := 1
			if mode == "reset" {
				// The HTTP owner is entitled to its existing single reset retry.
				peer.errs = []error{io.ErrUnexpectedEOF, io.ErrUnexpectedEOF}
				attempts = 2
			}
			f.svc.httpUpstream = peer
			_, err := f.svc.Forward(ctx, c, account, []byte(handoffResume))
			require.Error(t, err)
			t.Logf("handoff_measured %s transport_attempts=%d", mode, peer.callCount)
			require.Equal(t, attempts, peer.callCount)
			finish()
			require.Empty(t, f.cache.owners)
			frame := strings.Replace(handoffResume, `{`, `{"type":"response.create",`, 1)
			ws := f.request("GET")
			next, sel, err := f.selectWS(t, ws, frame)
			writes := 0
			if err == nil && sel != nil {
				defer sel.ReleaseFunc()
				f.stream(t, next, ws, sel.Account, frame, []string{handoffFinal}, false)
				writes++
			}
			t.Logf("handoff_measured unknown HTTP_writes=%d WS_writes=%d", peer.callCount, writes)
			require.Zero(t, writes)
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			retry := f.request("POST")
			SetOpenAIClientTransport(retry, OpenAIClientTransportHTTP)
			_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, retry, []byte(handoffResume))
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
		})
	}
}

func TestResponsesPassthrough(t *testing.T) {
	f := newHandoffFixture(t)
	f.exhaust()
	f.accounts[1].Extra["openai_passthrough"] = true
	f.post(t, handoffPost, handoffToolEvents(false))
	t.Logf("handoff_measured passthrough committed_account=%d", f.cache.route.AccountID)
	require.EqualValues(t, 902, f.cache.route.AccountID)
	require.Contains(t, f.cache.route.Revision, "/tools/")
}

type expiringResponsesCache struct {
	*wsRouteTestCache
	refreshed chan struct{}
}

func (c *expiringResponsesCache) CompareAndRefreshOpenAIResponsesSessionWindow(ctx context.Context, group int64, hash string, token []byte, ttl time.Duration) (bool, error) {
	ok, err := c.wsRouteTestCache.CompareAndRefreshOpenAIResponsesSessionWindow(ctx, group, hash, token, ttl)
	if ok {
		select {
		case c.refreshed <- struct{}{}:
		default:
		}
	}
	return ok, err
}

func TestResponsesDisconnectedDrain(t *testing.T) {
	f := newHandoffFixture(t)
	f.exhaust()
	cache := &expiringResponsesCache{f.cache, make(chan struct{}, 32)}
	f.svc.cache = cache
	client, cancel := context.WithCancel(context.WithoutCancel(f.ctx))
	defer cancel()
	f.ctx = client
	ctx, c, account, finish := f.selectHTTP(t, handoffPost)
	peer := &heldResponsesUpstream{&httpUpstreamSequenceRecorder{responses: []*http.Response{{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: " + handoffFinal + "\n\n"))}}}, make(chan struct{}), make(chan struct{})}
	f.svc.httpUpstream = peer
	done := make(chan error, 1)
	go func() { _, err := f.svc.Forward(ctx, c, account, []byte(handoffPost)); done <- err }()
	select {
	case <-peer.started:
	case err := <-done:
		t.Fatalf("ended early %v", err)
	case <-time.After(3 * time.Second):
		t.Fatal("start timeout")
	}
	defer func() { close(peer.proceed); <-done; finish(); require.Empty(t, f.cache.owners) }()
	cancel()
	time.Sleep(OpenAIWSRouteOwnerTTL + time.Second)
	f.cache.mu.Lock()
	if len(cache.refreshed) == 0 {
		clear(f.cache.owners)
	}
	f.cache.mu.Unlock()
	retry := f.request("POST")
	SetOpenAIClientTransport(retry, OpenAIClientTransportHTTP)
	_, _, err := f.svc.BeginOpenAIHTTPResponses(context.WithoutCancel(f.ctx), retry, []byte(handoffPost))
	t.Logf("handoff_measured drain renewed=%v competing_rejected=%v", len(cache.refreshed) > 0, err != nil)
	require.NotEmpty(t, cache.refreshed)
	require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
}

// The HTTP handler reuses one context and excludes the failed account.
// The second transport call always succeeds if it is actually reached.
func TestResponsesRetryAfterRefusal(t *testing.T) {
	for _, name := range []string{"resetBeforeHeader", "resetBeforeOutput", "empty", "sseRateLimit", "passEmpty", "quota", "not_sent", "passthrough_not_sent"} {
		t.Run(name, func(t *testing.T) {
			f := newHandoffFixture(t)
			f.ctx = WithOpenAIModelDispatchBudget(f.ctx)
			f.accounts[0].Extra["openai_passthrough"] = name == "passEmpty" || name == "passthrough_not_sent"
			before := f.cache.route
			ctx, c, original, finish := f.selectHTTP(t, handoffPost)
			require.EqualValues(t, 901, original.ID)
			route := openAIWSReconnectFromContext(ctx)
			owner := route.post.current.Owner
			require.NotEmpty(t, owner)
			checkOwner := func() {
				t.Helper()
				got, err := route.store.readReconnectRoute(f.ctx, route.key)
				require.NoError(t, err)
				require.Equal(t, owner, got.Owner)
				_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(handoffPost))
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				frame := strings.Replace(handoffPost, `{`, `{"type":"response.create",`, 1)
				_, _, err = f.selectWS(t, f.request("GET"), frame)
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			}
			checkOwner()
			sse := func(data string) *http.Response {
				return openAIResetRetryStreamResponse("local", io.NopCloser(strings.NewReader(data)))
			}
			peer := &httpUpstreamSequenceRecorder{responses: []*http.Response{sse(""), sse(openAIResetRetryCompletedStream)}}
			switch name {
			case "resetBeforeHeader":
				peer.errs = []error{syscall.ECONNRESET}
			case "resetBeforeOutput":
				peer.responses[0].Body = &openAIStreamReadThenErrorCloser{reader: strings.NewReader(""), err: syscall.ECONNRESET}
			case "sseRateLimit":
				peer.responses[0] = sse(`data: {"type":"response.failed","response":{"id":"resp_1","status":"failed","error":{"code":"rate_limit_exceeded","message":"Concurrency limit exceeded for account, please retry later"}}}` + "\n\n")
			case "quota":
				peer.responses[0] = &http.Response{StatusCode: http.StatusTooManyRequests, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"error":{"code":"rate_limit_exceeded","message":"quota"}}`))}
			case "not_sent", "passthrough_not_sent":
				peer.errs = []error{MarkHTTPUpstreamRequestNotSent(errors.New("no connection"))}
			}
			f.svc.httpUpstream = peer
			result, err := f.svc.Forward(ctx, c, original, []byte(handoffPost))
			want := original.ID
			if !strings.HasPrefix(name, "reset") {
				var failover *UpstreamFailoverError
				require.ErrorAs(t, err, &failover)
				require.True(t, failover.ShouldRetryNextAccount())
				require.False(t, c.Writer.Written())
				require.Equal(t, 1, peer.callCount)
				if name == "quota" || strings.HasSuffix(name, "not_sent") {
					require.Equal(t, before, f.cache.route)
				}
				checkOwner()
				sel, _, selErr := f.svc.SelectAccountWithSchedulerForCapability(ctx, &f.group, "", f.svc.GenerateSessionHash(c, []byte(handoffPost)), "gpt-5.1", map[int64]struct{}{original.ID: {}}, OpenAIUpstreamTransportAny, OpenAIEndpointCapabilityChatCompletions, false, false, true, PlatformOpenAI)
				require.NoError(t, selErr)
				defer sel.ReleaseFunc()
				require.EqualValues(t, 902, sel.Account.ID)
				want = sel.Account.ID
				result, err = f.svc.Forward(ctx, c, sel.Account, []byte(handoffPost))
			}
			require.NoError(t, err)
			require.Equal(t, 2, result.Usage.OutputTokens)
			require.Equal(t, 2, peer.callCount)
			for i, raw := range peer.bodies {
				input := gjson.GetBytes(raw, "input").Raw
				require.JSONEq(t, gjson.Get(handoffPost, "input").Raw, input)
				t.Logf("handoff_measured retry=%s attempt=%d model=%s input=%s", name, i+1, gjson.GetBytes(raw, "model").Str, input)
			}
			require.Equal(t, want, f.cache.route.AccountID)
			require.True(t, f.cache.route.confirmed())
			checkOwner()
			finish()
			require.Empty(t, f.cache.owners)
			t.Logf("handoff_measured %s calls=%d completed_account=%d terminal=1 owner_unchanged=true competing_blocked=true released=true", name, peer.callCount, want)
		})
	}
}

// A WS trial may read the client's HTTP affinity. It cannot publish,
// refresh or delete that preference until the attempt is admitted.
type trialAffinityCache struct {
	egressAffinityGatewayCache
	mutations int
}

func (c *trialAffinityCache) SetSessionAccountID(context.Context, int64, string, int64, time.Duration) error {
	c.mutations++
	return nil
}

func (c *trialAffinityCache) RefreshSessionTTL(context.Context, int64, string, time.Duration) error {
	c.mutations++
	return nil
}

func (c *trialAffinityCache) DeleteSessionAccountID(context.Context, int64, string) error {
	c.mutations++
	return nil
}

func TestResponsesTrialPreservesAffinity(t *testing.T) {
	for _, advanced := range []string{"false", "true"} {
		for _, preferred := range []int64{0, 901, 902} {
			t.Run("advanced="+advanced+"/"+StableAccountEgressBindingID(preferred, 1), func(t *testing.T) {
				f := newHandoffFixture(t)
				f.exhaust()
				f.svc.rateLimitService = newOpenAIAdvancedSchedulerRateLimitService(advanced, "false")
				t.Cleanup(resetOpenAIAdvancedSchedulerSettingCacheForTest)
				f.svc.concurrencyService.cache.(*egressAffinityConcurrencyCache).ConcurrencyCache = schedulerTestConcurrencyCache{}
				c := f.request("GET")
				cache := &trialAffinityCache{}
				if preferred != 0 {
					hash := f.svc.GenerateSessionHash(c, []byte(wsResumeFull))
					cache.bindings = map[string]int64{f.svc.openAISessionCacheKey(hash): preferred}
				}
				f.cache.GatewayCache = cache
				_, sel, err := f.selectWS(t, c, wsResumeFull)
				require.NoError(t, err)
				defer sel.ReleaseFunc()
				require.EqualValues(t, 902, sel.Account.ID)
				require.Zero(t, cache.mutations)
				require.Equal(t, advanced == "true", f.svc.initializedOpenAIAccountScheduler() != nil)
				require.True(t, sel.PreserveStickyBinding())
			})
		}
	}
}

// Force all three POSTs to read the same unowned snapshot. Only the
// admission CAS may choose the winner, even before account selection.
type responsesSnapshotBarrier struct {
	*wsRouteTestCache
	ready chan struct{}
	start chan struct{}
}

func (b *responsesSnapshotBarrier) ReadOpenAIWSSessionRoute(ctx context.Context, group int64, keys OpenAIWSSessionRouteKeys) (OpenAIWSSessionRoute, error) {
	snapshot, err := b.wsRouteTestCache.ReadOpenAIWSSessionRoute(ctx, group, keys)
	b.ready <- struct{}{}
	select {
	case <-b.start:
		return snapshot, err
	case <-ctx.Done():
		return OpenAIWSSessionRoute{}, ctx.Err()
	}
}

func TestResponsesConcurrentAdmission(t *testing.T) {
	f := newHandoffFixture(t)
	before := f.cache.route
	cache := &responsesSnapshotBarrier{f.cache, make(chan struct{}, 3), make(chan struct{})}
	f.svc.cache = cache
	done := make(chan error, 3)
	release := make(chan func(), 3)
	for range 3 {
		c := f.request("POST")
		go func() {
			_, finish, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, c, []byte(handoffPost))
			if err == nil {
				release <- finish
			}
			done <- err
		}()
	}
	for range 3 {
		select {
		case <-cache.ready:
		case <-time.After(2 * time.Second):
			close(cache.start)
			t.Fatal("snapshot read stalled")
		}
	}
	close(cache.start)
	for range 3 {
		if err := <-done; err != nil {
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
		}
	}
	require.Len(t, release, 1)
	require.Len(t, f.cache.owners, 1)
	(<-release)()
	require.Empty(t, f.cache.owners)
	require.Equal(t, before, f.cache.route)
	t.Log("handoff_measured simultaneous_POST=3 admitted=1 rejected=2 writes=0 released=true")
}

// A stale request must not send on the newly selected account or release
// another instance's claim if its own lease disappeared during failover.
func TestResponsesLostOwnerDuringRetry(t *testing.T) {
	f := newHandoffFixture(t)
	ctx, c, original, finish := f.selectHTTP(t, handoffPost)
	peer := &httpUpstreamSequenceRecorder{responses: []*http.Response{openAIResetRetryStreamResponse("failed", io.NopCloser(strings.NewReader(""))), openAIResetRetryStreamResponse("ok", io.NopCloser(strings.NewReader(openAIResetRetryCompletedStream)))}}
	f.svc.httpUpstream = peer
	_, err := f.svc.Forward(ctx, c, original, []byte(handoffPost))
	var failover *UpstreamFailoverError
	require.ErrorAs(t, err, &failover)
	sel, _, err := f.svc.SelectAccountWithSchedulerForCapability(ctx, &f.group, "", f.svc.GenerateSessionHash(c, []byte(handoffPost)), "gpt-5.1", map[int64]struct{}{original.ID: {}}, OpenAIUpstreamTransportAny, OpenAIEndpointCapabilityChatCompletions, false, false, true, PlatformOpenAI)
	require.NoError(t, err)
	defer sel.ReleaseFunc()
	require.EqualValues(t, 902, sel.Account.ID)
	g := openAIWSReconnectFromContext(ctx).post
	next := g.current
	next.Owner = "responses/another"
	ok, err := f.cache.CompareAndSwapOpenAIWSSessionRoute(f.ctx, f.group, g.keys, g.current, next, time.Minute)
	require.NoError(t, err)
	require.True(t, ok)
	_, err = f.svc.Forward(ctx, c, sel.Account, []byte(handoffPost))
	require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
	finish()
	got, err := f.cache.ReadOpenAIWSSessionRoute(f.ctx, f.group, g.keys)
	require.NoError(t, err)
	require.Equal(t, next, got)
	require.Equal(t, 1, peer.callCount)
	t.Log("handoff_measured stale_retry second_writes=0 newer_owner_retained=true")
}

// A verified private tool batch can continue over HTTP on the original
// binding as soon as the WS reader is idle. It never authorizes another.
func TestResponsesPinnedIdleReader(t *testing.T) {
	f := newHandoffFixture(t)
	body := []byte(handoffResume)
	scope, _ := resolveOpenAIWSExecutionScope(f.request("POST"), body, 15)
	key := openAIWSSessionPreemptKey{f.group, 15, scope}
	store := f.svc.getOpenAIWSStateStore().(*defaultOpenAIWSStateStore)
	g, err := f.svc.readNativeWSRoute(f.ctx, store, key, "901:42")
	require.NoError(t, err)
	require.NoError(t, g.claim(f.ctx, "native"))
	var tools openAIWSToolDelivery
	require.True(t, tools.add(gjson.Parse(wsPinnedReason)))
	require.True(t, tools.add(gjson.Parse(wsPinnedTool)))
	require.NoError(t, g.complete(f.ctx, "conn", "state", tools.proof("step")))
	_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), body)
	require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
	ready, done := make(chan struct{}), make(chan error, 1)
	go func() {
		_, e := g.readNext(f.ctx, func(ctx context.Context) ([]byte, error) {
			close(ready)
			<-ctx.Done()
			return nil, ctx.Err()
		})
		f.svc.releaseOpenAIWSSessionPreemptOwner(f.ctx, key, g.current.Owner)
		done <- e
	}()
	select {
	case <-ready:
	case <-f.ctx.Done():
		t.Fatal("reader not idle")
	}
	ctx, c, a, finish := f.selectHTTP(t, handoffResume)
	require.ErrorIs(t, <-done, errOpenAIWSSessionPreempted)
	require.EqualValues(t, 901, a.ID)
	require.False(t, openAIWSReconnectFromContext(ctx).canMove())
	f.svc.httpUpstream = &httpUpstreamSequenceRecorder{responses: []*http.Response{openAIResetRetryStreamResponse("ok", io.NopCloser(strings.NewReader(openAIResetRetryCompletedStream)))}}
	_, err = f.svc.Forward(ctx, c, a, body)
	require.NoError(t, err)
	finish()
	require.Equal(t, "901:42", f.cache.route.bindingID())
	require.True(t, f.cache.route.stateless())
	require.Empty(t, f.cache.owners)
}

func TestResponsesVerifiedHistory(t *testing.T) {
	for _, mode := range []string{"plain", "private", "commentary", "second_batch"} {
		t.Run(mode, func(t *testing.T) {
			f := newHandoffFixture(t)
			f.exhaust()
			old := strings.ReplaceAll(wsPinnedReason, "opaque", "prior-account")
			prefix := handoffPrefix + handoffQuestion + "," + old + "," + wsPinnedFinal + "," + handoffQuestion
			events := handoffToolEvents(mode == "private" || mode == "second_batch")
			suffix := "," + wsPinnedTool + "," + handoffResult + "]}"
			switch mode {
			case "private", "second_batch":
				suffix = "," + wsPinnedReason + suffix
			case "commentary":
				const note = `{"type":"message","role":"assistant","phase":"commentary","content":[{"type":"output_text","text":"reviewing"}]}`
				events[1] = strings.Replace(events[1], wsPinnedTool, note+","+wsPinnedTool, 1)
				events = append([]string{`{"type":"response.output_item.done","item":` + note + `}`}, events...)
				suffix = "," + note + suffix
			}
			f.post(t, prefix+"]}", events)
			next := strings.Replace(prefix+suffix, handoffQuestion, `{"content":"edit", "role":"user"}`, 1)
			if mode == "second_batch" {
				events = handoffToolEvents(false)
				for i := range events {
					events[i] = strings.ReplaceAll(events[i], "old", "new")
				}
				f.post(t, next, events)
				next = strings.TrimSuffix(next, "]}") + "," + strings.ReplaceAll(wsPinnedTool+","+handoffResult, "old", "new") + "]}"
			}
			receipt := f.cache.route
			for _, bad := range []string{strings.Replace(next, "prior-account", "changed", 1), strings.Replace(next, `"content":"edit"`, `"content":"altered","content":"edit"`, 1), strings.Replace(next, "reviewing", "injected", 1)} {
				if bad == next {
					continue
				}
				_, _, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(bad))
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				require.Equal(t, receipt, f.cache.route)
			}
			want := strings.Replace(next, old+",", "", 1)
			f.post(t, next, []string{handoffFinal})
			out := f.svc.httpUpstream.(*httpUpstreamSequenceRecorder).bodies[0]
			require.NotContains(t, string(out), "prior-account")
			require.Contains(t, string(out), "saved")
			require.Equal(t, strings.Contains(want, "opaque"), strings.Contains(string(out), "opaque"))
			f.cache.route = receipt
			frame := strings.Replace(next, `{`, `{"type":"response.create",`, 1)
			c := f.request("GET")
			ctx, sel, err := f.selectWS(t, c, frame)
			require.NoError(t, err)
			defer sel.ReleaseFunc()
			require.EqualValues(t, 902, sel.Account.ID)
			f.stream(t, ctx, c, sel.Account, frame, []string{handoffFinal}, false, want)
		})
	}
}

func TestResponsesReselectBeforeDispatch(t *testing.T) {
	for _, ws := range []bool{true, false} {
		t.Run(map[bool]string{true: "ws", false: "http"}[ws], func(t *testing.T) {
			f := newHandoffFixture(t)
			f.exhaust()
			acc := openAILegacyNonBatchFailoverTestAccount(903, 44, f.group, 30)
			acc.Extra = f.accounts[1].Extra
			acc.Credentials = f.accounts[1].Credentials
			f.svc.accountRepo = stubOpenAIAccountRepo{accounts: append(f.accounts, *acc)}
			body := handoffPrefix + handoffQuestion + "," + wsPinnedFinal + "," + handoffQuestion + "]}"
			frame := strings.Replace(body, `{`, `{"type":"response.create",`, 1)
			hash := f.svc.GenerateSessionHash(f.request("POST"), []byte(body))
			require.NoError(t, f.svc.setStickySessionAccountID(f.ctx, &f.group, hash, 902, time.Hour))
			var ctx context.Context
			var err error
			var finish func()
			transport := OpenAIUpstreamTransportAny
			if ws {
				transport = OpenAIUpstreamTransportResponsesWebsocketV2Ingress
				ctx, err = f.svc.WithOpenAIWSReconnectRoute(f.ctx, f.request("GET"), []byte(frame))
			} else {
				ctx, finish, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
				if err == nil {
					defer finish()
				}
			}
			require.NoError(t, err)
			trial := func(cx context.Context, ex map[int64]struct{}) (int64, error) {
				sel, _, e := f.svc.SelectAccountWithSchedulerForCapability(cx, &f.group, "", hash, "gpt-5.1", ex, transport, OpenAIEndpointCapabilityChatCompletions, false, false, true, PlatformOpenAI)
				if e != nil || sel == nil || sel.Account == nil {
					return 0, e
				}
				if sel.ReleaseFunc != nil {
					sel.ReleaseFunc()
				}
				return sel.Account.ID, nil
			}
			first, e := trial(ctx, nil)
			require.NoError(t, e)
			require.EqualValues(t, 902, first)
			exclude := map[int64]struct{}{first: {}}
			sec, e := trial(ctx, exclude)
			require.NoError(t, e)
			require.EqualValues(t, 903, sec)
			t.Logf("handoff_measured pre_dispatch ws=%v initial=%d second=%d writes=0", ws, first, sec)
		})
	}
}

func TestResponsesHTTPDispatchScope(t *testing.T) {
	const owner = "responses/00000000-0000-4000-a000-000000000001"
	const nonce = "00000000-0000-4000-a000-000000000002"
	digest := openAIWSRouteTurnDigest("step")
	rev := "unconfirmed//" + nonce + "/turn/" + digest
	for _, tc := range []struct {
		name, writer, revision string
		active                 bool
	}{
		{"unbound", owner, rev, true},
		{"missing_owner", "", rev, false},
		{"invalid_owner", "responses/invalid", rev, false},
		{"native", strings.Replace(owner, "responses", "native", 1), rev, false},
		{"other_turn", owner, strings.Replace(rev, digest, openAIWSRouteTurnDigest("other"), 1), false},
		{"invalid_target", owner, strings.Replace(rev, "//", "/invalid/", 1), false},
		{"invalid_nonce", owner, strings.Replace(rev, nonce, "unknown", 1), false},
		{"pinned_without_target", owner, strings.Replace(rev, nonce, "pinned-"+nonce, 1), false},
		{"proof_without_target", owner, strings.Replace(rev, nonce, nonce+"~history", 1), false},
		{"extra", owner, rev + "/more", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := OpenAIWSSessionRoute{Owner: tc.writer, Revision: tc.revision}
			binding, id := r.httpDispatch(digest)
			require.Empty(t, binding)
			if tc.active {
				require.Equal(t, nonce, id)
			} else {
				require.Empty(t, id)
			}
			binding, id = r.httpToolWrite(digest)
			require.Empty(t, binding)
			require.Empty(t, id)
		})
	}
}

// Freeze the second handler immediately after its atomic read. Deliver the
// previous terminal, commit and release before letting admission proceed.
func TestResponsesPendingToolHandoff(t *testing.T) {
	for _, name := range []string{
		"first", "ordinary", "active", "committed", "inline", "migrated",
		"note", "steer", "note_committed", "note_late", "note_tampered", "bad_note", "multi_note", "note_file",
		"changed_prefix", "changed_tool", "another_turn", "duplicate", "another_write",
		"lost_owner", "missing_batch", "canceled", "no_release", "changed_owner", "wrong_binding",
	} {
		t.Run(name, func(t *testing.T) {
			f := newHandoffFixture(t)
			cache := &responsesSnapshotBarrier{f.cache, make(chan struct{}, 64), make(chan struct{})}
			f.svc.cache = cache
			close(cache.start)
			start := handoffPost
			if name == "ordinary" {
				start = handoffPrefix + handoffQuestion + "," + wsPinnedFinal + "," + handoffQuestion + "]}"
			}
			if name == "first" || name == "ordinary" {
				f.cache.route = OpenAIWSSessionRoute{}
			}
			if name == "migrated" {
				f.exhaust()
			}
			ctx, _, account, finish := f.selectHTTP(t, start)
			r := openAIHTTPRoute(ctx)
			require.NotNil(t, r.attemptBody(account, []byte(start)))
			require.NoError(t, r.post.dispatch(ctx))
			d := newResponsesStreamDelivery(ctx)
			frames := handoffToolEvents(name == "inline")
			if name == "missing_batch" {
				frames = []string{handoffFinal}
			}
			for _, event := range frames {
				d.observe(gjson.Get(event, "type").Str, []byte(event))
			}
			require.True(t, d.completed)
			body := strings.TrimSuffix(start, "]}") + "," + wsPinnedTool + "," + handoffResult + "]}"
			switch name {
			case "committed":
				d.commit(ctx)
			case "note", "steer", "note_committed", "note_late", "note_tampered", "bad_note", "multi_note", "note_file":
				note := `{"type":"message","role":"developer","content":[{"type":"input_text","text":"more"}]}`
				switch name {
				case "steer":
					note = handoffQuestion
				case "note_committed", "note_late":
					d.commit(ctx)
					if name == "note_late" {
						finish()
					}
				case "note_tampered":
					body = strings.Replace(body, "edit", "changed", 1)
				case "bad_note":
					note = `{"role":"developer","role":"assistant","content":"ambiguous"}`
				case "multi_note":
					note += "," + handoffQuestion
				case "note_file":
					note = `{"role":"user","content":[{"type":"input_file","file_id":"file"}]}`
				}
				body = strings.TrimSuffix(body, "]}") + "," + note + "]}"
			case "inline":
				body = handoffResume
			case "changed_prefix":
				body = strings.Replace(body, "edit", "changed", 1)
			case "changed_tool":
				body = strings.ReplaceAll(body, "old", "other")
			case "another_turn":
				body = strings.Replace(body, "step", "other", 1)
			case "duplicate":
				body = handoffPost
			}
			// A compatibility reader may receive the original writer's continuation.
			f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = true
			cache.ready = make(chan struct{}, 64)
			cache.start = make(chan struct{})
			next, cancel := context.WithCancel(f.ctx)
			defer cancel()
			client := f.request("POST")
			type admission struct {
				ctx    context.Context
				finish func()
				err    error
			}
			result := make(chan admission, 1)
			go func() {
				x, done, err := f.svc.BeginOpenAIHTTPResponses(next, client, []byte(body))
				result <- admission{x, done, err}
			}()
			select {
			case <-cache.ready:
			case <-time.After(time.Second):
				close(cache.start)
				t.Fatal("missing admission read")
			}
			if name == "another_write" {
				require.NoError(t, r.post.beforeWrite(ctx, false, "step"))
			}
			if name != "committed" && name != "note_committed" && name != "note_late" && name != "lost_owner" {
				d.commit(ctx)
			}
			if name == "changed_owner" {
				other := r.post.current
				other.Owner = "responses/00000000-0000-4000-a000-000000000001"
				require.NoError(t, r.post.swap(ctx, other))
			}
			if name == "wrong_binding" {
				f.cache.route.RouteID++
			}
			if name != "no_release" && name != "note_late" {
				finish()
			}
			if name == "canceled" {
				cancel()
			}
			close(cache.start)
			got := <-result
			if got.finish != nil {
				defer got.finish()
			}
			switch name {
			case "first", "ordinary", "active", "committed", "inline", "migrated", "note", "steer", "note_committed", "note_late":
				require.NoError(t, got.err)
				joined := openAIHTTPRoute(got.ctx)
				require.NotNil(t, joined)
				require.Equal(t, account.ID, joined.pin.AccountID)
				require.True(t, joined.requiresBoundSelection())
				require.False(t, joined.canMove())
				require.Equal(t, body, string(joined.attemptBody(account, []byte(body))))
				require.Len(t, f.cache.owners, 1)
			default:
				if name == "canceled" {
					require.True(t, errors.Is(got.err, context.Canceled) || errors.Is(got.err, ErrOpenAIWSReconnectRejected))
				} else {
					require.ErrorIs(t, got.err, ErrOpenAIWSReconnectRejected)
				}
				if name == "no_release" || name == "changed_owner" {
					require.Len(t, f.cache.owners, 1)
				} else {
					require.Empty(t, f.cache.owners)
				}
			}
		})
	}
}

// HTTP can receive a fully inline transcript with item labels that are
// unsupported for cross-account WS recovery. Only the exact original input
// and the delivered batch may resume, and only on the original binding.
func TestResponsesBoundLabels(t *testing.T) {
	for _, tc := range []struct{ name, prior, call, result string }{
		{"long", `{"type":"message","id":"msg_` + strings.Repeat("1", 80) + `","role":"user","content":"edit"}`, wsPinnedTool, handoffResult},
		{"custom", handoffQuestion, `{"type":"custom_tool_call","id":"ctc_example","call_id":"old","name":"patch","input":"change"}`, `{"type":"custom_tool_call_output","id":"ctco_local","call_id":"old","output":"saved"}`},
		{"nullable", `{"role":"user","content":"edit","id":null}`, wsPinnedTool, handoffResult},
		{"local", `{"role":"user","content":"edit","id":"msg_019deaaa-1b42-7bee-bc2b-d4aba0c00293"}`, wsPinnedTool, handoffResult},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHandoffFixture(t)
			f.cache.route = OpenAIWSSessionRoute{}
			f.exhaust()
			events := handoffToolEvents(false)
			for i := range events {
				events[i] = strings.ReplaceAll(events[i], wsPinnedTool, tc.call)
			}
			prefix := handoffPrefix + tc.prior
			f.post(t, prefix+"]}", events)
			before := f.cache.route
			require.Contains(t, before.Revision, "/tools/")
			body := prefix + "," + tc.call + "," + tc.result + "]}"
			require.False(t, openAIWSIndependentFrame([]byte(body), "", strings.Split(before.Revision, "/tools/")[1]))
			for _, bad := range []string{
				strings.Replace(body, "step", "other", 1),
				strings.Replace(body, "gpt-5.1", "other", 1),
				strings.Replace(body, tc.prior, `{"role":"user","content":"changed"}`, 1),
				strings.Replace(body, `"name":`, `"name":"other","name":`, 1),
				strings.Replace(body, `"call_id":"old"`, `"call_id":"other"`, 1),
				strings.Replace(body, tc.result, tc.result+","+tc.result, 1),
				strings.Replace(body, tc.result, `{"type":"item_reference","id":"rs_other"}`, 1),
				strings.Replace(body, tc.result, `{"type":"function_call_output","call_id":"old","output":[{"type":"input_file","file_id":"file_x"}]}`, 1),
				strings.Replace(body, tc.call, `{"type":"message","role":"assistant","content":"extra"},`+tc.call, 1),
			} {
				_, _, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(bad))
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				require.Equal(t, before, f.cache.route)
			}
			ctx, done, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			require.NoError(t, err)
			r := openAIHTTPRoute(ctx)
			require.NotNil(t, r)
			require.False(t, r.canMove())
			require.True(t, r.post.verifiedPinned)
			require.True(t, RequiresOpenAIResponsesBinding(ctx))
			done()
			require.Equal(t, before, f.cache.route)
			f.post(t, body, []string{handoffFinal})
			require.True(t, f.cache.route.pinnedHistory())
			require.Empty(t, f.cache.owners)
		})
	}
}

// The origin already accepted this transcript. A standalone WS replay
// would reject its historical search event. A later HTTP delivery can
// authenticate the unchanged prefix for one binding, not for migration.
func TestResponsesAttestedPrefix(t *testing.T) {
	const search = `{"type":"web_search_call","status":"completed","action":{"type":"search","query":"read"}}`
	for _, tc := range []struct{ name, item string }{
		{"search", search},
		{"search_id", strings.Replace(search, `"status"`, `"id":"ws_v1","status"`, 1)},
		{"plain_search", search},
		{"plain_steer", `{"type":"message","role":"assistant","phase":"commentary","content":"work"},` + handoffQuestion},
		{"steer", `{"type":"message","role":"assistant","phase":"commentary","content":"work"},` + handoffQuestion},
		{"collision", wsPinnedTool + "," + handoffResult},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHandoffFixture(t)
			f.cache.route = OpenAIWSSessionRoute{}
			f.exhaust()
			prefix := handoffPrefix + handoffQuestion + "," + wsPinnedReason + "," + tc.item + "," + wsPinnedFinal + "," + handoffQuestion
			if strings.HasPrefix(tc.name, "plain_") {
				prefix = strings.Replace(prefix, wsPinnedReason+",", "", 1)
			}
			// Simulate a receipt produced by the previous writer. It stored the
			// original input regardless of whether that input was independently portable.
			c := f.request("POST")
			scope, _ := resolveOpenAIWSExecutionScope(c, []byte(prefix+"]}"), getAPIKeyIDFromContext(c))
			digest := responsesInputDigest(scope, []byte(prefix+"]}"), -1)
			batch := make(openAIWSReconnectBatch)
			require.True(t, batch.add(gjson.Parse(wsPinnedTool)))
			f.cache.route = OpenAIWSSessionRoute{AccountID: 902, RouteID: 43, Revision: "responses/902:43/00000000-0000-4000-8000-000000000000/" + (responsesHistory{}).receipt(digest, false) + "/tools/" + batch.digest("step")}
			f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = true
			before := f.cache.route
			body := prefix + "," + wsPinnedTool + "," + handoffResult + "]}"
			for _, bad := range []string{
				strings.Replace(body, "done", "altered", 1),
				strings.Replace(body, `"edit"`, `"edited"`, 1),
				strings.Replace(body, "step", "new", 1),
				strings.Replace(body, "gpt-5.1", "other", 1),
				strings.Replace(body, `"arguments":"{}"`, `"arguments":"[]"`, 1),
				strings.Replace(body, handoffResult, handoffResult+","+handoffResult, 1),
				strings.Replace(body, handoffResult, `{"type":"custom_tool_call_output","call_id":"old","output":"text"}`, 1),
				strings.Replace(body, handoffResult, `{"type":"function_call_output","call_id":"old","output":[{"type":"input_file","file_id":"file_x"}]}`, 1),
				strings.Replace(body, wsPinnedTool, search+","+wsPinnedTool, 1),
			} {
				require.NotEqual(t, body, bad)
				_, _, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(bad))
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				require.Equal(t, before, f.cache.route)
			}
			ctx, done, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, c, []byte(body))
			if tc.name == "collision" {
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				return
			}
			require.NoError(t, err)
			r := openAIHTTPRoute(ctx)
			require.NotNil(t, r)
			require.True(t, r.post.verifiedPinned)
			require.True(t, RequiresOpenAIResponsesBinding(ctx))
			require.False(t, r.canMove())
			require.False(t, r.allowsTarget("901:42"))
			_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			done()
			require.Equal(t, before, f.cache.route)
			f.post(t, body, []string{handoffFinal})
			require.EqualValues(t, 902, f.cache.route.AccountID)
			require.Empty(t, f.cache.owners)
		})
	}
}
