//go:build unit

package service

import (
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/kkaiattribution"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const priorSummary = `{"type":"reasoning","summary":[{"type":"summary_text","text":"read"}]}`
const priorDecorated = `{"type":"reasoning","id":"rs_opaque","content":null,"encrypted_content":null,"summary":[{"type":"summary_text","text":"read"}]}`

func startResponsesContinuation(t *testing.T, prior string) (*handoffFixture, string) {
	t.Helper()
	f := newHandoffFixture(t)
	batch := make(openAIWSReconnectBatch)
	require.True(t, batch.add(gjson.Parse(wsPinnedTool)))
	f.cache.route.Revision += "/tools/" + batch.digest("step")
	body := handoffPrefix + strings.Replace(handoffPrior, priorSummary, prior, 1) + handoffQuestion + "," + wsPinnedTool + "," + handoffResult + `]}`
	return f, body
}

// Record a real second batch, including the actual input written to A.
func continueOnOriginal(t *testing.T, f *handoffFixture, body string) string {
	t.Helper()
	next := strings.ReplaceAll(wsPinnedTool, "old", "next")
	frames := handoffToolEvents(false)
	stream := "data: " + strings.ReplaceAll(strings.Join(frames, "\n\ndata: "), wsPinnedTool, next) + "\n\n"
	peer := &httpUpstreamSequenceRecorder{responses: []*http.Response{{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader(stream))}}}
	f.svc.httpUpstream = peer
	ctx, c, acct, finish := f.selectHTTP(t, body)
	defer finish()
	require.EqualValues(t, 901, acct.ID)
	// The routing layer must never rewrite the original binding's input.
	require.Equal(t, body, string(openAIHTTPRoute(ctx).attemptBody(acct, []byte(body))))
	_, err := f.svc.Forward(ctx, c, acct, []byte(body))
	require.NoError(t, err)
	require.Equal(t, 1, peer.callCount)
	require.Contains(t, f.cache.route.Revision, "/tools/")
	// Existing store=false OAuth normalization can discard item IDs.
	// Verify the actual wire history and private payload independently.
	wire := gjson.GetBytes(peer.bodies[0], "input.1")
	require.Equal(t, gjson.Get(body, "input.1.summary.0.text").Str, wire.Get("summary.0.text").Str)
	require.Equal(t, gjson.Get(body, "input.1.encrypted_content").Raw, wire.Get("encrypted_content").Raw)
	return strings.TrimSuffix(body, "]}") + "," + next + "," + strings.ReplaceAll(handoffResult, "old", "next") + "]}"
}

func TestResponsesRollingReader(t *testing.T) {
	f, body := startResponsesContinuation(t, wsPinnedReason)
	f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = true
	before := f.cache.route
	// An unrelated user task must not inherit the native tool receipt.
	for _, ordinary := range []string{handoffPost, strings.Replace(handoffPost, "step", "another", 1)} {
		ctx, done, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(ordinary))
		require.NoError(t, err)
		require.Nil(t, openAIHTTPRoute(ctx))
		done()
		require.Equal(t, before, f.cache.route)
	}
	ctx, done, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
	require.NoError(t, err)
	require.NotNil(t, openAIHTTPRoute(ctx))
	require.True(t, RequiresOpenAIResponsesBinding(ctx))
	require.False(t, openAIHTTPRoute(ctx).canMove())
	done()
	require.Equal(t, before, f.cache.route)
	tampered := strings.Replace(body, `"name":"edit"`, `"name":"other"`, 1)
	_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(tampered))
	require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
	require.Equal(t, before, f.cache.route)

	// Emulate the next producer, then return to the managed reader.
	f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = false
	next := continueOnOriginal(t, f, body)
	f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = true
	require.True(t, f.cache.route.stateless())
	require.True(t, f.cache.route.pinnedHistory())
	ctx, done, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(next))
	require.NoError(t, err)
	defer done()
	require.NotNil(t, openAIHTTPRoute(ctx))
	require.False(t, openAIHTTPRoute(ctx).canMove())
	require.True(t, openAIHTTPRoute(ctx).history.pinnedOnly)
	// The preceding slot must understand an outstanding HTTP write.
	e := openAIHTTPRoute(ctx).post
	e.target = f.cache.route.bindingID()
	require.NoError(t, e.dispatch(ctx))
	m := f.cache.route.dispatchMarker()
	require.NotEmpty(t, m.nonce)
	require.False(t, m.http)
	e.refused(ctx)
	_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(next))
	require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
}

func TestResponsesContinuationPolicy(t *testing.T) {
	for _, test := range []struct{ name, prior string }{
		{"private", wsPinnedReason},
		{"public", priorDecorated},
		{"minimal", priorSummary},
	} {
		t.Run(test.name, func(t *testing.T) {
			f, body := startResponsesContinuation(t, test.prior)
			next := continueOnOriginal(t, f, body)
			require.NotContains(t, f.cache.route.Revision, "opaque")
			unchanged := f.cache.route
			for _, shape := range []string{priorDecorated, strings.Replace(priorDecorated, `"id":"rs_opaque",`, "", 1), strings.Replace(priorDecorated, `"content":null,"encrypted_content":null,`, "", 1), priorSummary} {
				input := strings.Replace(next, test.prior, shape, 1)
				if test.prior == wsPinnedReason {
					input = next
				}
				ctx, finish, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(input))
				require.NoError(t, err)
				route := openAIHTTPRoute(ctx)
				require.Equal(t, test.prior != wsPinnedReason, route.canMove())
				require.Equal(t, test.prior == wsPinnedReason, route.history.pinnedOnly)
				finish()
				require.Equal(t, unchanged, f.cache.route)
				if test.prior == wsPinnedReason {
					break
				}
			}
			for _, bad := range []string{strings.Replace(next, `"saved"`, `"changed"`, 1), strings.Replace(next, `"read"`, `"other"`, 1), strings.Replace(next, test.prior, `{"type":"item_reference","id":"rs_a"}`, 1)} {
				_, _, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(bad))
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			}
			if test.prior == wsPinnedReason {
				f.exhaust()
				_, sel, err := f.selectWS(t, f.request("GET"), next)
				require.Error(t, err)
				require.Nil(t, sel)
				require.Equal(t, unchanged, f.cache.route)
			}
		})
	}
	for name, item := range map[string]string{
		"empty_cipher":   strings.Replace(priorDecorated, `"encrypted_content":null`, `"encrypted_content":""`, 1),
		"non_null":       strings.Replace(priorDecorated, `"content":null`, `"content":[]`, 1),
		"reference":      strings.Replace(priorDecorated, `"id":"rs_opaque"`, `"id":"rs_opaque","item_id":"rs_other"`, 1),
		"status":         strings.Replace(priorDecorated, `"content":null`, `"status":"in_progress"`, 1),
		"duplicate":      priorDecorated + "," + priorDecorated,
		"unclosed":       wsPinnedReason,
		"current":        wsPinnedReason,
		"current_public": priorDecorated,
	} {
		t.Run(name, func(t *testing.T) {
			f, body := startResponsesContinuation(t, item)
			if name == "unclosed" {
				body = strings.Replace(body, wsPinnedFinal+",", "", 1)
			}
			if strings.HasPrefix(name, "current") {
				body = strings.Replace(body, item+",", "", 1)
				body = strings.Replace(body, wsPinnedTool, item+","+wsPinnedTool, 1)
			}
			_, _, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
		})
	}
	t.Run("legacy receipt is strict", func(t *testing.T) {
		f, body := startResponsesContinuation(t, priorSummary)
		ctx, finish, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
		require.NoError(t, err)
		scope := openAIHTTPRoute(ctx).key.sessionHash
		finish()
		p := responsesInputDigest(scope, []byte(body), -1)
		version := "responses/901:42/old/" + (responsesHistory{}).receipt(p, false)
		var h responsesHistory
		require.True(t, h.match(scope, []byte(body), version, p.count))
		require.False(t, h.match(scope, []byte(strings.Replace(body, priorSummary, priorDecorated, 1)), version, p.count))
	})
}

func TestResponsesRefusalBoundaries(t *testing.T) {
	for _, mode := range []string{"cold", "lost_owner", "previous_attempt", "missing_proof", "busy", "short", "started", "unsigned_error"} {
		t.Run(mode, func(t *testing.T) {
			f, body := startResponsesContinuation(t, wsPinnedReason)
			f.exhaust()
			c := f.request("POST")
			if mode != "missing_proof" {
				c.Set(kkaiattribution.ResponsesRefusalHeader, func() string { return "verified" })
			}
			ctx, finish, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, c, []byte(body))
			require.NoError(t, err)
			defer finish()
			r := openAIHTTPRoute(ctx)
			if mode == "short" {
				until := time.Now().Add(time.Second)
				f.accounts[0].RateLimitResetAt = &until
			}
			err = f.svc.boundResponsesFailure(ctx, r, ErrAccountEgressNoRoute)
			if mode == "short" {
				require.False(t, errors.Is(err, errResponsesBindingCooling))
			}
			switch mode {
			case "lost_owner":
				finish()
			case "previous_attempt":
				MarkResponsesForwardStarted(ctx)
			case "unsigned_error":
				err = ErrAccountEgressNoRoute
			case "busy":
				err = ErrAccountEgressCapacityFull
			}
			ok := WriteResponsesBindingRefusal(ctx, c, err, mode == "started")
			require.Equal(t, mode == "cold", ok)
			if ok {
				require.Equal(t, http.StatusBadRequest, c.Writer.Status())
				require.Equal(t, "verified", c.Writer.Header().Get(kkaiattribution.ResponsesRefusalHeader))
				require.Empty(t, f.cache.owners)
			} else {
				require.Empty(t, c.Writer.Header().Get(kkaiattribution.ResponsesRefusalHeader))
			}
		})
	}
}

func TestResponsesContinuationTransport(t *testing.T) {
	for _, mode := range []string{"strict", "session", "bridge", "native", "interrupted", "stopped", "affinity", "different_egress"} {
		t.Run(mode, func(t *testing.T) {
			f, first := startResponsesContinuation(t, wsPinnedReason)
			second := continueOnOriginal(t, f, first)
			ctx, err := f.svc.WithOpenAIWSReconnectRoute(f.ctx, f.request("GET"), []byte(second))
			require.NoError(t, err)
			r := openAIWSReconnectFromContext(ctx)
			require.False(t, r.canMove())
			require.True(t, r.history.pinnedOnly)
			old := f.cache.route
			guard, err := f.svc.readNativeWSRoute(ctx, r.store, r.key, old.bindingID())
			require.NoError(t, err)
			require.True(t, old.pinnedHistory())
			switch mode {
			case "affinity":
				require.ErrorIs(t, r.store.updateSharedSessionRoute(ctx, f.group, r.key.sessionHash, old.bindingID(), 0, time.Minute), ErrOpenAIWSReconnectRejected)
			case "different_egress":
				require.False(t, r.allowsTarget("901:43"))
				require.False(t, r.allowsTarget("902:43"))
			case "strict", "session", "bridge":
				require.ErrorIs(t, guard.claim(ctx, mode), ErrOpenAIWSReconnectRejected)
			default:
				require.NoError(t, guard.claim(ctx, "native"))
				require.NoError(t, guard.beforeWrite(ctx, false, "step"))
				require.True(t, guard.current.pinnedHistory())
				nonce := guard.current.nativeWriteNonce(openAIWSRouteTurnDigest("step"))
				require.NotEmpty(t, nonce)
				_, batch, _ := strings.Cut(old.Revision, "/tools/")
				switch mode {
				case "stopped":
					require.NoError(t, guard.retainPrevious(ctx, batch))
				case "native":
					require.NoError(t, guard.commit(ctx, batch, ""))
					require.Contains(t, guard.current.Revision, "/"+nonce+"/tools/")
				}
				require.True(t, guard.current.pinnedHistory())
				_, err := r.store.routes.CompareAndDeleteOpenAIResponsesSessionWindow(ctx, f.group, guard.keys.OwnerWindow, []byte(guard.current.Owner))
				require.NoError(t, err)
				old = f.cache.route
			}
			require.Equal(t, old, f.cache.route)
			f.exhaust()
			if mode == "interrupted" || mode == "stopped" {
				second = strings.Replace(second, "step", "next-turn", 1)
				_, _, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(second))
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				return
			}
			ctx, finish, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(second))
			require.NoError(t, err)
			defer finish()
			r = openAIHTTPRoute(ctx)
			require.True(t, r.history.pinnedOnly)
			require.False(t, r.canMove())
			require.False(t, r.allowsTarget("902:43"))
		})
	}
}

func TestResponsesPublicReplayAfterMigration(t *testing.T) {
	f, body := startResponsesContinuation(t, priorDecorated)
	f.exhaust()
	f.post(t, body, []string{handoffFinal})
	require.NotEmpty(t, f.cache.route.cleanupReceipt())
	orig := f.cache.route.cleanupReceipt()
	for i := 0; i < 2; i++ {
		if i > 0 {
			// Simulate a reconnect on a fresh pool with the same route store.
			// The capture socket supplies only one turn's worth of events.
			f.svc.openaiWSPool = newOpenAIWSConnPool(f.svc.cfg)
			t.Cleanup(f.svc.openaiWSPool.Close)
		}
		body = strings.TrimSuffix(body, "]}") + "," + wsPinnedFinal + "," + handoffQuestion + "]}"
		frame := strings.Replace(body, `{`, `{"type":"response.create",`, 1)
		c := f.request("GET")
		ctx, sel, err := f.selectWS(t, c, frame)
		require.NoError(t, err)
		require.EqualValues(t, 902, sel.Account.ID)
		f.stream(t, ctx, c, sel.Account, frame, []string{handoffFinal}, false, strings.Replace(frame, priorDecorated, priorSummary, 1))
		sel.ReleaseFunc()
		require.Equal(t, orig, f.cache.route.cleanupReceipt())
		require.Less(t, len(f.cache.route.Revision), 512)
		require.Equal(t, 1, strings.Count(f.cache.route.Revision, "v2:"))
	}
	wrong := strings.Replace(body, `"text":"read"`, `"text":"changed"`, 1)
	_, _, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(wrong))
	require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
	f.post(t, body, []string{handoffFinal})
	sent := f.svc.httpUpstream.(*httpUpstreamSequenceRecorder).bodies[0]
	require.JSONEq(t, priorSummary, gjson.GetBytes(sent, "input.1").Raw)
}

func TestResponsesRefusalAdmission(t *testing.T) {
	for _, mode := range []string{"shared_cooldown", "no_batch", "short", "capacity", "uncertain", "pool_refresh", "pool_selection"} {
		t.Run(mode, func(t *testing.T) {
			if strings.HasPrefix(mode, "pool_") {
				f, ctx, c, slots, _ := newPoolResponsesTurn(t, "earlier")
				if mode == "pool_selection" {
					slots.coolingAccountID = 901
				}
				sel, err := (&GatewayService{}).SelectBoundResponsesForPool(ctx, f.svc, &f.group, "gpt-5.1", nil)
				if mode == "pool_refresh" {
					require.NoError(t, err)
					f.exhaust()
					err = f.svc.RecheckBoundResponsesForPool(ctx, &f.group, "gpt-5.1", sel, sel.Account)
					sel.ReleaseFunc()
				}
				require.ErrorIs(t, err, errResponsesBindingCooling)
				c.Set(kkaiattribution.ResponsesRefusalHeader, func() string { return "verified" })
				require.True(t, WriteResponsesBindingRefusal(ctx, c, err, false))
				require.Equal(t, 400, c.Writer.Status())
				return
			}
			f, body := startResponsesContinuation(t, wsPinnedReason)
			if mode == "no_batch" {
				peer := &httpUpstreamSequenceRecorder{responses: []*http.Response{{StatusCode: 200, Header: http.Header{"Content-Type": {"text/event-stream"}}, Body: io.NopCloser(strings.NewReader("data: " + handoffFinal + "\n\n"))}}}
				f.svc.httpUpstream = peer
				ctx, c, a, finish := f.selectHTTP(t, body)
				_, err := f.svc.Forward(ctx, c, a, []byte(body))
				require.NoError(t, err)
				finish()
				require.True(t, f.cache.route.pinnedHistory())
				require.NotContains(t, f.cache.route.Revision, "/tools/")
				body = strings.Replace(strings.TrimSuffix(body, "]}")+","+wsPinnedFinal+","+handoffQuestion+"]}", "step", "later", 1)
				f.exhaust()
			}
			c := f.request("POST")
			c.Set(kkaiattribution.ResponsesRefusalHeader, func() string { return "verified" })
			ctx, finish, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, c, []byte(body))
			require.NoError(t, err)
			defer finish()
			r := openAIHTTPRoute(ctx)
			require.True(t, r.post.verifiedPinned)
			if mode == "no_batch" {
				require.Empty(t, r.pinnedBatch)
			}
			switch mode {
			case "shared_cooldown":
				require.Nil(t, f.accounts[0].RateLimitResetAt)
				f.svc.concurrencyService.cache.(*egressAffinityConcurrencyCache).coolingAccountID = 901
				_, _, err = f.svc.SelectAccountWithSchedulerForCapability(ctx, &f.group, "", "", "gpt-5.1", nil, OpenAIUpstreamTransportAny, OpenAIEndpointCapabilityResponses, false, false, true, PlatformOpenAI)
				var cooldown *OpenAI429CooldownError
				require.ErrorAs(t, err, &cooldown)
			case "short":
				err = f.svc.boundResponsesFailure(ctx, r, &OpenAI429CooldownError{RetryAfter: 20 * time.Second})
			case "uncertain":
				f.exhaust()
				err = f.svc.boundResponsesFailure(ctx, r, ErrOpenAI429RecoveryUnavailable)
			case "capacity":
				err = f.svc.boundResponsesFailure(ctx, r, ErrAccountEgressCapacityFull)
			default:
				err = f.svc.boundResponsesFailure(ctx, r, ErrAccountEgressNoRoute)
			}
			want := mode == "no_batch" || mode == "shared_cooldown"
			require.Equal(t, want, errors.Is(err, errResponsesBindingCooling))
			require.Equal(t, want, WriteResponsesBindingRefusal(ctx, c, err, false))
		})
	}
}

// An existing HTTP transcript is not a certified WS recovery. Carry
// ownership through completion and preserve the original binding. Its
// returned tools must not enable migration even with valid call IDs.
func TestResponsesHTTPAffinity(t *testing.T) {
	for _, managed := range []bool{false, true} {
		t.Run(map[bool]string{false: "direct", true: "managed"}[managed], func(t *testing.T) {
			f := newHandoffFixture(t)
			f.cache.route = OpenAIWSSessionRoute{}
			f.exhaust()
			prior := handoffPrefix + handoffQuestion + "," + wsPinnedFinal + "," + handoffQuestion
			// A legacy completion without a tool proof grants no new authority.
			f.post(t, prior+"]}", []string{handoffFinal})
			f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = managed
			before := f.cache.route
			require.True(t, before.confirmed())
			require.NotContains(t, before.Revision, "/tools/")
			body := prior + "," + wsPinnedTool + "," + handoffResult + "]}"
			require.ErrorIs(t, f.svc.CheckForeignResponsesRoute(f.ctx, f.request("POST"), []byte(body)), ErrOpenAIWSReconnectRejected)
			ctx, done, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			require.NoError(t, err)
			r := openAIHTTPRoute(ctx)
			require.NotNil(t, r)
			require.True(t, r.httpAffinityOnly)
			require.True(t, RequiresOpenAIResponsesBinding(ctx))
			require.False(t, r.canMove())
			require.False(t, r.post.verifiedPinned)
			require.False(t, r.allowsTarget("901:42"))
			require.True(t, r.allowsTarget("902:43"))
			_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			done()
			require.Equal(t, before, f.cache.route)
			f.post(t, body, []string{handoffFinal})
			require.Empty(t, f.cache.owners)
			require.True(t, f.cache.route.confirmed())
			require.EqualValues(t, 902, f.cache.route.AccountID)
		})
	}
}

func TestResponsesOriginReceipt(t *testing.T) {
	const search = `{"type":"web_search_call","status":"completed","action":{"type":"search","query":"read"}}`
	for _, tc := range []struct {
		name, history string
		inline        bool
	}{
		{"bare", "", false}, {"search", search + ",", false}, {"privateSearch", wsPinnedReason + "," + search + ",", false},
		{"publicSearch", priorDecorated + "," + search + ",", false}, {"inlineSearch", search + ",", true}, {"inlineBare", "", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newHandoffFixture(t)
			f.exhaust()
			f.cache.route = OpenAIWSSessionRoute{}
			f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = false
			prior := handoffPrefix + handoffQuestion + "," + tc.history + wsPinnedFinal + "," + handoffQuestion
			f.post(t, prior+"]}", handoffToolEvents(tc.inline))
			require.True(t, f.cache.route.confirmed())
			f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = true
			require.True(t, f.cache.route.pinnedHistory())
			require.Contains(t, f.cache.route.Revision, "/tools/")
			body := prior + ","
			if tc.inline {
				body += wsPinnedReason + ","
			}
			body += wsPinnedTool + "," + handoffResult + "]}"
			ctx, finish, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			require.NoError(t, err)
			r := openAIHTTPRoute(ctx)
			require.NotNil(t, r)
			require.True(t, r.requiresBoundSelection())
			require.False(t, r.canMove())
			require.True(t, r.post.verifiedPinned)
			require.False(t, r.allowsTarget("901:42"))
			require.False(t, r.allowsTarget("902:42"))
			require.ErrorIs(t, f.svc.CheckForeignResponsesRoute(f.ctx, f.request("POST"), []byte(body)), ErrOpenAIWSReconnectRejected)
			finish()
			if tc.inline {
				for _, bad := range []string{strings.Replace(body, "opaque", "altered", 1), strings.Replace(body, "summary", "altered", 1)} {
					require.NotEqual(t, body, bad)
					_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(bad))
					require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				}
			}
			f.post(t, body, []string{handoffFinal})
			require.EqualValues(t, 902, f.cache.route.AccountID)
		})
	}
}

func TestResponsesHistoricalBinding(t *testing.T) {
	const id = "00000000-0000-4000-8000-000000000000"
	for _, revision := range []string{"bridge/901:42/" + id, "legacy/" + id, "compat/901:42/" + id, "bridge/902:43/" + id, "legacy/invalid"} {
		t.Run(revision, func(t *testing.T) {
			f := newHandoffFixture(t)
			f.cache.route.Revision = revision
			before := f.cache.route
			body := handoffPrefix + strings.Replace(handoffPrior, priorSummary, wsPinnedReason, 1) + handoffQuestion + "]}"
			ctx, finish, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			if revision == "legacy/invalid" || strings.HasPrefix(revision, "bridge/902:") {
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				return
			}
			require.NoError(t, err)
			r := openAIHTTPRoute(ctx)
			require.NotNil(t, r)
			require.True(t, RequiresOpenAIResponsesBinding(ctx))
			require.False(t, r.post.verifiedPinned)
			require.False(t, r.canMove())
			require.False(t, r.allowsTarget("902:43"))
			require.True(t, r.allowsTarget("901:42"))
			_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			finish()
			require.Equal(t, before, f.cache.route)
			f.cache.owners[f.cache.key(f.group, r.post.keys.OwnerWindow)] = []byte("busy")
			_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
		})
	}
}

func TestResponsesUnfinishedDelivery(t *testing.T) {
	for _, mode := range []string{"zero", "native", "refused", "before_dispatch"} {
		t.Run(mode, func(t *testing.T) {
			f := newHandoffFixture(t)
			if mode == "zero" {
				f.cache.route = OpenAIWSSessionRoute{}
			}
			before := f.cache.route
			ctx, _, a, finish := f.selectHTTP(t, handoffPost)
			r := openAIHTTPRoute(ctx)
			require.NotNil(t, r)
			require.NotNil(t, r.attemptBody(a, []byte(handoffPost)))
			if mode != "before_dispatch" {
				require.NoError(t, r.post.dispatch(ctx))
				if mode == "refused" {
					r.post.refused(ctx)
				} else {
					d := newResponsesStreamDelivery(ctx)
					d.observe("response.created", []byte(`{"type":"response.created","response":{"id":"resp1"}}`))
					d.commit(ctx)
				}
			}
			finish()
			after := f.cache.route
			require.Empty(t, after.Owner)
			_, done, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(handoffPost))
			if mode == "refused" || mode == "before_dispatch" {
				require.NoError(t, err)
				done()
				require.Equal(t, before, f.cache.route)
				return
			}
			require.ErrorIs(t, err, ErrResponsesTurnUncertain)
			require.True(t, after.dispatchMarker().http)
			require.Equal(t, mode == "native", after.dispatchMarker().nativeOrigin)
			require.Equal(t, after, f.cache.route)
			ws := strings.Replace(handoffPost, "{", `{"type":"response.create",`, 1)
			_, err = f.svc.WithOpenAIWSReconnectRoute(f.ctx, f.request("GET"), []byte(ws))
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = true
			_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(handoffPost))
			require.ErrorIs(t, err, ErrResponsesTurnUncertain)
			if mode == "zero" {
				unknown := strings.Replace(handoffPrefix, "step", "other", 1) + handoffQuestion + "," + wsPinnedTool + "," + handoffResult + "]}"
				_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(unknown))
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			}
			if mode == "native" {
				next := strings.Replace(handoffPrefix, "step", "second", 1) + strings.Replace(handoffPrior, priorSummary, wsPinnedReason, 1) + handoffQuestion + "]}"
				n, release, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(next))
				require.NoError(t, err)
				require.True(t, RequiresOpenAIResponsesBinding(n))
				require.False(t, openAIHTTPRoute(n).canMove())
				release()
				require.Equal(t, after, f.cache.route)
			}
		})
	}
}

// Old HTTP and native writes used an indistinguishable dispatch UUID.
// Neither transport can prove that a lost response means non-execution.
func TestResponsesLegacyDispatchFence(t *testing.T) {
	const id = "00000000-0000-4000-a000-000000000002"
	for _, target := range []string{"", "901:42"} {
		t.Run("target_"+target, func(t *testing.T) {
			f := newHandoffFixture(t)
			f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = true
			if target == "" {
				f.cache.route = OpenAIWSSessionRoute{}
			}
			f.cache.route.Revision = "unconfirmed/" + target + "/" + id + "/turn/" + openAIWSRouteTurnDigest("step")
			before := f.cache.route
			ctx, _, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(handoffPost))
			require.ErrorIs(t, err, ErrResponsesTurnUncertain)
			require.Nil(t, openAIHTTPRoute(ctx))
			require.Equal(t, before, f.cache.route)
			require.Empty(t, f.cache.owners)
			ws := strings.Replace(handoffPost, "{", `{"type":"response.create",`, 1)
			_, err = f.svc.WithOpenAIWSReconnectRoute(f.ctx, f.request("GET"), []byte(ws))
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			other := strings.Replace(handoffPost, "step", "new", 1)
			next, release, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(other))
			require.NoError(t, err)
			require.NotNil(t, openAIHTTPRoute(next))
			require.False(t, openAIHTTPRoute(next).post.verifiedPinned)
			release()
			require.Equal(t, before, f.cache.route)
		})
	}
}

// A completed earlier tool exchange in a new task is not an instruction
// to repeat that exchange or to forward private history to a new account.
func TestResponsesClosedTaskOnOrigin(t *testing.T) {
	for _, mode := range []string{"no_batch", "search", "ordinary", "inline"} {
		t.Run(mode, func(t *testing.T) {
			f := newHandoffFixture(t)
			f.exhaust()
			f.cache.route = OpenAIWSSessionRoute{}
			f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = false
			prior := handoffPrefix + handoffQuestion + "," + wsPinnedFinal + "," + handoffQuestion
			f.post(t, prior+"]}", handoffToolEvents(mode == "inline"))
			f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = true
			version, batch, ok := strings.Cut(f.cache.route.Revision, "/tools/")
			require.True(t, ok)
			require.True(t, f.cache.route.pinnedHistory())
			if mode == "no_batch" || mode == "search" {
				f.cache.route.Revision = version
			}
			before := f.cache.route
			base := strings.Replace(handoffPrefix, "step", "second", 1) + `{"role":"user","content":"earlier"},`
			history := wsPinnedReason + ","
			if mode == "search" {
				history += `{"type":"web_search_call","status":"completed","id":"ws_test","action":{"type":"search","query":"find"}},`
			}
			if mode == "ordinary" || mode == "inline" {
				history += wsPinnedTool + "," + handoffResult + ","
			}
			body := base + history + wsPinnedFinal + "," + handoffQuestion + "]}"
			ctx, release, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			require.NoError(t, err)
			r := openAIHTTPRoute(ctx)
			require.NotNil(t, r)
			require.True(t, r.httpAffinityOnly)
			require.False(t, r.post.verifiedPinned)
			require.True(t, RequiresOpenAIResponsesBinding(ctx))
			require.False(t, r.canMove())
			require.False(t, r.allowsTarget("901:42"))
			require.False(t, r.allowsTarget("902:42"))
			require.True(t, r.allowsTarget("902:43"))
			_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			release()
			require.Equal(t, before, f.cache.route)
			invalid := []string{
				strings.Replace(body, wsPinnedFinal+",", "", 1),
				strings.Replace(body, wsPinnedReason, `{"type":"item_reference","id":"rs_1"}`, 1),
				strings.Replace(body, handoffQuestion, wsPinnedTool, 1),
				strings.Replace(body, handoffQuestion, wsPinnedTool+","+handoffResult, 1),
			}
			if strings.Contains(before.Revision, "/tools/") {
				invalid = append(invalid, strings.Replace(body, "second", "step", 1), strings.Replace(body, wsPinnedTool+","+handoffResult+",", "", 1), strings.Replace(body, `"arguments":"{}"`, `"arguments":"[]"`, 1))
				if mode == "inline" {
					invalid = append(invalid, strings.Replace(body, "opaque", "changed", 1))
				}
			}
			for i, bad := range invalid {
				require.NotEqual(t, body, bad)
				_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(bad))
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected, "case %d", i)
				require.Equal(t, before, f.cache.route)
			}
			f.cache.route.Revision = strings.Replace(version, "v2:true:0:", "v2:true:1:", 1) + "/tools/" + batch
			require.NotEmpty(t, f.cache.route.cleanupReceipt())
			_, _, err = f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
			f.cache.route = before
			f.post(t, body, []string{handoffFinal})
			require.EqualValues(t, 902, f.cache.route.AccountID)
			require.Empty(t, f.cache.owners)
		})
	}
}

func TestResponsesManagedOriginAdmission(t *testing.T) {
	const nonce = "00000000-0000-4000-a000-000000000001"
	for _, name := range []string{"long_label", "private", "busy", "unknown", "tampered", "same_turn", "tool_note"} {
		t.Run(name, func(t *testing.T) {
			f, tools := startResponsesContinuation(t, wsPinnedReason)
			f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = true
			body := strings.Replace(tools, ","+wsPinnedTool+","+handoffResult, "", 1)
			if name == "tool_note" {
				body = strings.TrimSuffix(tools, "]}") + "," + handoffQuestion + "]}"
			} else {
				f.cache.route.Revision = "unconfirmed/901:42/" + nonce + "/turn/" + openAIWSRouteTurnDigest("previous")
			}
			var want error
			switch name {
			case "long_label":
				body = strings.Replace(body, wsPinnedReason, `{"type":"message","id":"msg_`+strings.Repeat("x", 70)+`","role":"assistant","content":"ok"}`, 1)
			case "busy":
				f.cache.route.Revision = "legacy/" + nonce
				scope, _ := resolveOpenAIWSExecutionScope(f.request("POST"), []byte(body), 15)
				window := openAIWSSessionPreemptCacheHash(15, scope)
				owner := []byte("native/901:42/" + nonce)
				_, claimErr := f.cache.ClaimOpenAIResponsesSessionWindow(f.ctx, f.group, window, owner, OpenAIWSRouteOwnerTTL)
				require.NoError(t, claimErr)
				defer func() { require.Equal(t, owner, f.cache.owners[f.cache.key(f.group, window)]) }()
				want = ErrResponsesOwnerUnresolved
			case "unknown":
				f.cache.route.Revision = "unconfirmed/901:42/missing/turn/" + openAIWSRouteTurnDigest("previous")
				want = ErrOpenAIWSReconnectRejected
			case "tampered":
				body = strings.Replace(body, wsPinnedReason, `{"type":"message","id":"bad_1","role":"assistant","content":"ok"}`, 1)
				want = ErrResponsesInvalidHistory
			case "same_turn":
				body = strings.Replace(body, "step", "previous", 1)
				want = ErrResponsesTurnUncertain
			}
			before := f.cache.route
			ctx, finish, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			if want != nil {
				require.ErrorIs(t, err, want)
				require.Nil(t, openAIHTTPRoute(ctx))
			} else {
				require.NoError(t, err)
				require.True(t, RequiresOpenAIResponsesBinding(ctx))
				r := openAIHTTPRoute(ctx)
				require.False(t, r.canMove())
				require.False(t, r.allowsTarget("902:43"))
				require.True(t, r.allowsTarget("901:42"))
				finish()
			}
			require.Equal(t, before, f.cache.route)
		})
	}
}

// A new turn ID doesn't close a batch. The client carries its tool results
// and a newly labelled user instruction across the transport change.
func TestResponsesResumeAfterRefusal(t *testing.T) {
	const note = `{"type":"message","id":"msg_follow","role":"user","content":[{"type":"input_text","text":"continue"}]}`
	for _, mode := range []string{"same", "next", "again", "missing_note", "changed_call", "incomplete", "reference", "duplicate", "bad_note", "ws"} {
		t.Run(mode, func(t *testing.T) {
			f, body := startResponsesContinuation(t, wsPinnedReason)
			f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = true
			prior := f.cache.route
			if mode != "same" {
				body = strings.Replace(body, "step", "next", 1)
			}
			if mode != "missing_note" {
				body = strings.TrimSuffix(body, "]}") + "," + note + "]}"
			}
			switch mode {
			case "again", "duplicate":
				n := note
				if mode == "again" {
					n = strings.Replace(n, "msg_follow", "msg_again", 1)
				}
				body = strings.TrimSuffix(body, "]}") + "," + n + "]}"
			case "changed_call":
				body = strings.Replace(body, `"arguments":"{}"`, `"arguments":"[]"`, 1)
			case "incomplete":
				body = strings.Replace(body, ","+handoffResult, "", 1)
			case "reference":
				body = strings.Replace(body, note, `{"type":"item_reference","id":"msg_old"}`, 1)
			case "bad_note":
				body = strings.Replace(body, "input_text", "input_file", 1)
			case "ws":
				frame := []byte(strings.Replace(body, "{", `{"type":"response.create",`, 1))
				ctx, err := f.svc.WithOpenAIWSReconnectRoute(f.ctx, f.request("GET"), frame)
				require.NoError(t, err)
				r := openAIWSReconnectFromContext(ctx)
				require.NotNil(t, r)
				require.NotEmpty(t, r.pinnedBatch)
				require.False(t, r.canMove())
				require.True(t, r.checked(frame))
				return
			}
			ctx, finish, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			if mode != "same" && mode != "next" && mode != "again" {
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				require.Nil(t, openAIHTTPRoute(ctx))
				require.Equal(t, prior, f.cache.route)
				return
			}
			require.NoError(t, err)
			r := openAIHTTPRoute(ctx)
			require.NotNil(t, r)
			require.True(t, r.post.verifiedPinned)
			require.False(t, r.canMove())
			require.True(t, r.allowsTarget("901:42"))
			require.False(t, r.allowsTarget("902:43"))
			require.Equal(t, body, string(r.history.body([]byte(body), false)))
			var history openAIWSReconnectTools
			history.collectDeliveredBatch(r.post.replayInput)
			require.True(t, history.repeated("response.output_item.done", []byte(`{"item":`+strings.Replace(wsPinnedTool, "old", "new", 1)+`}`)))
			finish()
			require.Equal(t, prior, f.cache.route)
		})
	}
}

func TestResponsesPortableToolHistory(t *testing.T) {
	search := `{"type":"web_search_call","id":"ws_tag","action":{"type":"search","query":"find"},"status":"completed"}`
	long := `{"type":"message","role":"assistant","phase":"final_answer","id":"msg_` + strings.Repeat("a", 70) + `","content":"final"}`
	for _, tc := range []struct {
		name, history string
		portable      bool
	}{
		{"search", search + "," + wsPinnedFinal, true},
		{"long", long, true},
		{"opaque", wsPinnedReason + "," + long, false},
		{"resource", strings.Replace(search, `"query"`, `"resource":"opaque","query"`, 1) + "," + wsPinnedFinal, false},
		{"pending", strings.Replace(search, "completed", "in_progress", 1) + "," + wsPinnedFinal, false},
		{"duplicate", long + "," + long, false},
		{"inline_ref", long + `,{"type":"item_reference","id":"msg_x"}`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f, body := startResponsesContinuation(t, priorSummary)
			f.svc.cfg.Gateway.OpenAIWS.NativeRouteManaged = true
			body = strings.Replace(body, priorSummary+","+wsPinnedFinal, tc.history, 1)
			before := f.cache.route
			ctx, release, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, f.request("POST"), []byte(body))
			if err != nil {
				require.False(t, tc.portable)
				require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
				require.Equal(t, before, f.cache.route)
				return
			}
			defer release()
			r := openAIHTTPRoute(ctx)
			require.NotNil(t, r)
			require.Equal(t, tc.portable, r.canMove())
			if !tc.portable {
				require.True(t, r.history.pinnedOnly)
				return
			}
			wire := string(r.history.body([]byte(body), true))
			require.NotEmpty(t, wire)
			require.Contains(t, wire, handoffResult)
			require.NotContains(t, wire, `"id":`)
			require.NotContains(t, wire, "encrypted_content")
			if tc.name == "search" {
				require.Contains(t, wire, `"query":"find"`)
			}
			require.Equal(t, body, string(r.history.body([]byte(body), false)))
		})
	}
}

func TestResponsesFinalMessageLabel(t *testing.T) {
	const added = `{"output_index":0,"item":{"type":"message","role":"assistant","content":[],"status":"in_progress","id":"bad_1"}}`
	clean := codexAssistantMessage("response.output_item.added", []byte(added))
	require.JSONEq(t, strings.Replace(added, `,"id":"bad_1"`, "", 1), string(clean))
	for _, unrelated := range []string{strings.Replace(added, "bad_1", "msg_ok", 1), strings.Replace(added, "index\":0", "index\":1", 1), strings.Replace(added, "message", "function_call", 1)} {
		require.Equal(t, []byte(unrelated), codexAssistantMessage("response.output_item.added", []byte(unrelated)))
	}
	const msg = `{"type":"message","status":"completed","phase":"final_answer","role":"assistant","content":[{"type":"output_text","text":"ok"}],"id":"wrong_1"}`
	for _, kind := range []string{"response.output_item.done", "response.completed"} {
		wire := func(item string) []byte {
			if kind == "response.completed" {
				return []byte(`{"response":{"output":[` + item + `]}}`)
			}
			return []byte(`{"item":` + item + `}`)
		}
		original := wire(msg)
		clean := codexAssistantMessage(kind, original)
		require.JSONEq(t, string(wire(strings.Replace(msg, `,"id":"wrong_1"`, "", 1))), string(clean))
		require.Equal(t, wire(msg), original)
		for _, other := range []string{
			strings.Replace(msg, "wrong_1", "msg_ok", 1),
			strings.Replace(msg, "final_answer", "commentary", 1),
			strings.Replace(msg, "assistant", "user", 1),
			strings.Replace(msg, "output_text", "item_reference", 1),
			strings.Replace(msg, "{", `{"id":"msg_x",`, 1),
			strings.Replace(msg, "{", `{"call_id":"call",`, 1),
		} {
			require.Equal(t, wire(other), codexAssistantMessage(kind, wire(other)))
		}
	}
}
