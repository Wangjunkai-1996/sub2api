//go:build unit

package service

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func newPoolResponsesTurn(t *testing.T, mode string) (*handoffFixture, context.Context, *gin.Context, *egressAffinityConcurrencyCache, string) {
	t.Helper()
	f := newHandoffFixture(t)
	f.ctx = context.WithValue(f.ctx, ctxkey.Group, &Group{ID: f.group, Platform: PlatformComposite, Status: StatusActive, Hydrated: true})
	f.ctx = WithCompositeCandidatePlatforms(f.ctx, []string{PlatformAnthropic, PlatformOpenAI})
	var delivery openAIWSToolDelivery
	var prior string
	switch mode {
	case "summary":
		prior = handoffPrior
	case "earlier", "earlier_empty", "earlier_tool":
		reason := wsPinnedReason
		if mode == "earlier_empty" {
			reason = `{"type":"reasoning","summary":[],"encrypted_content":"opaque"}`
		}
		prior = handoffQuestion + "," + reason + ","
		if mode == "earlier_tool" {
			prior += strings.ReplaceAll(wsPinnedTool+","+handoffResult, "old", "prior") + ","
		}
		prior += wsPinnedFinal + ","
	}
	body := handoffPrefix + prior + handoffQuestion + "," + wsPinnedTool + "," + handoffResult + "]}"
	if mode == "private" {
		require.True(t, delivery.add(gjson.Parse(wsPinnedReason)))
		body = handoffResume
	}
	require.True(t, delivery.add(gjson.Parse(wsPinnedTool)))
	f.cache.route.Revision += "/tools/" + delivery.proof("step")
	c := f.request("POST")
	SetOpenAIClientTransport(c, OpenAIClientTransportHTTP)
	require.ErrorIs(t, f.svc.CheckForeignResponsesRoute(f.ctx, c, []byte(body)), ErrOpenAIWSReconnectRejected)
	require.Empty(t, f.cache.route.Owner)
	ctx, finish, err := f.svc.BeginOpenAIHTTPResponses(f.ctx, c, []byte(body))
	require.NoError(t, err)
	t.Cleanup(finish)
	c.Request = c.Request.WithContext(ctx)
	require.True(t, RequiresOpenAIResponsesBinding(ctx))
	return f, ctx, c, f.svc.concurrencyService.cache.(*egressAffinityConcurrencyCache), body
}

func TestPoolResponsesBoundLease(t *testing.T) {
	for _, mode := range []string{"plain", "summary", "private", "earlier", "earlier_empty", "earlier_tool", "wait", "cancel", "moved"} {
		t.Run(mode, func(t *testing.T) {
			f, ctx, c, slots, body := newPoolResponsesTurn(t, mode)
			if mode == "moved" {
				f.exhaust()
			}
			if mode == "wait" || mode == "cancel" {
				f.svc.cfg.Gateway.Scheduling.StickySessionMaxWaiting = 1
				f.svc.cfg.Gateway.Scheduling.StickySessionWaitTimeout = time.Second
				slots.waitAllowed = true
				wait, cancel := context.WithCancel(ctx)
				defer cancel()
				ctx = wait
				acquire := slots.acquireFn
				slots.acquireFn = func(ctx context.Context, req AccountEgressCacheAcquireRequest, i int) (AccountEgressAcquireResult, error) {
					require.Equal(t, "901:42", req.RequiredBindingID)
					if mode == "cancel" && i == 1 {
						cancel()
					}
					if i == 0 || mode == "cancel" {
						return AccountEgressAcquireResult{Status: AccountEgressStatusFull, LeaseID: req.LeaseID}, nil
					}
					return acquire(ctx, req, i)
				}
			}
			selection, err := (&GatewayService{}).SelectBoundResponsesForPool(ctx, f.svc, &f.group, "gpt-5.1", nil)
			if mode == "cancel" {
				require.ErrorIs(t, err, context.Canceled)
				require.Nil(t, selection)
				require.Equal(t, 1, slots.waitIncrements)
				require.Equal(t, slots.waitIncrements, slots.waitDecrements)
				require.Equal(t, 0, slots.releaseCalls)
				return
			}
			require.NoError(t, err)
			t.Cleanup(selection.ReleaseFunc)
			want := "901:42"
			if mode == "moved" {
				want = "902:43"
			}
			require.Equal(t, want, selection.Egress.BindingID)
			require.Same(t, selection.Account.SelectedEgress, selection.Egress)
			require.NoError(t, f.svc.RecheckBoundResponsesForPool(ctx, &f.group, "gpt-5.1", selection, selection.Account))
			wantCalls := 1
			if mode == "wait" {
				wantCalls = 2
				require.Equal(t, 1, slots.waitIncrements)
				require.Equal(t, 1, slots.waitDecrements)
			}
			require.Equal(t, wantCalls, slots.acquireCalls)
			require.Equal(t, 0, slots.releaseCalls)
			peer := &httpUpstreamSequenceRecorder{responses: []*http.Response{{
				StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"text/event-stream"}},
				Body: io.NopCloser(strings.NewReader("data: " + handoffFinal + "\n\n")),
			}}}
			f.svc.httpUpstream = peer
			MarkResponsesForwardStarted(ctx)
			_, err = f.svc.Forward(ctx, c, selection.Account, []byte(body))
			require.NoError(t, err)
			require.Equal(t, 1, peer.callCount)
			require.Contains(t, string(peer.bodies[0]), "saved")
			require.Equal(t, strings.Contains(body, "opaque"), strings.Contains(string(peer.bodies[0]), "opaque"))
			require.Equal(t, want, f.cache.route.bindingID())
			selection.ReleaseFunc()
			require.Equal(t, 1, slots.releaseCalls)
			require.ErrorIs(t, f.svc.RecheckBoundResponsesForPool(ctx, &f.group, "gpt-5.1", selection, selection.Account), ErrAccountEgressLeaseLost)
		})
	}
}

func TestPoolResponsesNegativeSelection(t *testing.T) {
	for _, mode := range []string{"denied", "removed", "resolved_outside_pool", "group", "excluded", "foreign", "api_key", "model", "cooled"} {
		t.Run(mode, func(t *testing.T) {
			f, ctx, _, slots, _ := newPoolResponsesTurn(t, "private")
			group := f.group
			var excluded map[int64]struct{}
			switch mode {
			case "denied":
				ctx = WithCompositePoolDeniedPlatforms(ctx, []string{PlatformOpenAI})
			case "removed":
				ctx = WithResolvedTargetPlatform(ctx, PlatformAnthropic)
			case "resolved_outside_pool":
				ctx = WithCompositeCandidatePlatforms(ctx, []string{PlatformAnthropic, PlatformGemini})
				ctx = WithResolvedTargetPlatform(ctx, PlatformOpenAI)
			case "group":
				group++
			case "excluded":
				excluded = map[int64]struct{}{901: {}}
			case "foreign":
				f.accounts[0].Platform = PlatformAnthropic
			case "api_key":
				f.accounts[0].Type = AccountTypeAPIKey
			case "model":
				f.accounts[0].Credentials["model_mapping"] = map[string]any{"gpt-4": "gpt-4"}
			case "cooled":
				f.exhaust()
			}
			sel, err := (&GatewayService{}).SelectBoundResponsesForPool(ctx, f.svc, &group, "gpt-5.1", excluded)
			require.Error(t, err)
			require.Nil(t, sel)
			require.Zero(t, slots.acquireCalls)
		})
	}
}

func TestPoolResponsesBlocksForeignDelegates(t *testing.T) {
	_, ctx, c, _, _ := newPoolResponsesTurn(t, "plain")
	_, err := (&GatewayService{}).ForwardAsResponses(ctx, c, nil, nil, nil)
	require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
	_, err = (&GeminiMessagesCompatService{}).ForwardAsResponses(t.Context(), c, nil, nil)
	require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
	_, err = (&AntigravityGatewayService{}).ForwardAsResponses(ctx, nil, nil, nil, nil)
	require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
}
