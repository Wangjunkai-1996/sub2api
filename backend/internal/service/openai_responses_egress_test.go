//go:build unit

package service

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"testing/synctest"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func testResponsesRoutes() responsesEgress {
	cfg := &config.Config{}
	cfg.Gateway.OpenAIResponsesEgress = map[int64]int{198: 1, 11: 1}
	return newResponsesEgress(cfg)
}

func TestResponsesEgressUpload(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		routes := testResponsesRoutes()
		body := bytes.Repeat([]byte("text"), largeUpload/4)
		prepare := func(id int64, n int, proxy, stream bool) *http.Request {
			req, err := http.NewRequest("POST", "http://localhost/v1/responses", bytes.NewReader(body[:n]))
			require.NoError(t, err)
			if stream {
				req = req.WithContext(context.WithValue(t.Context(), responsesAttemptKey{}, &ResponsesAttempt{}))
			}
			routes.start(req, id)
			if pace := ResponsesAttemptFromContext(req.Context()).UploadPacer(proxy); pace != nil {
				req = pace(req)
			}
			require.EqualValues(t, n, req.ContentLength)
			return req
		}
		for _, req := range []*http.Request{prepare(198, len(body)-1, true, true), prepare(198, len(body), false, true), prepare(9, len(body), true, true), prepare(198, len(body), true, false)} {
			_, paced := req.Body.(*pacedUpload)
			require.False(t, paced)
			req.Body.Close()
		}

		// No artificial latency on a single large request, nor on another route.
		start := time.Now()
		read := func(req *http.Request) {
			got, err := io.ReadAll(req.Body)
			require.NoError(t, err)
			require.True(t, bytes.Equal(body, got))
			require.NoError(t, req.Body.Close())
		}
		read(prepare(198, len(body), true, true))
		first := prepare(198, len(body), true, true)
		read(prepare(11, len(body), true, true))
		require.Equal(t, start, time.Now())
		read(prepare(198, len(body), true, true))
		require.InDelta(t, 1-float64(uploadBurst)/largeUpload, time.Since(start).Seconds(), 0.001)

		// A replay consumes the same budget. Closing it wakes a blocked read
		// and a surviving upload goes back to line speed immediately.
		reopened, err := first.GetBody()
		require.NoError(t, err)
		require.IsType(t, &pacedUpload{}, reopened)
		done := make(chan error, 1)
		go func() { _, err := io.Copy(io.Discard, reopened); done <- err }()
		synctest.Wait()
		require.NoError(t, reopened.Close())
		require.ErrorIs(t, <-done, context.Canceled)
		start = time.Now()
		read(first)
		require.Equal(t, start, time.Now())
		require.Zero(t, routes[198].uploads.Load())
	})
}

func TestResponsesEgressFeedback(t *testing.T) {
	routes := testResponsesRoutes()
	cfg := AccountEgressPoolConfig{TrialRouteID: 11, Candidates: []AccountEgressCandidate{{RouteID: 198, Healthy: true}, {RouteID: 11, Healthy: true}}}
	for _, tc := range []struct {
		name                      string
		aborted, truncated, avoid bool
		err                       error
	}{
		{"missing", false, true, true, nil}, {"reset", false, false, true, io.ErrUnexpectedEOF}, {"cancel", true, true, false, nil}, {"timeout", false, false, false, context.DeadlineExceeded}, {"complete", false, false, false, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.WithValue(t.Context(), responsesEgressKey{}, &responsesPlan{routes: routes})
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			c.Request = httptest.NewRequestWithContext(ctx, "POST", "/v1/responses", nil)
			a, _, req := beginResponsesAttempt(c, ctx, c.Request, true)
			routes.start(req, 198)
			a.streamTruncated = tc.truncated
			a.readErr = tc.err
			if tc.name == "complete" {
				a.terminal = "completed"
			}
			a.finish(c, &http.Response{StatusCode: 200}, false, tc.aborted, nil)
			a.finish(c, nil, false, false, nil)
			require.Zero(t, routes[198].active.Load())
			next := AccountEgressAcquireRequest{Config: cfg}
			next.routePreferences(ctx)
			require.True(t, next.AllowTrial)
			require.Equal(t, tc.avoid, next.RouteCost[198] > 0)

		})
	}
	// A preference written by this request is provisional. An existing one
	// (including one that subsequently disappears) must never enrol the turn.
	for _, initial := range []AccountEgressAcquireRequest{{}, {PreferredBindingID: "198"}, {RequiredBindingID: "198"}} {
		ctx := context.WithValue(t.Context(), responsesEgressKey{}, &responsesPlan{routes: routes})
		initial.Config = cfg
		initial.routePreferences(ctx)
		unbound := initial.RequiredBindingID == "" && initial.PreferredBindingID == ""
		require.Equal(t, unbound, initial.AllowTrial)
		for _, pref := range []string{"198", ""} {
			retry := AccountEgressAcquireRequest{Config: cfg, PreferredBindingID: pref}
			retry.routePreferences(ctx)
			require.Equal(t, unbound, retry.AllowTrial)
			require.Empty(t, retry.RouteCost)
		}
	}
}

func TestResponsesTrialOnlyReservesSupplementalBinding(t *testing.T) {
	account := legacyEgressTestAccount()
	account.Concurrency = 1
	cfg := &config.Config{}
	cfg.Gateway.OpenAIResponsesTrialRouteID = account.EgressBindings[0].RouteID
	settings := NewSettingService(accountEgressSettingRepoStub{value: string(AccountEgressPoolRolloutEnforce)}, cfg)
	pool, err := settings.schedulingPool(account)
	require.NoError(t, err)
	require.Zero(t, pool.TrialRouteID)
	require.Equal(t, 1, pool.EffectiveCapacity())

	account.EgressBindings[0].Status = AccountEgressBindingStatusDraining
	draining, err := settings.schedulingPool(account)
	require.NoError(t, err)
	require.Zero(t, draining.EffectiveCapacity())

	primary := openAISchedulerEgressOverflowAccount(account.ID, 13)
	supplement := account.EgressBindings[0]
	supplement.IsPrimary, supplement.Position, supplement.Status = false, 1, AccountEgressBindingStatusActive
	primary.EgressBindings = append(primary.EgressBindings, supplement)
	withTrial, err := settings.schedulingPool(&primary)
	require.NoError(t, err)
	require.Equal(t, supplement.RouteID, withTrial.TrialRouteID)
	require.Equal(t, primary.Concurrency, withTrial.EffectiveCapacity())
	primary.EgressBindings[0].Status = AccountEgressBindingStatusDraining
	noBase, err := settings.schedulingPool(&primary)
	require.NoError(t, err)
	require.Zero(t, noBase.EffectiveCapacity(), "a supplemental trial cannot replace an unavailable primary")
}
