package service

import (
	"context"
	"io"
	"net/http"
	"sync"
	"sync/atomic"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"golang.org/x/time/rate"
)

// Each gateway measures only its own traffic. The allocator owns all hard limits.
type responsesEgress map[int64]*responsesRoute
type responsesEgressKey struct{}
type responsesPlan struct {
	routes  responsesEgress
	first   sync.Once
	unbound bool
	failed  atomic.Pointer[responsesRoute] // one handler loop, never shared across users
}
type responsesRoute struct {
	active, uploads atomic.Int64
	budget          *rate.Limiter
}

const (
	largeUpload = 1 << 20
	uploadBurst = 32 << 10
)

func newResponsesEgress(cfg *config.Config) responsesEgress {
	if cfg == nil || len(cfg.Gateway.OpenAIResponsesEgress) == 0 {
		return nil
	}
	routes := make(responsesEgress)
	for id, mib := range cfg.Gateway.OpenAIResponsesEgress {
		r := &responsesRoute{}
		if mib > 0 {
			r.budget = rate.NewLimiter(rate.Limit(mib)*(1<<20), uploadBurst)
		}
		routes[id] = r
	}
	return routes
}

func (req *AccountEgressAcquireRequest) routePreferences(ctx context.Context) {
	if ctx == nil {
		return
	}
	plan, _ := ctx.Value(responsesEgressKey{}).(*responsesPlan)
	if plan == nil {
		return
	}
	// A failed first attempt may already have saved provisional affinity.
	// Only the admission at entry tells us whether this was a new turn.
	plan.first.Do(func() { plan.unbound = req.RequiredBindingID == "" && req.PreferredBindingID == "" })
	if req.RequiredBindingID != "" {
		return
	}
	req.AllowTrial = plan.unbound && plan.routes[req.Config.TrialRouteID] != nil
	req.RouteCost = make(map[int64]int, len(req.Config.Candidates))
	for _, c := range req.Config.Candidates {
		r := plan.routes[c.RouteID]
		if r == nil || !c.Healthy {
			continue
		}
		// An occupied identity costs 100. Prefer idle uploads, then fewer streams.
		cost := min(int(r.active.Load()), 99)
		if r.uploads.Load() > 0 {
			cost += 100
		}
		if plan.failed.Load() == r {
			cost += 300
		}
		if cost > 0 {
			req.RouteCost[c.RouteID] = cost
		}
	}
}

func (routes responsesEgress) start(req *http.Request, id int64) {
	a, r := ResponsesAttemptFromContext(req.Context()), routes[id]
	if a != nil && r != nil {
		a.egress = r
		r.active.Add(1)
	}
}

// Run after both compression stages. A single upload never waits for tokens.
// Preserve the original request and whether the transport can reopen its body.
func (a *ResponsesAttempt) UploadPacer(proxy bool) func(*http.Request) *http.Request {
	if !proxy || a == nil || a.egress == nil || a.egress.budget == nil {
		return nil
	}
	return a.egress.pace
}

func (r *responsesRoute) pace(req *http.Request) *http.Request {
	if req.ContentLength < largeUpload || req.Body == nil {
		return req
	}
	ctx := req.Context()
	req = req.WithContext(ctx)
	wrap := func(body io.ReadCloser) io.ReadCloser {
		readCtx, cancel := context.WithCancel(ctx)
		r.uploads.Add(1)
		stop := sync.OnceFunc(func() { cancel(); r.uploads.Add(-1) })
		return &pacedUpload{body, r, readCtx, stop}
	}
	req.Body = wrap(req.Body)
	if reopen := req.GetBody; reopen != nil {
		req.GetBody = func() (io.ReadCloser, error) {
			body, err := reopen()
			if err != nil {
				return nil, err
			}
			return wrap(body), nil
		}
	}
	return req
}

type pacedUpload struct {
	io.ReadCloser
	route *responsesRoute
	ctx   context.Context
	stop  func()
}

func (b *pacedUpload) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p[:min(len(p), uploadBurst)])
	if n > 0 && b.route.uploads.Load() > 1 {
		if waitErr := b.route.budget.WaitN(b.ctx, n); waitErr != nil {
			b.stop()
			return 0, waitErr
		}
	}
	if err != nil {
		b.stop()
	}
	return n, err
}

func (b *pacedUpload) Close() error {
	b.stop()
	return b.ReadCloser.Close()
}
