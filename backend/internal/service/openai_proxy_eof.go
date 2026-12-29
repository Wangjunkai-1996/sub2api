package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Separate from stream disconnects. Only HTTP failures before headers can
// provide evidence of a shared CONNECT outage. No account or 429 writes.
const (
	proxyEOFWindow     = 5 * time.Second
	proxyEOFHold       = 10 * time.Second
	proxyEOFRamp       = 10 * time.Second
	proxyEOFMaxEntries = 1024
)

type proxyEOFAccount struct {
	id int64
	at time.Time
}

type proxyEOFEntry struct {
	last     [5]time.Time
	distinct [3]proxyEOFAccount
	until    time.Time
}

// Per gateway process, bounded independently of churn in account bindings.
// Store only the five latest failures and the three most recently seen
// distinct accounts: sufficient for an exact sliding-window threshold.
type proxyEOFCircuit struct {
	pressure    gatewayPressure
	mu          sync.Mutex
	entries     map[int64]*proxyEOFEntry
	latestUntil atomic.Int64
	sequence    atomic.Uint64
}

func (c *proxyEOFCircuit) record(proxyID, accountID int64, now time.Time) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.entries[proxyID]
	if e == nil {
		if c.entries == nil {
			c.entries = make(map[int64]*proxyEOFEntry)
		}
		if len(c.entries) >= proxyEOFMaxEntries {
			for id, old := range c.entries {
				if !now.Before(old.until.Add(proxyEOFRamp)) && now.Sub(old.last[0]) > proxyEOFWindow {
					delete(c.entries, id)
				}
			}
			if len(c.entries) >= proxyEOFMaxEntries {
				return false
			}
		}
		e = &proxyEOFEntry{}
		c.entries[proxyID] = e
	}
	if now.Before(e.until) {
		return false
	}
	// A failed natural trial during gradual recovery restarts the hold.
	if !e.until.IsZero() && now.Before(e.until.Add(proxyEOFRamp)) {
		return c.trip(e, now)
	}
	copy(e.last[1:], e.last[:])
	e.last[0] = now
	for i, a := range e.distinct {
		if a.id == accountID || i == len(e.distinct)-1 {
			copy(e.distinct[1:], e.distinct[:i])
			e.distinct[0] = proxyEOFAccount{accountID, now}
			break
		}
	}
	if now.Sub(e.last[4]) > proxyEOFWindow || now.Sub(e.distinct[2].at) > proxyEOFWindow {
		return false
	}
	return c.trip(e, now)
}

// Caller holds c.mu. The fast path stays enabled throughout both ramp stages.
func (c *proxyEOFCircuit) trip(e *proxyEOFEntry, now time.Time) bool {
	*e = proxyEOFEntry{until: now.Add(proxyEOFHold)}
	if end := e.until.Add(proxyEOFRamp).UnixNano(); end > c.latestUntil.Load() {
		c.latestUntil.Store(end)
	}
	return true
}

func (c *proxyEOFCircuit) blocked(id int64, now time.Time) bool {
	if c.latestUntil.Load() <= now.UnixNano() {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.entries[id]
	return e != nil && now.Before(e.until)
}

func (s *OpenAIGatewayService) observeProxyEOF(ctx context.Context, a *Account, err error) {
	if err == nil || ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || a == nil || a.ID <= 0 || a.Platform != PlatformOpenAI || a.OpenAI429Attempt.Probe() || openAI429AttemptFromContext(ctx, a).Probe() ||
		(!errors.Is(err, io.ErrUnexpectedEOF) && !strings.HasSuffix(strings.ToLower(err.Error()), "unexpected eof")) {
		return
	}
	id, _, ok := openAIEffectiveProxyAttribution(a)
	if !ok {
		return
	}
	circuit := s.getOpenAIProxyStreamCircuit()
	if circuit.settings.disabled {
		return
	}
	if attempts, _ := ctx.Value(proxyAttemptsKey{}).(*proxyAttempts); attempts != nil {
		attempts.record(id, a.ID)
	}
	if circuit.sharedEOF.record(id, a.ID, time.Now()) {
		slog.Warn("openai.shared_proxy_eof", "proxy_id", id, "hold", proxyEOFHold)
	}
}

type proxyAttemptsKey struct{}
type proxyAttempts struct {
	mu     sync.Mutex
	failed map[int64][3]int64
}

// WithOpenAIProxyEOFTracking shares failure history across account selections.
// Chat has its own dispatch rules. Do not give it a Responses retry budget.
func WithOpenAIProxyEOFTracking(ctx context.Context) context.Context {
	if ctx.Value(proxyAttemptsKey{}) != nil {
		return ctx
	}
	return context.WithValue(ctx, proxyAttemptsKey{}, &proxyAttempts{})
}

func (a *proxyAttempts) record(proxyID, accountID int64) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.failed == nil {
		a.failed = make(map[int64][3]int64)
	}
	ids := a.failed[proxyID]
	// A safe reconnect on the same account is not an account switch.
	if slot := slices.Index(ids[:], int64(0)); slot >= 0 && !slices.Contains(ids[:], accountID) {
		ids[slot] = accountID
		a.failed[proxyID] = ids
	}
}

type avoidSharedProxyEOF struct{}

// A selection gets one ticket, shared by ranking, Redis admission and final
// revalidation. Only the last-resort pass may use a transiently failed route.
type proxySelection struct {
	pressure map[string]bool
	circuit  *proxyEOFCircuit
	failed   map[int64][3]int64
	ticket   uint64
	hit      atomic.Bool
}

func (c *proxyEOFCircuit) selectionContext(ctx context.Context) context.Context {
	if ctx == nil {
		return ctx
	}
	var failed map[int64][3]int64
	if b, _ := ctx.Value(proxyAttemptsKey{}).(*proxyAttempts); b != nil {
		b.mu.Lock()
		failed = maps.Clone(b.failed)
		b.mu.Unlock()
	}
	now := time.Now()
	pressure := c.pressure.active(now)
	if len(pressure) == 0 && len(failed) == 0 && c.latestUntil.Load() <= now.UnixNano() {
		return ctx
	}
	return context.WithValue(ctx, avoidSharedProxyEOF{}, &proxySelection{pressure: pressure, circuit: c, failed: failed, ticket: c.sequence.Add(1)})
}

func proxySelectionFrom(ctx context.Context) *proxySelection {
	if ctx == nil {
		return nil
	}
	p, _ := ctx.Value(avoidSharedProxyEOF{}).(*proxySelection)
	return p
}

func (p *proxySelection) avoidRoute(r *EgressRoute, bypass bool) bool {
	return r != nil && r.Kind == EgressRouteKindProxy && r.ProxyID != nil && p.avoid(*r.ProxyID, r.Proxy, bypass)
}

func (p *proxySelection) avoid(id int64, proxy *Proxy, bypass bool) bool {
	if p == nil {
		return false
	}
	if failed, ok := p.failed[id]; ok {
		// Prefer another approved route. When there is none, preserve bounded
		// failover for isolated EOFs. Never cycle through a shared outage.
		if failed[len(failed)-1] != 0 || p.circuit.withhold(id, time.Now(), 1) {
			return true
		}
		if !bypass {
			p.hit.Store(true)
		}
		return !bypass
	}
	if bypass || (!p.pressured(proxy) && !p.circuit.withhold(id, time.Now(), p.ticket)) {
		return false
	}
	p.hit.Store(true)
	return true
}

func (c *proxyEOFCircuit) withhold(id int64, now time.Time, ticket uint64) bool {
	if c.latestUntil.Load() <= now.UnixNano() {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	e := c.entries[id]
	if e == nil || e.until.IsZero() {
		return false
	}
	elapsed := now.Sub(e.until)
	switch {
	case elapsed < 0:
		return true
	case elapsed < proxyEOFRamp/2:
		return ticket%8 != 0
	case elapsed < proxyEOFRamp:
		return ticket%2 != 0
	default:
		return false
	}
}

// Only affect new leases. Never edit the durable pool digest, the identity
// concurrency limit, the primary mapping or a required session binding.
func excludedProxyBindings(ctx context.Context, a *Account, required string) map[string]bool {
	p := proxySelectionFrom(ctx)
	if p == nil || required != "" {
		return nil
	}
	bypass := openAIProxyStreamQuarantineBypassed(ctx)
	var excluded map[string]bool
	for _, b := range a.EgressBindings {
		if p.avoidRoute(b.Route, bypass) {
			if excluded == nil {
				excluded = make(map[string]bool)
			}
			excluded[b.BindingID] = true
		}
	}
	return excluded
}
