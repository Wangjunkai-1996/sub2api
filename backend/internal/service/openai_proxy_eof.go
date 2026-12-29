package service

import (
	"context"
	"errors"
	"io"
	"log/slog"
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
	mu          sync.Mutex
	entries     map[int64]*proxyEOFEntry
	latestUntil atomic.Int64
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
				if !now.Before(old.until) && now.Sub(old.last[0]) > proxyEOFWindow {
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
	*e = proxyEOFEntry{until: now.Add(proxyEOFHold)}
	if end := e.until.UnixNano(); end > c.latestUntil.Load() {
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
	if err == nil || ctx.Err() != nil || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || a == nil || a.ID <= 0 || a.Platform != PlatformOpenAI || a.OpenAI429Attempt.Probe() ||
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
	if b, _ := ctx.Value(openAIModelDispatchBudgetKey{}).(*openAIModelDispatchBudget); b != nil {
		b.mu.Lock()
		if b.proxyEOF == nil {
			b.proxyEOF = make(map[int64]bool)
		}
		b.proxyEOF[id] = true
		b.mu.Unlock()
	}
	if circuit.sharedEOF.record(id, a.ID, time.Now()) {
		slog.Warn("openai.shared_proxy_eof", "proxy_id", id, "hold", proxyEOFHold)
	}
}

type avoidSharedProxyEOF struct{}

// The last-resort pass can serve a fresh request through the only remaining
// exit. Never cycle that request through accounts on the same tripped exit.
func (c *proxyEOFCircuit) avoid(ctx context.Context, id int64, bypass bool) bool {
	if ctx == nil {
		return false
	}
	hit, _ := ctx.Value(avoidSharedProxyEOF{}).(*atomic.Bool)
	if hit == nil || !c.blocked(id, time.Now()) {
		return false
	}
	if !bypass {
		hit.Store(true)
		return true
	}
	b, _ := ctx.Value(openAIModelDispatchBudgetKey{}).(*openAIModelDispatchBudget)
	if b == nil {
		return false
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.proxyEOF[id]
}
