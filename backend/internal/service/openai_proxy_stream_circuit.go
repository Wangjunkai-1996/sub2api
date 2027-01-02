package service

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"go.uber.org/zap"
)

const (
	defaultOpenAIProxyStreamFailureThreshold  = 2
	defaultOpenAIProxyStreamFailureWindow     = time.Minute
	defaultOpenAIProxyStreamQuarantineTTL     = 10 * time.Minute
	defaultOpenAIProxyStreamCircuitMaxEntries = 4096
	// defaultOpenAIProxyStreamFailureCollapse merges disconnects that land
	// within this interval into a single failure event. One proxy or HTTP/2
	// connection loss kills every stream multiplexed on it at the same
	// moment; counting each stream separately would trip the breaker from a
	// single upstream event (#5056).
	defaultOpenAIProxyStreamFailureCollapse = 3 * time.Second
	// openAIProxyStreamFailOpenLogInterval rate-limits the fail-open warning
	// so an outage-mode burst does not flood the log.
	openAIProxyStreamFailOpenLogInterval = 5 * time.Second
)

type openAIProxyStreamCircuitSettings struct {
	disabled         bool
	failureThreshold int
	failureWindow    time.Duration
	quarantineTTL    time.Duration
	collapseInterval time.Duration
	maxEntries       int
}

type openAIProxyStreamCircuitEntry struct {
	failureCount  int
	windowStart   time.Time
	lastFailureAt time.Time
	blockedUntil  time.Time
	lastTouched   time.Time
}

// openAIProxyStreamCircuitKey scopes a circuit entry to one account on one
// proxy. The fault domain must stay per account: a single account whose
// streams disconnect repeatedly cannot be trusted, but other accounts sharing
// the same egress proxy are still healthy and must remain schedulable (#5010).
type openAIProxyStreamCircuitKey struct {
	accountID int64
	proxyID   int64
}

// openAIProxyStreamCircuit is an in-process, account+proxy keyed circuit. It
// is intentionally bounded and ephemeral: a restart clears observations,
// while a tripped entry expires automatically after its TTL.
type openAIProxyStreamCircuit struct {
	sharedEOF proxyEOFCircuit
	mu        sync.Mutex
	settings  openAIProxyStreamCircuitSettings
	entries   map[openAIProxyStreamCircuitKey]openAIProxyStreamCircuitEntry
}

func resolveOpenAIProxyStreamCircuitSettings(s *OpenAIGatewayService) openAIProxyStreamCircuitSettings {
	settings := openAIProxyStreamCircuitSettings{
		failureThreshold: defaultOpenAIProxyStreamFailureThreshold,
		failureWindow:    defaultOpenAIProxyStreamFailureWindow,
		quarantineTTL:    defaultOpenAIProxyStreamQuarantineTTL,
		collapseInterval: defaultOpenAIProxyStreamFailureCollapse,
		maxEntries:       defaultOpenAIProxyStreamCircuitMaxEntries,
	}
	if s == nil || s.cfg == nil {
		return settings
	}
	cfg := s.cfg.Gateway.OpenAIProxyStreamCircuit
	settings.disabled = cfg.Disabled
	if cfg.FailureThreshold > 0 {
		settings.failureThreshold = cfg.FailureThreshold
	}
	if cfg.WindowSeconds > 0 {
		settings.failureWindow = time.Duration(cfg.WindowSeconds) * time.Second
	}
	if cfg.TTLSeconds > 0 {
		settings.quarantineTTL = time.Duration(cfg.TTLSeconds) * time.Second
	}
	return settings
}

func newOpenAIProxyStreamCircuit(settings openAIProxyStreamCircuitSettings) *openAIProxyStreamCircuit {
	if settings.failureThreshold <= 0 {
		settings.failureThreshold = defaultOpenAIProxyStreamFailureThreshold
	}
	if settings.failureWindow <= 0 {
		settings.failureWindow = defaultOpenAIProxyStreamFailureWindow
	}
	if settings.quarantineTTL <= 0 {
		settings.quarantineTTL = defaultOpenAIProxyStreamQuarantineTTL
	}
	if settings.maxEntries <= 0 {
		settings.maxEntries = defaultOpenAIProxyStreamCircuitMaxEntries
	}
	if settings.collapseInterval < 0 {
		settings.collapseInterval = 0
	}
	return &openAIProxyStreamCircuit{
		settings: settings,
		entries:  make(map[openAIProxyStreamCircuitKey]openAIProxyStreamCircuitEntry),
	}
}

func (s *OpenAIGatewayService) getOpenAIProxyStreamCircuit() *openAIProxyStreamCircuit {
	if s == nil {
		return nil
	}
	s.openaiProxyStreamCircuitOnce.Do(func() {
		if s.openaiProxyStreamCircuit == nil {
			s.openaiProxyStreamCircuit = newOpenAIProxyStreamCircuit(resolveOpenAIProxyStreamCircuitSettings(s))
			if s.cfg != nil && !s.openaiProxyStreamCircuit.settings.disabled {
				s.openaiProxyStreamCircuit.sharedEOF.pressure.path = s.cfg.Gateway.OpenAIProxyStreamCircuit.PressureFile
			}
		}
	})
	return s.openaiProxyStreamCircuit
}

func (c *openAIProxyStreamCircuit) recordFailure(key openAIProxyStreamCircuitKey, now time.Time) (bool, time.Time) {
	if c == nil || c.settings.disabled || key.accountID <= 0 || key.proxyID <= 0 {
		return false, time.Time{}
	}
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, exists := c.entries[key]
	if exists && now.Before(entry.blockedUntil) {
		entry.lastTouched = now
		c.entries[key] = entry
		return false, entry.blockedUntil
	}
	if !exists {
		c.ensureCapacityLocked(now)
	}
	if entry.windowStart.IsZero() || now.Before(entry.windowStart) || now.Sub(entry.windowStart) > c.settings.failureWindow {
		entry.failureCount = 0
		entry.windowStart = now
		entry.blockedUntil = time.Time{}
	}
	// Collapse a burst of disconnects into one failure event: when a proxy or
	// a multiplexed HTTP/2 connection dies, every in-flight stream reports the
	// same underlying incident within moments of each other.
	if c.settings.collapseInterval > 0 && !entry.lastFailureAt.IsZero() &&
		now.Sub(entry.lastFailureAt) >= 0 && now.Sub(entry.lastFailureAt) < c.settings.collapseInterval {
		entry.lastTouched = now
		c.entries[key] = entry
		return false, time.Time{}
	}
	entry.failureCount++
	entry.lastFailureAt = now
	entry.lastTouched = now
	tripped := entry.failureCount >= c.settings.failureThreshold
	if tripped {
		entry.blockedUntil = now.Add(c.settings.quarantineTTL)
	}
	c.entries[key] = entry
	return tripped, entry.blockedUntil
}

func (c *openAIProxyStreamCircuit) recordSuccess(key openAIProxyStreamCircuitKey) bool {
	if c == nil || key.accountID <= 0 || key.proxyID <= 0 {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, ok := c.entries[key]; !ok {
		return false
	}
	delete(c.entries, key)
	return true
}

func (c *openAIProxyStreamCircuit) isBlocked(key openAIProxyStreamCircuitKey, now time.Time) bool {
	if c == nil || c.settings.disabled || key.accountID <= 0 || key.proxyID <= 0 {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	entry, ok := c.entries[key]
	if !ok || entry.blockedUntil.IsZero() {
		return false
	}
	if !now.Before(entry.blockedUntil) {
		delete(c.entries, key)
		return false
	}
	return true
}

// activeBlockCount reports how many account+proxy pairs are currently
// quarantined. It gates the fail-open retry: a "no available accounts"
// selection result only warrants a second, quarantine-blind pass when the
// circuit is actually withholding capacity.
func (c *openAIProxyStreamCircuit) activeBlockCount(now time.Time) int {
	if c == nil || c.settings.disabled {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	count := 0
	for _, entry := range c.entries {
		if !entry.blockedUntil.IsZero() && now.Before(entry.blockedUntil) {
			count++
		}
	}
	return count
}

func (c *openAIProxyStreamCircuit) ensureCapacityLocked(now time.Time) {
	if len(c.entries) < c.settings.maxEntries {
		return
	}
	for key, entry := range c.entries {
		staleObservation := entry.blockedUntil.IsZero() && now.Sub(entry.lastTouched) > c.settings.failureWindow
		expiredQuarantine := !entry.blockedUntil.IsZero() && !now.Before(entry.blockedUntil)
		if staleObservation || expiredQuarantine {
			delete(c.entries, key)
		}
	}
	if len(c.entries) < c.settings.maxEntries {
		return
	}
	var oldestKey openAIProxyStreamCircuitKey
	var oldest time.Time
	found := false
	for key, entry := range c.entries {
		if !found || entry.lastTouched.Before(oldest) {
			oldestKey = key
			oldest = entry.lastTouched
			found = true
		}
	}
	if found {
		delete(c.entries, oldestKey)
	}
}

// openAIEffectiveProxyAttribution resolves the proxy actually admitted for the
// request. Pool accounts may have a non-primary route in SelectedEgress while
// account.ProxyID still mirrors the durable primary route. Looking only at the
// latter makes stream failures invisible to the circuit and can send the next
// request through the same broken pool member.
func openAIEffectiveProxyAttribution(account *Account) (int64, *Proxy, bool) {
	if account == nil {
		return 0, nil, false
	}
	if selected := account.SelectedEgress; selected != nil {
		if binding := findAccountEgressBinding(account, selected); binding != nil && binding.Route != nil {
			if binding.Route.Kind != EgressRouteKindProxy || binding.Route.ProxyID == nil || *binding.Route.ProxyID <= 0 {
				return 0, nil, false
			}
			return *binding.Route.ProxyID, binding.Route.Proxy, true
		}
		// A request-local selection can briefly outlive a redacted account
		// projection. Only use the account proxy as a fallback when it agrees
		// with the selected transport; never turn a direct selection into a
		// proxy circuit entry merely because the account has a stale primary ID.
		if account.ProxyID != nil && *account.ProxyID > 0 && account.Proxy != nil &&
			account.Proxy.ID == *account.ProxyID {
			return *account.ProxyID, account.Proxy, true
		}
		return 0, nil, false
	}
	if admission := account.LegacyEgressAdmission; admission != nil {
		if admission.RouteKind != EgressRouteKindProxy || admission.ProxyID == nil || *admission.ProxyID <= 0 {
			return 0, nil, false
		}
		var proxy *Proxy
		if account.Proxy != nil && account.Proxy.ID == *admission.ProxyID {
			proxy = account.Proxy
		}
		return *admission.ProxyID, proxy, true
	}
	// Legacy, non-pool requests retain the existing conservative rule: a
	// configured ID without a hydrated Proxy does not prove that a proxy was
	// used by the transport.
	if account.ProxyID == nil || *account.ProxyID <= 0 || account.Proxy == nil || account.Proxy.ID <= 0 {
		return 0, nil, false
	}
	return account.Proxy.ID, account.Proxy, true
}

func openAIProxyStreamCircuitProxyID(account *Account) (int64, bool) {
	if account == nil || account.Platform != PlatformOpenAI {
		return 0, false
	}
	proxyID, _, ok := openAIEffectiveProxyAttribution(account)
	if ok {
		return proxyID, true
	}
	// An explicit request-local route is authoritative. If it is direct (or
	// malformed), do not fall back to a stale durable primary proxy ID.
	if account.SelectedEgress != nil || account.LegacyEgressAdmission != nil {
		return 0, false
	}
	// The circuit predates hydrated proxy objects and intentionally retains the
	// account-level ID fallback for OpenAI scheduler snapshots. Ops attribution
	// remains conservative when the same snapshot has no transport object.
	if account.ProxyID != nil && *account.ProxyID > 0 {
		return *account.ProxyID, true
	}
	return 0, false
}

// openAIProxyStreamCircuitKeyForAccount derives the circuit key from the
// account that owned the failed stream. Accounts without a static proxy keep
// bypassing the circuit, matching the previous proxy-only behaviour.
func openAIProxyStreamCircuitKeyForAccount(account *Account) (openAIProxyStreamCircuitKey, bool) {
	if account == nil || account.ID <= 0 {
		return openAIProxyStreamCircuitKey{}, false
	}
	proxyID, ok := openAIProxyStreamCircuitProxyID(account)
	return openAIProxyStreamCircuitKey{accountID: account.ID, proxyID: proxyID}, ok
}

func (s *OpenAIGatewayService) recordOpenAIProxyStreamDisconnect(account *Account, streamErr error, upstreamRequestID string) {
	key, ok := openAIProxyStreamCircuitKeyForAccount(account)
	if !ok || streamErr == nil || errors.Is(streamErr, context.Canceled) || errors.Is(streamErr, context.DeadlineExceeded) {
		return
	}
	circuit := s.getOpenAIProxyStreamCircuit()
	tripped, until := circuit.recordFailure(key, time.Now())
	if !tripped {
		return
	}
	logger.L().With(zap.String("component", "service.openai_gateway")).Warn(
		"openai.proxy_quarantined_stream_disconnect",
		zap.Int64("proxy_id", key.proxyID),
		zap.Int64("account_id", key.accountID),
		zap.Time("until", until),
		zap.String("upstream_request_id", upstreamRequestID),
		zap.String("error", sanitizeUpstreamErrorMessage(streamErr.Error())),
	)
}

func (s *OpenAIGatewayService) clearOpenAIProxyStreamDisconnect(account *Account) {
	key, ok := openAIProxyStreamCircuitKeyForAccount(account)
	if !ok {
		return
	}
	if circuit := s.getOpenAIProxyStreamCircuit(); circuit != nil {
		circuit.recordSuccess(key)
	}
}

// openAIProxyStreamQuarantineBypassKey marks a selection pass that must ignore
// proxy quarantine. It is set for the second, fail-open selection attempt when
// the first pass found no available account while the circuit was withholding
// proxies: a degraded proxy is strictly better than answering 502 (#5056).
type openAIProxyStreamQuarantineBypassKey struct{}

func withOpenAIProxyStreamQuarantineBypass(ctx context.Context) context.Context {
	return context.WithValue(ctx, openAIProxyStreamQuarantineBypassKey{}, true)
}

func openAIProxyStreamQuarantineBypassed(ctx context.Context) bool {
	if ctx == nil {
		return false
	}
	bypassed, _ := ctx.Value(openAIProxyStreamQuarantineBypassKey{}).(bool)
	return bypassed
}

func (s *OpenAIGatewayService) isOpenAIProxyStreamQuarantined(ctx context.Context, account *Account) bool {
	// An enforce-mode pool may admit a healthy route other than the primary
	// mirror. Skip entirely only if every bound route would be withheld.
	if account != nil && account.SelectedEgress == nil && account.LegacyEgressAdmission == nil &&
		accountUsesEnforcedEgressPool(ctx, s.settingService, account) {
		if p := proxySelectionFrom(ctx); p != nil && len(account.EgressBindings) > 0 && RequiredAccountEgressBindingFromContext(ctx) == "" {
			bypass := openAIProxyStreamQuarantineBypassed(ctx)
			for _, binding := range account.EgressBindings {
				if !p.avoidRoute(binding.Route, bypass) {
					return false
				}
			}
			return true
		}
		return false
	}
	key, ok := openAIProxyStreamCircuitKeyForAccount(account)
	if !ok {
		return false
	}
	bypass := openAIProxyStreamQuarantineBypassed(ctx)
	circuit := s.getOpenAIProxyStreamCircuit()
	if policy := proxySelectionFrom(ctx); policy != nil {
		_, proxy, _ := openAIEffectiveProxyAttribution(account)
		if policy.avoid(key.proxyID, proxy, bypass) {
			return true
		}
	}
	return circuit != nil && !bypass && circuit.isBlocked(key, time.Now())
}

// logOpenAIProxyStreamQuarantineFailOpen emits a rate-limited warning when a
// selection pass had to re-admit quarantined proxies to serve at all.
func (s *OpenAIGatewayService) logOpenAIProxyStreamQuarantineFailOpen(requestedModel string, blockedProxies int) {
	now := time.Now().UnixNano()
	last := s.openaiProxyStreamFailOpenLogAt.Load()
	if now-last < int64(openAIProxyStreamFailOpenLogInterval) ||
		!s.openaiProxyStreamFailOpenLogAt.CompareAndSwap(last, now) {
		return
	}
	logger.L().With(zap.String("component", "service.openai_gateway")).Warn(
		"openai.proxy_stream_quarantine_fail_open",
		zap.Int("blocked_proxies", blockedProxies),
		zap.String("model", requestedModel),
	)
}
