package repository

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

var accountEgressV2SyncConfigScript = redis.NewScript(`
	redis.replicate_commands()
	local key = KEYS[1]
	local incomingVersion = tonumber(ARGV[1])
	local incomingDigest = ARGV[2]
	local currentVersionRaw = redis.call('HGET', key, 'version')
	if currentVersionRaw ~= false then
		local currentVersion = tonumber(currentVersionRaw)
		if currentVersion > incomingVersion then
			return 'CONFIG_STALE'
		end
		if currentVersion == incomingVersion then
			if redis.call('HGET', key, 'digest') ~= incomingDigest then
				return 'CONFIG_CONFLICT'
			end
			return 'OK'
		end
	end

	redis.call('DEL', key)
	redis.call('HSET', key,
		'version', ARGV[1],
		'digest', incomingDigest,
		'limit', ARGV[3],
		'max_waiting', ARGV[4])
	local candidateCount = tonumber(ARGV[5])
	local offset = 6
	for i = 1, candidateCount do
		redis.call('HSET', key, 'binding:' .. ARGV[offset], ARGV[offset + 1])
		offset = offset + 2
	end
	return 'OK'
`)

// These scripts reproduce rollout markers written by earlier deployments.
var (
	accountEgressBeginPoolTransitionScript = redis.NewScript(`
		local modeKey = KEYS[1]
		local poolTotalKey = KEYS[2]
		local legacyRegularKey = KEYS[3]
		local legacyLiveKey = KEYS[4]
		local poolTTL = tonumber(ARGV[1])
		local legacyRegularTTL = tonumber(ARGV[2])
		local legacyLiveTTL = tonumber(ARGV[3])
		local timeResult = redis.call('TIME')
		local nowSeconds = tonumber(timeResult[1])
		local nowMillis = nowSeconds * 1000 + math.floor(tonumber(timeResult[2]) / 1000)
		redis.call('ZREMRANGEBYSCORE', poolTotalKey, '-inf', nowMillis - poolTTL)
		redis.call('ZREMRANGEBYSCORE', legacyRegularKey, '-inf', nowSeconds - legacyRegularTTL)
		redis.call('ZREMRANGEBYSCORE', legacyLiveKey, '-inf', nowSeconds - legacyLiveTTL)
		local legacyActive = redis.call('ZCARD', legacyRegularKey) + redis.call('ZCARD', legacyLiveKey)
		if legacyActive > 0 then
			redis.call('SET', modeKey, 'transition')
			return 'transition'
		end
		redis.call('SET', modeKey, 'pool')
		return 'pool'
	`)

	accountEgressBeginLegacyTransitionScript = redis.NewScript(`
		local modeKey = KEYS[1]
		local poolTotalKey = KEYS[2]
		local poolTTL = tonumber(ARGV[1])
		local timeResult = redis.call('TIME')
		local nowMillis = tonumber(timeResult[1]) * 1000 + math.floor(tonumber(timeResult[2]) / 1000)
		redis.call('ZREMRANGEBYSCORE', poolTotalKey, '-inf', nowMillis - poolTTL)
		if redis.call('ZCARD', poolTotalKey) > 0 then
			redis.call('SET', modeKey, 'to_legacy')
			return 'to_legacy'
		end
		redis.call('SET', modeKey, 'legacy')
		return 'legacy'
	`)
)

// BeginAccountEgressPoolTransition fences new legacy admissions before pool
// selection starts. Existing legacy leases remain refreshable while their
// admission-time identity mirrors are drained or bridged.
func (c *concurrencyCache) BeginAccountEgressPoolTransition(ctx context.Context, accountID int64) (string, error) {
	if c == nil || c.rdb == nil || accountID <= 0 {
		return "", errors.New("account egress redis cache is unavailable")
	}
	return accountEgressBeginPoolTransitionScript.Run(ctx, c.rdb, []string{
		accountEgressModeKey(accountID),
		accountEgressTotalKey(accountID),
		accountEgressLegacyRegularKey(accountID),
		accountEgressLegacyLiveKey(accountID),
	}, accountEgressDurationMilliseconds(service.AccountEgressLeaseTTL), c.slotTTLSeconds, liveLeaseTTLSeconds).Text()
}

// BeginAccountEgressLegacyTransition fences new pool and legacy admissions
// until existing pool leases drain. The final pool release advances to legacy.
func (c *concurrencyCache) BeginAccountEgressLegacyTransition(ctx context.Context, accountID int64) (string, error) {
	if c == nil || c.rdb == nil || accountID <= 0 {
		return "", errors.New("account egress redis cache is unavailable")
	}
	return accountEgressBeginLegacyTransitionScript.Run(ctx, c.rdb, []string{
		accountEgressModeKey(accountID),
		accountEgressTotalKey(accountID),
	}, accountEgressDurationMilliseconds(service.AccountEgressLeaseTTL)).Text()
}

func newAccountEgressCacheTest(t *testing.T) (*concurrencyCache, *miniredis.Miniredis) {
	t.Helper()
	server := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	cache := NewConcurrencyCache(rdb, 15, 120).(*concurrencyCache)
	return cache, server
}

type accountEgressCommandHook struct {
	mu       sync.Mutex
	commands []string
}

func (h *accountEgressCommandHook) DialHook(next redis.DialHook) redis.DialHook { return next }

func (h *accountEgressCommandHook) ProcessHook(next redis.ProcessHook) redis.ProcessHook {
	return func(ctx context.Context, cmd redis.Cmder) error {
		h.record(cmd)
		return next(ctx, cmd)
	}
}

func (h *accountEgressCommandHook) ProcessPipelineHook(next redis.ProcessPipelineHook) redis.ProcessPipelineHook {
	return func(ctx context.Context, cmds []redis.Cmder) error {
		for _, cmd := range cmds {
			h.record(cmd)
		}
		return next(ctx, cmds)
	}
}

func (h *accountEgressCommandHook) record(cmd redis.Cmder) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.commands = append(h.commands, cmd.Name())
}

func (h *accountEgressCommandHook) Commands() []string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]string(nil), h.commands...)
}

func accountEgressTestConfig(accountID int64, limit, maxWaiting int, candidates ...service.AccountEgressCandidate) service.AccountEgressPoolConfig {
	return service.AccountEgressPoolConfig{
		AccountID:              accountID,
		Version:                1,
		AuthorityRevision:      1,
		PerIdentityConcurrency: limit,
		MaxWaiting:             maxWaiting,
		Candidates:             candidates,
	}
}

func accountEgressTestCandidate(position int, routeID int64, identityID string) service.AccountEgressCandidate {
	return service.AccountEgressCandidate{
		BindingID:  "route:" + string(rune('a'+position)),
		RouteID:    routeID,
		IdentityID: identityID,
		Position:   position,
		Primary:    position == 0,
		Healthy:    true,
	}
}

func syncAccountEgressTestConfig(t *testing.T, cache *concurrencyCache, config service.AccountEgressPoolConfig) {
	t.Helper()
	result, err := cache.SyncAccountEgressConfigs(context.Background(), []service.AccountEgressPoolConfig{config})
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressConfigSyncOK, result[config.AccountID])
}

// syncAccountEgressV2Config runs the exact config writer contract used by the
// rollback binary. It intentionally has no authority_revision field.
func syncAccountEgressV2Config(t *testing.T, cache *concurrencyCache, config service.AccountEgressPoolConfig) string {
	t.Helper()
	digest, err := config.Digest()
	require.NoError(t, err)
	candidates := config.SortedCandidates()
	args := make([]any, 0, 5+len(candidates)*2)
	args = append(args, config.Version, digest, config.PerIdentityConcurrency, config.MaxWaiting, len(candidates))
	for _, candidate := range candidates {
		args = append(args, accountEgressIDHash(candidate.BindingID), accountEgressBindingMapping(candidate))
	}
	raw, err := accountEgressV2SyncConfigScript.Run(context.Background(), cache.rdb, []string{
		accountEgressBaseKey(config.AccountID) + ":config:v2",
	}, args...).Result()
	require.NoError(t, err)
	return fmt.Sprint(raw)
}

func acquireAccountEgressTest(
	t *testing.T,
	cache *concurrencyCache,
	config service.AccountEgressPoolConfig,
	leaseID string,
	required string,
	preferred string,
) service.AccountEgressAcquireResult {
	t.Helper()
	result, err := cache.AcquireAccountEgress(context.Background(), service.AccountEgressCacheAcquireRequest{
		AccountEgressAcquireRequest: service.AccountEgressAcquireRequest{
			Config:             config,
			LeaseID:            leaseID,
			RequiredBindingID:  required,
			PreferredBindingID: preferred,
		},
		LeaseTTL:  service.AccountEgressLeaseTTL,
		WaiterTTL: 2 * time.Minute,
	})
	require.NoError(t, err)
	return result
}

func releaseAccountEgressTest(t *testing.T, cache *concurrencyCache, config service.AccountEgressPoolConfig, result service.AccountEgressAcquireResult) {
	t.Helper()
	require.NoError(t, cache.ReleaseAccountEgressLease(context.Background(), service.AccountEgressLeaseRef{
		AccountID:         config.AccountID,
		ID:                result.LeaseID,
		BindingID:         result.BindingID,
		RouteID:           result.RouteID,
		IdentityID:        result.IdentityID,
		ConfigVersion:     result.ConfigVersion,
		AuthorityRevision: result.AuthorityRevision,
	}))
}

func TestAccountEgressKeysShareAccountHashTag(t *testing.T) {
	accountID := int64(42)
	tag := "{acct:42}"
	keys := []string{
		accountEgressConfigKey(accountID),
		accountEgressWaitersKey(accountID),
		accountEgressRRKey(accountID),
		accountEgressModeKey(accountID),
		accountEgressTotalKey(accountID),
		accountEgressLegacyRegularKey(accountID),
		accountEgressLegacyLiveKey(accountID),
		accountEgressIdentityKey(accountID, "public-ip:192.0.2.10"),
		accountEgressLeaseKey(accountID, "request/with:unsafe-key-chars"),
	}
	for _, key := range keys {
		require.Contains(t, key, tag)
	}
	require.NotContains(t, keys[len(keys)-2], "192.0.2.10")
	require.NotContains(t, keys[len(keys)-1], "unsafe-key-chars")
}

func TestAccountEgressConfigNamespaceIsAdditiveForMixedVersions(t *testing.T) {
	accountID := int64(43)
	legacyKey := accountEgressBaseKey(accountID) + ":config:v2"
	currentKey := accountEgressConfigKey(accountID)

	require.NotEqual(t, legacyKey, currentKey)
	require.Equal(t, accountEgressBaseKey(accountID)+":config:v3", currentKey)
	require.Contains(t, legacyKey, "{acct:43}")
	require.Contains(t, currentKey, "{acct:43}")
}

func TestAccountEgressConfigNamespaceIsolatesV2RollbackWriter(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	legacy := accountEgressTestConfig(1000, 1, 0, accountEgressTestCandidate(0, 10, "ip:a"))
	require.Equal(t, "OK", syncAccountEgressV2Config(t, cache, legacy))
	legacyKey := accountEgressBaseKey(legacy.AccountID) + ":config:v2"
	legacyBefore, err := cache.rdb.HGetAll(context.Background(), legacyKey).Result()
	require.NoError(t, err)

	current := legacy
	current.AuthorityRevision = 2
	current.Candidates = append([]service.AccountEgressCandidate(nil), legacy.Candidates...)
	current.Candidates[0].Healthy = false
	syncAccountEgressTestConfig(t, cache, current)

	legacyAfter, err := cache.rdb.HGetAll(context.Background(), legacyKey).Result()
	require.NoError(t, err)
	require.Equal(t, legacyBefore, legacyAfter)
	require.Equal(t, "OK", syncAccountEgressV2Config(t, cache, legacy))
	require.Equal(t, legacyBefore, cache.rdb.HGetAll(context.Background(), legacyKey).Val())
	require.Equal(t, service.AccountEgressStatusNoEligibleEgress,
		acquireAccountEgressTest(t, cache, current, "mixed-version", "", "").Status)
}

func TestAccountEgressConfigVersionFence(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	config := accountEgressTestConfig(1001, 2, 0, accountEgressTestCandidate(0, 11, "ip:a"))
	config.Version = 2
	syncAccountEgressTestConfig(t, cache, config)

	stale := config
	stale.Version = 1
	result, err := cache.SyncAccountEgressConfigs(context.Background(), []service.AccountEgressPoolConfig{stale})
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressConfigSyncStale, result[config.AccountID])

	conflict := config
	conflict.PerIdentityConcurrency = 3
	result, err = cache.SyncAccountEgressConfigs(context.Background(), []service.AccountEgressPoolConfig{conflict})
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressConfigSyncConflict, result[config.AccountID])
}

func TestAccountEgressAuthorityRevisionAdvancesWhenRuntimeVersionSaturates(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	config := accountEgressTestConfig(1031, 1, 0, accountEgressTestCandidate(0, 91, "ip:a"))
	config.Version = math.MaxInt64
	config.AuthorityRevision = 11
	syncAccountEgressTestConfig(t, cache, config)

	advanced := config
	advanced.AuthorityRevision = 12
	result, err := cache.SyncAccountEgressConfigs(context.Background(), []service.AccountEgressPoolConfig{advanced})
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressConfigSyncOK, result[config.AccountID])
	require.Equal(t, "12", cache.rdb.HGet(context.Background(), accountEgressConfigKey(config.AccountID), "authority_revision").Val())

	acquired := acquireAccountEgressTest(t, cache, advanced, "saturated-version", "", "")
	require.Equal(t, service.AccountEgressStatusAcquired, acquired.Status)
	require.Equal(t, int64(12), acquired.AuthorityRevision)

	result, err = cache.SyncAccountEgressConfigs(context.Background(), []service.AccountEgressPoolConfig{config})
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressConfigSyncStale, result[config.AccountID])
}

func TestAccountEgressDistinctIdentitiesEachRespectLimit(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	config := accountEgressTestConfig(1002, 2, 0,
		accountEgressTestCandidate(0, 21, "ip:a"),
		accountEgressTestCandidate(1, 22, "ip:b"),
		accountEgressTestCandidate(2, 23, "ip:c"),
	)
	syncAccountEgressTestConfig(t, cache, config)

	counts := map[string]int{}
	for i := 0; i < 6; i++ {
		result := acquireAccountEgressTest(t, cache, config, "distinct-"+string(rune('a'+i)), "", "")
		require.Equal(t, service.AccountEgressStatusAcquired, result.Status)
		require.Equal(t, 6, result.EffectiveCapacity)
		counts[result.IdentityID]++
	}
	require.Equal(t, map[string]int{"ip:a": 2, "ip:b": 2, "ip:c": 2}, counts)
	require.Equal(t, service.AccountEgressStatusFull, acquireAccountEgressTest(t, cache, config, "distinct-overflow", "", "").Status)
}

func TestAccountEgressBindingsSharingIdentityShareCapacity(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	first := accountEgressTestCandidate(0, 31, "ip:shared")
	second := accountEgressTestCandidate(1, 32, "ip:shared")
	config := accountEgressTestConfig(1003, 2, 0, first, second)
	syncAccountEgressTestConfig(t, cache, config)

	require.Equal(t, service.AccountEgressStatusAcquired, acquireAccountEgressTest(t, cache, config, "shared-1", first.BindingID, "").Status)
	require.Equal(t, service.AccountEgressStatusAcquired, acquireAccountEgressTest(t, cache, config, "shared-2", second.BindingID, "").Status)
	require.Equal(t, service.AccountEgressStatusFull, acquireAccountEgressTest(t, cache, config, "shared-3", second.BindingID, "").Status)
	count, err := cache.rdb.ZCard(context.Background(), accountEgressIdentityKey(config.AccountID, "ip:shared")).Result()
	require.NoError(t, err)
	require.Equal(t, int64(2), count)
}

func TestAccountEgressRequiredNeverDriftsAndPreferredSpills(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	first := accountEgressTestCandidate(0, 41, "ip:a")
	second := accountEgressTestCandidate(1, 42, "ip:b")
	config := accountEgressTestConfig(1004, 1, 0, first, second)
	syncAccountEgressTestConfig(t, cache, config)

	firstResult := acquireAccountEgressTest(t, cache, config, "affinity-1", first.BindingID, "")
	require.Equal(t, first.BindingID, firstResult.BindingID)
	require.Equal(t, service.AccountEgressStatusFull, acquireAccountEgressTest(t, cache, config, "affinity-required", first.BindingID, "").Status)
	spill := acquireAccountEgressTest(t, cache, config, "affinity-preferred", "", first.BindingID)
	require.Equal(t, service.AccountEgressStatusAcquired, spill.Status)
	require.Equal(t, second.BindingID, spill.BindingID)
	releaseAccountEgressTest(t, cache, config, firstResult)
	releaseAccountEgressTest(t, cache, config, spill)

	unhealthy := config
	unhealthy.Version = 2
	unhealthy.Candidates[0].Healthy = false
	syncAccountEgressTestConfig(t, cache, unhealthy)
	require.Equal(t, service.AccountEgressStatusRequiredBindingUnavailable, acquireAccountEgressTest(t, cache, unhealthy, "affinity-unhealthy", first.BindingID, "").Status)
}

func TestAccountEgressUnhealthyIdentityDrainsWithoutBlockingHealthyCapacity(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	first := accountEgressTestCandidate(0, 45, "ip:a")
	second := accountEgressTestCandidate(1, 46, "ip:b")
	config := accountEgressTestConfig(1010, 1, 0, first, second)
	syncAccountEgressTestConfig(t, cache, config)

	draining := acquireAccountEgressTest(t, cache, config, "draining-owner", first.BindingID, "")
	require.Equal(t, service.AccountEgressStatusAcquired, draining.Status)

	updated := config
	updated.Version = 2
	updated.Candidates = append([]service.AccountEgressCandidate(nil), config.Candidates...)
	updated.Candidates[0].Healthy = false
	syncAccountEgressTestConfig(t, cache, updated)

	healthy := acquireAccountEgressTest(t, cache, updated, "healthy-owner", "", "")
	require.Equal(t, service.AccountEgressStatusAcquired, healthy.Status)
	require.Equal(t, second.BindingID, healthy.BindingID)
	require.Equal(t, 2, healthy.ActiveTotal)
	require.Equal(t, 1, healthy.EffectiveCapacity)
	require.Equal(t, service.AccountEgressStatusFull, acquireAccountEgressTest(t, cache, updated, "healthy-overflow", "", "").Status)

	loads, err := cache.GetAccountEgressLoadsBatch(context.Background(), []service.AccountEgressPoolConfig{updated}, service.AccountEgressLeaseTTL, 2*time.Minute)
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressStatusAcquired, loads[updated.AccountID].Status)
	require.Equal(t, 2, loads[updated.AccountID].ActiveTotal)
	require.Equal(t, 1, loads[updated.AccountID].EffectiveCapacity)
}

func TestAccountEgressRemovedIdentityDoesNotMakeLoadStale(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	old := accountEgressTestCandidate(0, 48, "ip:old")
	config := accountEgressTestConfig(1012, 1, 0, old)
	syncAccountEgressTestConfig(t, cache, config)
	owner := acquireAccountEgressTest(t, cache, config, "removed-identity-owner", old.BindingID, "")
	require.Equal(t, service.AccountEgressStatusAcquired, owner.Status)

	newCandidate := accountEgressTestCandidate(0, 49, "ip:new")
	updated := accountEgressTestConfig(1012, 1, 0, newCandidate)
	updated.Version = config.Version + 1
	syncAccountEgressTestConfig(t, cache, updated)

	loads, err := cache.GetAccountEgressLoadsBatch(context.Background(), []service.AccountEgressPoolConfig{updated}, service.AccountEgressLeaseTTL, 2*time.Minute)
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressStatusAcquired, loads[updated.AccountID].Status)
	require.Equal(t, 1, loads[updated.AccountID].ActiveTotal)
	require.Equal(t, 1, loads[updated.AccountID].EffectiveCapacity)
	releaseAccountEgressTest(t, cache, config, owner)
}

func TestAccountEgressAllUnhealthyReturnsNoEligibleEgress(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	candidate := accountEgressTestCandidate(0, 47, "ip:a")
	candidate.Healthy = false
	config := accountEgressTestConfig(1011, 1, 0, candidate)
	syncAccountEgressTestConfig(t, cache, config)

	result := acquireAccountEgressTest(t, cache, config, "all-unhealthy", "", "")
	require.Equal(t, service.AccountEgressStatusNoEligibleEgress, result.Status)
	require.Equal(t, 0, result.EffectiveCapacity)
}

func TestAccountEgressFIFOAndIdempotentRetry(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	candidate := accountEgressTestCandidate(0, 51, "ip:a")
	config := accountEgressTestConfig(1005, 1, 3, candidate)
	syncAccountEgressTestConfig(t, cache, config)

	owner := acquireAccountEgressTest(t, cache, config, "fifo-owner", "", "")
	require.Equal(t, service.AccountEgressStatusAcquired, owner.Status)
	require.Equal(t, service.AccountEgressStatusFull, acquireAccountEgressTest(t, cache, config, "fifo-second", "", "").Status)
	require.Equal(t, service.AccountEgressStatusNotQueueHead, acquireAccountEgressTest(t, cache, config, "fifo-third", "", "").Status)
	releaseAccountEgressTest(t, cache, config, owner)

	require.Equal(t, service.AccountEgressStatusNotQueueHead, acquireAccountEgressTest(t, cache, config, "fifo-third", "", "").Status)
	second := acquireAccountEgressTest(t, cache, config, "fifo-second", "", "")
	require.Equal(t, service.AccountEgressStatusAcquired, second.Status)
	retry := acquireAccountEgressTest(t, cache, config, "fifo-second", "", "")
	require.Equal(t, service.AccountEgressStatusAcquired, retry.Status)
	require.Equal(t, second.BindingID, retry.BindingID)
	require.Equal(t, 1, retry.ActiveTotal)
	releaseAccountEgressTest(t, cache, config, second)
	require.Equal(t, service.AccountEgressStatusAcquired, acquireAccountEgressTest(t, cache, config, "fifo-third", "", "").Status)
}

func TestAccountEgressRefreshCannotRecreateMissingLeaseAndReleaseRestoresCapacity(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	candidate := accountEgressTestCandidate(0, 61, "ip:a")
	config := accountEgressTestConfig(1006, 1, 0, candidate)
	syncAccountEgressTestConfig(t, cache, config)

	result := acquireAccountEgressTest(t, cache, config, "refresh-1", "", "")
	ref := service.AccountEgressLeaseRef{AccountID: config.AccountID, ID: result.LeaseID, BindingID: result.BindingID, RouteID: result.RouteID, IdentityID: result.IdentityID, ConfigVersion: result.ConfigVersion, AuthorityRevision: result.AuthorityRevision}
	statuses, err := cache.RefreshAccountEgressLeases(context.Background(), []service.AccountEgressLeaseRef{ref}, service.AccountEgressLeaseTTL)
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressLeaseRefreshActive, statuses[ref.Key()])

	require.NoError(t, cache.rdb.ZRem(context.Background(), accountEgressIdentityKey(config.AccountID, result.IdentityID), accountEgressIDHash(result.LeaseID)).Err())
	statuses, err = cache.RefreshAccountEgressLeases(context.Background(), []service.AccountEgressLeaseRef{ref}, service.AccountEgressLeaseTTL)
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressLeaseRefreshLost, statuses[ref.Key()])
	require.NoError(t, cache.ReleaseAccountEgressLease(context.Background(), ref))
	require.Equal(t, service.AccountEgressStatusAcquired, acquireAccountEgressTest(t, cache, config, "refresh-2", "", "").Status)
}

func TestAccountEgressReleaseDoesNotDeleteReplacementLease(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(service.AccountEgressLeaseRef) (string, string, service.AccountEgressLeaseRef)
	}{
		{
			name: "binding",
			mutate: func(ref service.AccountEgressLeaseRef) (string, string, service.AccountEgressLeaseRef) {
				ref.BindingID = "replacement-binding"
				return "binding_hash", accountEgressIDHash(ref.BindingID), ref
			},
		},
		{
			name: "route",
			mutate: func(ref service.AccountEgressLeaseRef) (string, string, service.AccountEgressLeaseRef) {
				ref.RouteID++
				return "route_id", strconv.FormatInt(ref.RouteID, 10), ref
			},
		},
		{
			name: "version",
			mutate: func(ref service.AccountEgressLeaseRef) (string, string, service.AccountEgressLeaseRef) {
				ref.ConfigVersion++
				return "version", strconv.FormatInt(ref.ConfigVersion, 10), ref
			},
		},
		{
			name: "authority revision",
			mutate: func(ref service.AccountEgressLeaseRef) (string, string, service.AccountEgressLeaseRef) {
				ref.AuthorityRevision++
				return "authority_revision", strconv.FormatInt(ref.AuthorityRevision, 10), ref
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cache, _ := newAccountEgressCacheTest(t)
			config := accountEgressTestConfig(1032, 1, 0, accountEgressTestCandidate(0, 63, "ip:a"))
			syncAccountEgressTestConfig(t, cache, config)
			result := acquireAccountEgressTest(t, cache, config, "reused-lease", "", "")
			oldRef := service.AccountEgressLeaseRef{
				AccountID: config.AccountID, ID: result.LeaseID, BindingID: result.BindingID,
				RouteID: result.RouteID, IdentityID: result.IdentityID, ConfigVersion: result.ConfigVersion,
				AuthorityRevision: result.AuthorityRevision,
			}
			field, value, replacementRef := tt.mutate(oldRef)
			ctx := context.Background()
			require.NoError(t, cache.rdb.HSet(ctx, accountEgressLeaseKey(config.AccountID, result.LeaseID), field, value).Err())

			require.NoError(t, cache.ReleaseAccountEgressLease(ctx, oldRef))
			require.Equal(t, int64(1), cache.rdb.Exists(ctx, accountEgressLeaseKey(config.AccountID, result.LeaseID)).Val())
			require.Equal(t, int64(1), cache.rdb.ZCard(ctx, accountEgressIdentityKey(config.AccountID, result.IdentityID)).Val())
			require.Equal(t, int64(1), cache.rdb.ZCard(ctx, accountEgressTotalKey(config.AccountID)).Val())

			require.NoError(t, cache.ReleaseAccountEgressLease(ctx, replacementRef))
			require.Zero(t, cache.rdb.Exists(ctx, accountEgressLeaseKey(config.AccountID, result.LeaseID)).Val())
			require.Zero(t, cache.rdb.ZCard(ctx, accountEgressIdentityKey(config.AccountID, result.IdentityID)).Val())
			require.Zero(t, cache.rdb.ZCard(ctx, accountEgressTotalKey(config.AccountID)).Val())
		})
	}

	t.Run("missing metadata cleans orphaned members", func(t *testing.T) {
		cache, _ := newAccountEgressCacheTest(t)
		config := accountEgressTestConfig(1033, 1, 0, accountEgressTestCandidate(0, 64, "ip:a"))
		syncAccountEgressTestConfig(t, cache, config)
		result := acquireAccountEgressTest(t, cache, config, "orphaned-lease", "", "")
		ref := service.AccountEgressLeaseRef{
			AccountID: config.AccountID, ID: result.LeaseID, BindingID: result.BindingID,
			RouteID: result.RouteID, IdentityID: result.IdentityID, ConfigVersion: result.ConfigVersion,
			AuthorityRevision: result.AuthorityRevision,
		}
		ctx := context.Background()
		require.NoError(t, cache.rdb.Del(ctx, accountEgressLeaseKey(config.AccountID, result.LeaseID)).Err())

		require.NoError(t, cache.ReleaseAccountEgressLease(ctx, ref))
		require.Zero(t, cache.rdb.ZCard(ctx, accountEgressIdentityKey(config.AccountID, result.IdentityID)).Val())
		require.Zero(t, cache.rdb.ZCard(ctx, accountEgressTotalKey(config.AccountID)).Val())
	})
}

func TestAccountEgressRefreshDrainsChangedConfigAndKeepsReservationUntilRelease(t *testing.T) {
	for _, test := range []struct {
		name   string
		mutate func(context.Context, *concurrencyCache, service.AccountEgressPoolConfig, service.AccountEgressAcquireResult)
	}{
		{
			name: "config version",
			mutate: func(ctx context.Context, cache *concurrencyCache, config service.AccountEgressPoolConfig, _ service.AccountEgressAcquireResult) {
				require.NoError(t, cache.rdb.HSet(ctx, accountEgressConfigKey(config.AccountID), "version", config.Version+1).Err())
			},
		},
		{
			name: "binding mapping",
			mutate: func(ctx context.Context, cache *concurrencyCache, config service.AccountEgressPoolConfig, result service.AccountEgressAcquireResult) {
				require.NoError(t, cache.rdb.HSet(
					ctx,
					accountEgressConfigKey(config.AccountID),
					"binding:"+accountEgressIDHash(result.BindingID),
					accountEgressIDHash("different-identity")+":1:"+strconv.FormatInt(result.RouteID, 10),
				).Err())
			},
		},
	} {
		t.Run(test.name, func(t *testing.T) {
			cache, _ := newAccountEgressCacheTest(t)
			candidate := accountEgressTestCandidate(0, 62, "ip:a")
			config := accountEgressTestConfig(1026, 1, 0, candidate)
			syncAccountEgressTestConfig(t, cache, config)
			result := acquireAccountEgressTest(t, cache, config, "fence-1", "", "")
			ref := service.AccountEgressLeaseRef{
				AccountID: config.AccountID, ID: result.LeaseID, BindingID: result.BindingID,
				RouteID: result.RouteID, IdentityID: result.IdentityID, ConfigVersion: result.ConfigVersion,
				AuthorityRevision: result.AuthorityRevision,
			}
			ctx := context.Background()
			test.mutate(ctx, cache, config, result)

			statuses, err := cache.RefreshAccountEgressLeases(ctx, []service.AccountEgressLeaseRef{ref}, service.AccountEgressLeaseTTL)
			require.NoError(t, err)
			require.Equal(t, service.AccountEgressLeaseRefreshDraining, statuses[ref.Key()])
			require.Equal(t, int64(1), cache.rdb.ZCard(ctx, accountEgressIdentityKey(config.AccountID, result.IdentityID)).Val())
			require.Equal(t, int64(1), cache.rdb.ZCard(ctx, accountEgressTotalKey(config.AccountID)).Val())

			statuses, err = cache.KeepaliveFencedAccountEgressLeases(ctx, []service.AccountEgressLeaseRef{ref}, service.AccountEgressLeaseTTL)
			require.NoError(t, err)
			require.Equal(t, service.AccountEgressLeaseRefreshDraining, statuses[ref.Key()])
			require.Equal(t, "draining", cache.rdb.HGet(ctx, accountEgressLeaseKey(config.AccountID, result.LeaseID), "state").Val())

			require.NoError(t, cache.ReleaseAccountEgressLease(ctx, ref))
			require.Zero(t, cache.rdb.ZCard(ctx, accountEgressIdentityKey(config.AccountID, result.IdentityID)).Val())
			require.Zero(t, cache.rdb.ZCard(ctx, accountEgressTotalKey(config.AccountID)).Val())
		})
	}
}

func TestAccountEgressHealthChangeDrainsOldLeaseAndRejectsBadRoute(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	oldCandidate := accountEgressTestCandidate(0, 66, "ip:old")
	config := accountEgressTestConfig(1035, 1, 0, oldCandidate)
	syncAccountEgressTestConfig(t, cache, config)
	oldLease := acquireAccountEgressTest(t, cache, config, "health-old", "", "")
	ref := service.AccountEgressLeaseRef{AccountID: config.AccountID, ID: oldLease.LeaseID, BindingID: oldLease.BindingID, RouteID: oldLease.RouteID, IdentityID: oldLease.IdentityID, ConfigVersion: oldLease.ConfigVersion, AuthorityRevision: oldLease.AuthorityRevision}

	updated := config
	updated.Version++
	updated.AuthorityRevision++
	updated.Candidates = append([]service.AccountEgressCandidate(nil), config.Candidates...)
	updated.Candidates[0].Healthy = false
	syncAccountEgressTestConfig(t, cache, updated)
	statuses, err := cache.RefreshAccountEgressLeases(context.Background(), []service.AccountEgressLeaseRef{ref}, service.AccountEgressLeaseTTL)
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressLeaseRefreshDraining, statuses[ref.Key()])
	require.Equal(t, "draining", cache.rdb.HGet(context.Background(), accountEgressLeaseKey(config.AccountID, oldLease.LeaseID), "state").Val())
	// Reusing the same lease id must not resurrect the drained reservation.
	retry := acquireAccountEgressTest(t, cache, updated, oldLease.LeaseID, "", "")
	require.Equal(t, service.AccountEgressStatusConfigStale, retry.Status)

	newResult := acquireAccountEgressTest(t, cache, updated, "health-new", "", "")
	require.Equal(t, service.AccountEgressStatusNoEligibleEgress, newResult.Status)
	require.Equal(t, 0, newResult.EffectiveCapacity)

	require.NoError(t, cache.ReleaseAccountEgressLease(context.Background(), ref))
	newResult = acquireAccountEgressTest(t, cache, updated, "health-new-after-release", "", "")
	require.Equal(t, service.AccountEgressStatusNoEligibleEgress, newResult.Status)
}

func TestAccountEgressRemovedIdentityDoesNotBlockNewHealthyAdmission(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	old := accountEgressTestCandidate(0, 67, "ip:old")
	config := accountEgressTestConfig(1036, 1, 0, old)
	syncAccountEgressTestConfig(t, cache, config)
	oldLease := acquireAccountEgressTest(t, cache, config, "removed-old", "", "")
	ref := service.AccountEgressLeaseRef{AccountID: config.AccountID, ID: oldLease.LeaseID, BindingID: oldLease.BindingID, RouteID: oldLease.RouteID, IdentityID: oldLease.IdentityID, ConfigVersion: oldLease.ConfigVersion, AuthorityRevision: oldLease.AuthorityRevision}

	updated := accountEgressTestConfig(config.AccountID, 1, 0, accountEgressTestCandidate(0, 68, "ip:new"))
	updated.Version = config.Version + 1
	updated.AuthorityRevision = config.AuthorityRevision + 1
	syncAccountEgressTestConfig(t, cache, updated)
	statuses, err := cache.RefreshAccountEgressLeases(context.Background(), []service.AccountEgressLeaseRef{ref}, service.AccountEgressLeaseTTL)
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressLeaseRefreshDraining, statuses[ref.Key()])

	newResult := acquireAccountEgressTest(t, cache, updated, "removed-new", "", "")
	require.Equal(t, service.AccountEgressStatusAcquired, newResult.Status)
	require.Equal(t, updated.Candidates[0].BindingID, newResult.BindingID)
	require.NotEqual(t, oldLease.LeaseID, newResult.LeaseID)
	releaseAccountEgressTest(t, cache, updated, newResult)
	require.NoError(t, cache.ReleaseAccountEgressLease(context.Background(), ref))
}

func TestAccountEgressHardFencedLeaseNeverRevives(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	config := accountEgressTestConfig(1034, 1, 0, accountEgressTestCandidate(0, 65, "ip:a"))
	syncAccountEgressTestConfig(t, cache, config)
	result := acquireAccountEgressTest(t, cache, config, "hard-fenced", "", "")
	ref := service.AccountEgressLeaseRef{AccountID: config.AccountID, ID: result.LeaseID, BindingID: result.BindingID, RouteID: result.RouteID, IdentityID: result.IdentityID, ConfigVersion: result.ConfigVersion, AuthorityRevision: result.AuthorityRevision}
	ctx := context.Background()
	metadataKey := accountEgressLeaseKey(config.AccountID, result.LeaseID)
	require.NoError(t, cache.rdb.HSet(ctx, metadataKey, "state", "fenced").Err())
	statuses, err := cache.KeepaliveFencedAccountEgressLeases(ctx, []service.AccountEgressLeaseRef{ref}, service.AccountEgressLeaseTTL)
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressLeaseRefreshFenced, statuses[ref.Key()])
	require.Equal(t, "fenced", cache.rdb.HGet(ctx, metadataKey, "state").Val())
}

func TestAccountEgressLegacyPoolGateDrainsBothDirections(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	config := accountEgressTestConfig(1007, 1, 0, accountEgressTestCandidate(0, 71, "ip:a"))
	syncAccountEgressTestConfig(t, cache, config)
	ctx := context.Background()

	legacyAcquired, err := cache.AcquireAccountSlot(ctx, config.AccountID, 1, "legacy-regular")
	require.NoError(t, err)
	require.True(t, legacyAcquired)
	require.Equal(t, int64(1), cache.rdb.ZCard(ctx, accountEgressLegacyRegularKey(config.AccountID)).Val())
	require.Equal(t, service.AccountEgressStatusLegacyDraining, acquireAccountEgressTest(t, cache, config, "pool-blocked", "", "").Status)
	require.NoError(t, cache.ReleaseAccountSlot(ctx, config.AccountID, "legacy-regular"))
	require.Equal(t, int64(0), cache.rdb.ZCard(ctx, accountEgressLegacyRegularKey(config.AccountID)).Val())

	pool := acquireAccountEgressTest(t, cache, config, "pool-owner", "", "")
	require.Equal(t, service.AccountEgressStatusAcquired, pool.Status)
	legacyAcquired, err = cache.AcquireAccountSlot(ctx, config.AccountID, 1, "legacy-blocked")
	require.NoError(t, err)
	require.False(t, legacyAcquired)
	require.Equal(t, "pool", cache.rdb.Get(ctx, accountEgressModeKey(config.AccountID)).Val())
	liveAcquired, err := cache.AcquireLiveLease(ctx, config.AccountID, 1, 9001, 1, 9002, "legacy-live-blocked", false)
	require.NoError(t, err)
	require.False(t, liveAcquired)
	require.Equal(t, "pool", cache.rdb.Get(ctx, accountEgressModeKey(config.AccountID)).Val())
	releaseAccountEgressTest(t, cache, config, pool)
	require.Equal(t, "pool", cache.rdb.Get(ctx, accountEgressModeKey(config.AccountID)).Val())

	liveAcquired, err = cache.AcquireLiveLease(ctx, config.AccountID, 1, 9001, 1, 9002, "legacy-live", false)
	require.NoError(t, err)
	require.True(t, liveAcquired)
	require.Equal(t, int64(1), cache.rdb.ZCard(ctx, accountEgressLegacyLiveKey(config.AccountID)).Val())
	require.Equal(t, service.AccountEgressStatusLegacyDraining, acquireAccountEgressTest(t, cache, config, "pool-live-blocked", "", "").Status)
}

func TestAccountEgressTransitionBridgesLegacyByAdmissionIdentity(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	primary := accountEgressTestCandidate(0, 72, "ip:primary")
	second := accountEgressTestCandidate(1, 73, "ip:second")
	third := accountEgressTestCandidate(2, 74, "ip:third")
	config := accountEgressTestConfig(1015, 3, 0, primary, second, third)
	syncAccountEgressTestConfig(t, cache, config)
	ctx := context.Background()

	for index := 0; index < 3; index++ {
		acquired, err := cache.AcquireAccountSlotForEgress(ctx, config.AccountID, 3, fmt.Sprintf("transition-legacy-%d", index), primary.IdentityID)
		require.NoError(t, err)
		require.True(t, acquired)
	}
	loads, err := cache.GetAccountEgressLoadsBatch(ctx, []service.AccountEgressPoolConfig{config}, service.AccountEgressLeaseTTL, 2*time.Minute)
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressStatusAcquired, loads[config.AccountID].Status)
	require.Equal(t, 3, loads[config.AccountID].ActiveTotal)
	require.Equal(t, 33, loads[config.AccountID].LoadRate)
	require.Equal(t, 3, loads[config.AccountID].IdentityLoads[primary.IdentityID])

	poolLeases := make([]service.AccountEgressAcquireResult, 0, 7)
	for index := 0; index < 6; index++ {
		result := acquireAccountEgressTest(t, cache, config, fmt.Sprintf("transition-pool-%d", index), "", "")
		require.Equal(t, service.AccountEgressStatusAcquired, result.Status)
		poolLeases = append(poolLeases, result)
	}
	require.Equal(t, "transition", cache.rdb.Get(ctx, accountEgressModeKey(config.AccountID)).Val())
	firstPoolRef := service.AccountEgressLeaseRef{
		AccountID: config.AccountID, ID: poolLeases[0].LeaseID, BindingID: poolLeases[0].BindingID,
		RouteID: poolLeases[0].RouteID, IdentityID: poolLeases[0].IdentityID, ConfigVersion: poolLeases[0].ConfigVersion,
		AuthorityRevision: poolLeases[0].AuthorityRevision,
	}
	statuses, err := cache.RefreshAccountEgressLeases(ctx, []service.AccountEgressLeaseRef{firstPoolRef}, service.AccountEgressLeaseTTL)
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressLeaseRefreshActive, statuses[firstPoolRef.Key()])
	require.Equal(t, service.AccountEgressStatusFull, acquireAccountEgressTest(t, cache, config, "transition-tenth", "", "").Status)

	legacyBlocked, err := cache.AcquireAccountSlot(ctx, config.AccountID, 3, "transition-new-legacy-blocked")
	require.NoError(t, err)
	require.False(t, legacyBlocked)

	loads, err = cache.GetAccountEgressLoadsBatch(ctx, []service.AccountEgressPoolConfig{config}, service.AccountEgressLeaseTTL, 2*time.Minute)
	require.NoError(t, err)
	load := loads[config.AccountID]
	require.Equal(t, service.AccountEgressStatusAcquired, load.Status)
	require.Equal(t, 9, load.ActiveTotal)
	require.Equal(t, map[string]int{
		primary.IdentityID: 3,
		second.IdentityID:  3,
		third.IdentityID:   3,
	}, load.IdentityLoads)

	require.NoError(t, cache.ReleaseAccountSlotForEgress(ctx, config.AccountID, "transition-legacy-0", primary.IdentityID))
	primaryPool := acquireAccountEgressTest(t, cache, config, "transition-primary-pool", primary.BindingID, "")
	require.Equal(t, service.AccountEgressStatusAcquired, primaryPool.Status)
	poolLeases = append(poolLeases, primaryPool)

	loads, err = cache.GetAccountEgressLoadsBatch(ctx, []service.AccountEgressPoolConfig{config}, service.AccountEgressLeaseTTL, 2*time.Minute)
	require.NoError(t, err)
	require.Equal(t, 9, loads[config.AccountID].ActiveTotal)
	require.Equal(t, 3, loads[config.AccountID].IdentityLoads[primary.IdentityID])

	for index := 1; index < 3; index++ {
		require.NoError(t, cache.ReleaseAccountSlotForEgress(ctx, config.AccountID, fmt.Sprintf("transition-legacy-%d", index), primary.IdentityID))
	}
	loads, err = cache.GetAccountEgressLoadsBatch(ctx, []service.AccountEgressPoolConfig{config}, service.AccountEgressLeaseTTL, 2*time.Minute)
	require.NoError(t, err)
	require.Equal(t, "pool", cache.rdb.Get(ctx, accountEgressModeKey(config.AccountID)).Val())
	require.Equal(t, 7, loads[config.AccountID].ActiveTotal)

	for _, lease := range poolLeases {
		releaseAccountEgressTest(t, cache, config, lease)
	}
}

func TestAccountEgressLegacyLoadKeepsAdmissionIdentityWhenPrimaryChanges(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	first := accountEgressTestCandidate(0, 75, "ip:first")
	second := accountEgressTestCandidate(1, 76, "ip:second")
	config := accountEgressTestConfig(1016, 1, 0, first, second)
	syncAccountEgressTestConfig(t, cache, config)
	ctx := context.Background()

	acquired, err := cache.AcquireAccountSlotForEgress(ctx, config.AccountID, 1, "legacy-on-first", first.IdentityID)
	require.NoError(t, err)
	require.True(t, acquired)

	updated := config
	updated.Version = 2
	updated.Candidates = append([]service.AccountEgressCandidate(nil), config.Candidates...)
	updated.Candidates[0].Primary = false
	updated.Candidates[1].Primary = true
	syncAccountEgressTestConfig(t, cache, updated)

	loads, err := cache.GetAccountEgressLoadsBatch(ctx, []service.AccountEgressPoolConfig{updated}, service.AccountEgressLeaseTTL, 2*time.Minute)
	require.NoError(t, err)
	require.Equal(t, map[string]int{first.IdentityID: 1, second.IdentityID: 0}, loads[config.AccountID].IdentityLoads)

	secondLease := acquireAccountEgressTest(t, cache, updated, "pool-on-second", second.BindingID, "")
	require.Equal(t, service.AccountEgressStatusAcquired, secondLease.Status)
	require.Equal(t, second.IdentityID, secondLease.IdentityID)
	require.Equal(t, service.AccountEgressStatusFull, acquireAccountEgressTest(t, cache, updated, "pool-over-first", first.BindingID, "").Status)

	releaseAccountEgressTest(t, cache, updated, secondLease)
	require.NoError(t, cache.ReleaseAccountSlotForEgress(ctx, config.AccountID, "legacy-on-first", first.IdentityID))
}

func TestLegacyAdmissionDoesNotInitiatePoolToLegacyTransition(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	candidate := accountEgressTestCandidate(0, 77, "ip:only")
	config := accountEgressTestConfig(1017, 1, 0, candidate)
	syncAccountEgressTestConfig(t, cache, config)
	ctx := context.Background()

	pool := acquireAccountEgressTest(t, cache, config, "pool-owner", "", "")
	require.Equal(t, service.AccountEgressStatusAcquired, pool.Status)
	legacy, err := cache.AcquireAccountSlotForEgress(ctx, config.AccountID, 1, "legacy-blocked", candidate.IdentityID)
	require.NoError(t, err)
	require.False(t, legacy)
	require.Equal(t, "pool", cache.rdb.Get(ctx, accountEgressModeKey(config.AccountID)).Val())
	require.Equal(t, service.AccountEgressStatusFull, acquireAccountEgressTest(t, cache, config, "pool-still-open", "", "").Status)

	mode, err := cache.BeginAccountEgressLegacyTransition(ctx, config.AccountID)
	require.NoError(t, err)
	require.Equal(t, "to_legacy", mode)
	require.Equal(t, service.AccountEgressStatusLegacyDraining, acquireAccountEgressTest(t, cache, config, "pool-blocked", "", "").Status)
	releaseAccountEgressTest(t, cache, config, pool)
	require.Equal(t, "legacy", cache.rdb.Get(ctx, accountEgressModeKey(config.AccountID)).Val())
	legacy, err = cache.AcquireAccountSlotForEgress(ctx, config.AccountID, 1, "legacy-allowed", candidate.IdentityID)
	require.NoError(t, err)
	require.True(t, legacy)
}

func TestForcePoolRepairsStaleToLegacyMarkerWithoutLegacyLease(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	first := accountEgressTestCandidate(0, 78, "ip:first")
	second := accountEgressTestCandidate(1, 79, "ip:second")
	config := accountEgressTestConfig(1018, 1, 0, first, second)
	syncAccountEgressTestConfig(t, cache, config)
	ctx := context.Background()

	owner := acquireAccountEgressTest(t, cache, config, "force-pool-owner", "", "")
	require.Equal(t, service.AccountEgressStatusAcquired, owner.Status)
	mode, err := cache.BeginAccountEgressLegacyTransition(ctx, config.AccountID)
	require.NoError(t, err)
	require.Equal(t, "to_legacy", mode)

	// No legacy mirror lease exists: this is the stale marker produced by the
	// old admission script when it merely observed an occupied pool.
	result, err := cache.AcquireAccountEgress(ctx, service.AccountEgressCacheAcquireRequest{
		AccountEgressAcquireRequest: service.AccountEgressAcquireRequest{
			Config:    config,
			LeaseID:   "force-pool-repair",
			ForcePool: true,
		},
		LeaseTTL:  service.AccountEgressLeaseTTL,
		WaiterTTL: 2 * time.Minute,
	})
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressStatusAcquired, result.Status)
	require.Equal(t, second.BindingID, result.BindingID)
	require.Equal(t, "pool", cache.rdb.Get(ctx, accountEgressModeKey(config.AccountID)).Val())

	releaseAccountEgressTest(t, cache, config, result)
	releaseAccountEgressTest(t, cache, config, owner)
}

func TestForcePoolDoesNotBypassActiveLegacyLease(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	candidate := accountEgressTestCandidate(0, 80, "ip:legacy")
	config := accountEgressTestConfig(1019, 1, 0, candidate)
	syncAccountEgressTestConfig(t, cache, config)
	ctx := context.Background()

	// Model a genuine transition fence with matching primary and mirror state.
	// The force flag is intentionally unable to erase this state.
	require.NoError(t, cache.rdb.Set(ctx, accountEgressModeKey(config.AccountID), "to_legacy", 0).Err())
	now := float64(time.Now().Unix())
	require.NoError(t, cache.rdb.ZAdd(ctx, accountSlotKey(config.AccountID), redis.Z{
		Score: now, Member: "legacy-active",
	}).Err())
	require.NoError(t, cache.rdb.ZAdd(ctx, accountEgressLegacyRegularKey(config.AccountID), redis.Z{
		Score: now, Member: "legacy-active",
	}).Err())
	result, err := cache.AcquireAccountEgress(ctx, service.AccountEgressCacheAcquireRequest{
		AccountEgressAcquireRequest: service.AccountEgressAcquireRequest{
			Config:    config,
			LeaseID:   "force-pool-blocked",
			ForcePool: true,
		},
		LeaseTTL:  service.AccountEgressLeaseTTL,
		WaiterTTL: 2 * time.Minute,
	})
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressStatusLegacyDraining, result.Status)
	require.Equal(t, "to_legacy", cache.rdb.Get(ctx, accountEgressModeKey(config.AccountID)).Val())
}

func TestForcePoolFailsClosedWhenLegacyPrimaryAndMirrorDiverge(t *testing.T) {
	tests := []struct {
		name        string
		primaryKey  func(int64) string
		mirrorKey   func(int64) string
		seedPrimary bool
	}{
		{name: "regular primary without mirror", primaryKey: accountSlotKey, mirrorKey: accountEgressLegacyRegularKey, seedPrimary: true},
		{name: "live primary without mirror", primaryKey: liveAccountSlotKey, mirrorKey: accountEgressLegacyLiveKey, seedPrimary: true},
		{name: "regular mirror without primary", primaryKey: accountSlotKey, mirrorKey: accountEgressLegacyRegularKey},
		{name: "live mirror without primary", primaryKey: liveAccountSlotKey, mirrorKey: accountEgressLegacyLiveKey},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cache, _ := newAccountEgressCacheTest(t)
			candidate := accountEgressTestCandidate(0, 81, "ip:legacy")
			config := accountEgressTestConfig(1020, 1, 0, candidate)
			syncAccountEgressTestConfig(t, cache, config)
			ctx := context.Background()

			require.NoError(t, cache.rdb.Set(ctx, accountEgressModeKey(config.AccountID), "to_legacy", 0).Err())
			key := test.mirrorKey(config.AccountID)
			if test.seedPrimary {
				key = test.primaryKey(config.AccountID)
			}
			require.NoError(t, cache.rdb.ZAdd(ctx, key, redis.Z{
				Score: float64(time.Now().Unix()), Member: "legacy-divergent",
			}).Err())

			result, err := cache.AcquireAccountEgress(ctx, service.AccountEgressCacheAcquireRequest{
				AccountEgressAcquireRequest: service.AccountEgressAcquireRequest{
					Config:    config,
					LeaseID:   "force-pool-divergent",
					ForcePool: true,
				},
				LeaseTTL:  service.AccountEgressLeaseTTL,
				WaiterTTL: 2 * time.Minute,
			})
			require.NoError(t, err)
			require.Equal(t, service.AccountEgressStatusConfigStale, result.Status)
			require.Equal(t, "to_legacy", cache.rdb.Get(ctx, accountEgressModeKey(config.AccountID)).Val())
			require.Equal(t, int64(0), cache.rdb.ZCard(ctx, accountEgressTotalKey(config.AccountID)).Val())
		})
	}
}

func TestForcePoolIgnoresExpiredLegacyPrimaryLease(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	candidate := accountEgressTestCandidate(0, 82, "ip:legacy")
	config := accountEgressTestConfig(1021, 1, 0, candidate)
	syncAccountEgressTestConfig(t, cache, config)
	ctx := context.Background()

	require.NoError(t, cache.rdb.Set(ctx, accountEgressModeKey(config.AccountID), "to_legacy", 0).Err())
	require.NoError(t, cache.rdb.ZAdd(ctx, accountSlotKey(config.AccountID), redis.Z{
		Score:  float64(time.Now().Unix() - int64(cache.slotTTLSeconds) - 1),
		Member: "legacy-expired",
	}).Err())

	result, err := cache.AcquireAccountEgress(ctx, service.AccountEgressCacheAcquireRequest{
		AccountEgressAcquireRequest: service.AccountEgressAcquireRequest{
			Config:    config,
			LeaseID:   "force-pool-after-expiry",
			ForcePool: true,
		},
		LeaseTTL:  service.AccountEgressLeaseTTL,
		WaiterTTL: 2 * time.Minute,
	})
	require.NoError(t, err)
	require.Equal(t, service.AccountEgressStatusAcquired, result.Status)
	require.Equal(t, "pool", cache.rdb.Get(ctx, accountEgressModeKey(config.AccountID)).Val())
	require.Equal(t, int64(0), cache.rdb.ZCard(ctx, accountSlotKey(config.AccountID)).Val())
	require.Equal(t, int64(1), cache.rdb.ZCard(ctx, accountEgressTotalKey(config.AccountID)).Val())
	releaseAccountEgressTest(t, cache, config, result)
}

func TestAccountEgressBatchLoadAndConcurrentHardCap(t *testing.T) {
	cache, server := newAccountEgressCacheTest(t)
	candidate := accountEgressTestCandidate(0, 91, "ip:a")
	config := accountEgressTestConfig(1009, 3, 10, candidate)
	syncAccountEgressTestConfig(t, cache, config)

	otherClient := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = otherClient.Close() })
	otherCache := NewConcurrencyCache(otherClient, 15, 120).(*concurrencyCache)
	type outcome struct {
		result service.AccountEgressAcquireResult
		err    error
	}
	outcomes := make(chan outcome, 30)
	var wg sync.WaitGroup
	for i := 0; i < 30; i++ {
		wg.Add(1)
		go func(index int) {
			defer wg.Done()
			selectedCache := cache
			if index%2 == 1 {
				selectedCache = otherCache
			}
			result, err := selectedCache.AcquireAccountEgress(context.Background(), service.AccountEgressCacheAcquireRequest{
				AccountEgressAcquireRequest: service.AccountEgressAcquireRequest{Config: config, LeaseID: "concurrent-" + string(rune('a'+index))},
				LeaseTTL:                    service.AccountEgressLeaseTTL,
				WaiterTTL:                   2 * time.Minute,
			})
			outcomes <- outcome{result: result, err: err}
		}(i)
	}
	wg.Wait()
	close(outcomes)
	acquired := 0
	for outcome := range outcomes {
		require.NoError(t, outcome.err)
		if outcome.result.Status == service.AccountEgressStatusAcquired {
			acquired++
		}
	}
	require.Equal(t, 3, acquired)
	count, err := cache.rdb.ZCard(context.Background(), accountEgressIdentityKey(config.AccountID, candidate.IdentityID)).Result()
	require.NoError(t, err)
	require.Equal(t, int64(3), count)

	loads, err := cache.GetAccountEgressLoadsBatch(context.Background(), []service.AccountEgressPoolConfig{config}, service.AccountEgressLeaseTTL, 2*time.Minute)
	require.NoError(t, err)
	load := loads[config.AccountID]
	require.Equal(t, 3, load.ActiveTotal)
	require.Equal(t, map[string]int{candidate.IdentityID: 3}, load.IdentityLoads)
	require.Equal(t, 3, load.EffectiveCapacity)
	require.Equal(t, 10, load.WaitingCount)
	require.GreaterOrEqual(t, load.LoadRate, 100)
}

func TestAccountEgressBatchLoadUsesOneAtomicSnapshotPerAccount(t *testing.T) {
	cache, server := newAccountEgressCacheTest(t)
	now := time.Unix(1_700_000_000, 0)
	server.SetTime(now)
	first := accountEgressTestConfig(1013, 3, 10,
		accountEgressTestCandidate(0, 111, "ip:a"),
		accountEgressTestCandidate(1, 112, "ip:b"),
	)
	second := accountEgressTestConfig(1014, 3, 10, accountEgressTestCandidate(0, 113, "ip:c"))
	syncAccountEgressTestConfig(t, cache, first)
	syncAccountEgressTestConfig(t, cache, second)

	leaseTTL := service.AccountEgressLeaseTTL
	waiterTTL := 2 * time.Minute
	freshLeaseScore := float64(now.UnixMilli())
	staleLeaseScore := float64(now.UnixMilli() - leaseTTL.Milliseconds() - 1)
	freshWaiterScore := float64(now.UnixMicro())
	staleWaiterScore := float64(now.UnixMicro() - waiterTTL.Microseconds() - 1)
	for _, key := range []string{
		accountEgressIdentityKey(first.AccountID, "ip:a"),
		accountEgressTotalKey(first.AccountID),
	} {
		require.NoError(t, cache.rdb.ZAdd(context.Background(), key,
			redis.Z{Score: freshLeaseScore, Member: "fresh"},
			redis.Z{Score: staleLeaseScore, Member: "stale"},
		).Err())
	}
	require.NoError(t, cache.rdb.ZAdd(context.Background(), accountEgressWaitersKey(first.AccountID),
		redis.Z{Score: freshWaiterScore, Member: "fresh"},
		redis.Z{Score: staleWaiterScore, Member: "stale"},
	).Err())

	hook := &accountEgressCommandHook{}
	cache.rdb.AddHook(hook)
	loads, err := cache.GetAccountEgressLoadsBatch(context.Background(), []service.AccountEgressPoolConfig{first, second}, leaseTTL, waiterTTL)
	require.NoError(t, err)
	require.Equal(t, []string{"eval", "eval"}, hook.Commands(), "each account must be read by one Lua snapshot without separate TIME or ZCARD commands")
	require.Equal(t, 1, loads[first.AccountID].ActiveTotal)
	require.Equal(t, 1, loads[first.AccountID].WaitingCount)
	require.Equal(t, map[string]int{"ip:a": 1, "ip:b": 0}, loads[first.AccountID].IdentityLoads)
	require.Equal(t, map[string]int{"ip:c": 0}, loads[second.AccountID].IdentityLoads)
	require.Equal(t, int64(1), cache.rdb.ZCard(context.Background(), accountEgressIdentityKey(first.AccountID, "ip:a")).Val())
	require.Equal(t, int64(1), cache.rdb.ZCard(context.Background(), accountEgressTotalKey(first.AccountID)).Val())
	require.Equal(t, int64(1), cache.rdb.ZCard(context.Background(), accountEgressWaitersKey(first.AccountID)).Val())
}

func TestAccountEgressThreeIdentitiesProvideNineIndependentSlots(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	first := accountEgressTestCandidate(0, 101, "ip:sys1")
	second := accountEgressTestCandidate(1, 102, "ip:rn67")
	third := accountEgressTestCandidate(2, 103, "ip:rn104")
	config := accountEgressTestConfig(1012, 3, 0, first, second, third)
	syncAccountEgressTestConfig(t, cache, config)

	for index := 0; index < 9; index++ {
		result := acquireAccountEgressTest(t, cache, config, fmt.Sprintf("nine-slots-%d", index), "", "")
		require.Equal(t, service.AccountEgressStatusAcquired, result.Status)
	}
	require.Equal(t, service.AccountEgressStatusFull, acquireAccountEgressTest(t, cache, config, "tenth-slot", "", "").Status)

	loads, err := cache.GetAccountEgressLoadsBatch(context.Background(), []service.AccountEgressPoolConfig{config}, service.AccountEgressLeaseTTL, 2*time.Minute)
	require.NoError(t, err)
	load := loads[config.AccountID]
	require.Equal(t, 9, load.ActiveTotal)
	require.Equal(t, 9, load.EffectiveCapacity)
	require.Equal(t, map[string]int{
		first.IdentityID:  3,
		second.IdentityID: 3,
		third.IdentityID:  3,
	}, load.IdentityLoads)
}

func TestAccountEgressRequestMaskDoesNotMutatePool(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	a := accountEgressTestCandidate(0, 41, "ip:a")
	b := accountEgressTestCandidate(1, 42, "ip:b")
	config := accountEgressTestConfig(3001, 1, 0, a, b)
	syncAccountEgressTestConfig(t, cache, config)
	mask := map[string]bool{a.BindingID: true}
	pick := func(id, required string) service.AccountEgressAcquireResult {
		result, err := cache.AcquireAccountEgress(t.Context(), service.AccountEgressCacheAcquireRequest{
			AccountEgressAcquireRequest: service.AccountEgressAcquireRequest{Config: config, LeaseID: id, RequiredBindingID: required, PreferredBindingID: a.BindingID, ExcludedBindingIDs: mask},
			LeaseTTL:                    service.AccountEgressLeaseTTL, WaiterTTL: time.Minute})
		require.NoError(t, err)
		return result
	}
	require.Equal(t, service.AccountEgressStatusRequiredBindingUnavailable, pick("pinned", a.BindingID).Status)
	result := pick("spare", "")
	require.Equal(t, b.BindingID, result.BindingID)
	releaseAccountEgressTest(t, cache, config, result)
	mask[b.BindingID] = true
	require.Equal(t, service.AccountEgressStatusNoEligibleEgress, pick("none", "").Status)
	require.Equal(t, a.BindingID, acquireAccountEgressTest(t, cache, config, "fresh", "", a.BindingID).BindingID)
}

func TestResponsesRouteCostsPreserveAdmission(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	a := accountEgressTestCandidate(0, 198, "rn104")
	b := accountEgressTestCandidate(1, 11, "rn67")
	c := accountEgressTestCandidate(2, 9, "direct")
	cfg := accountEgressTestConfig(5028, 1, 0, a, b, c)
	syncAccountEgressTestConfig(t, cache, cfg)
	get := func(key, required, preferred string, cost map[int64]int, exclude string) service.AccountEgressAcquireResult {
		r, err := cache.AcquireAccountEgress(t.Context(), service.AccountEgressCacheAcquireRequest{
			AccountEgressAcquireRequest: service.AccountEgressAcquireRequest{Config: cfg, LeaseID: key, RequiredBindingID: required, PreferredBindingID: preferred, RouteCost: cost, ExcludedBindingIDs: map[string]bool{exclude: true}},
			LeaseTTL:                    service.AccountEgressLeaseTTL, WaiterTTL: 2 * time.Minute})
		require.NoError(t, err)
		return r
	}
	cost := map[int64]int{198: 300, 9: 50}
	first := get("first", "", "", cost, "")
	require.Equal(t, b.BindingID, first.BindingID)
	require.Equal(t, 3, first.EffectiveCapacity)
	require.Equal(t, b.BindingID, get("first", "", "", map[int64]int{11: 400}, "").BindingID)
	require.Equal(t, service.AccountEgressStatusFull, get("required-full", b.BindingID, "", cost, "").Status)
	require.Equal(t, c.BindingID, get("spill", "", b.BindingID, cost, "").BindingID)
	require.Equal(t, a.BindingID, get("last", "", "", cost, "").BindingID)
	require.Equal(t, service.AccountEgressStatusFull, get("overflow", "", "", cost, "").Status)
	releaseAccountEgressTest(t, cache, cfg, first)
	require.Equal(t, service.AccountEgressStatusFull, get("excluded", "", "", cost, b.BindingID).Status)
	require.Equal(t, b.BindingID, acquireAccountEgressTest(t, cache, cfg, "old-client", "", "").BindingID)
}

func TestResponsesRouteCostsHonorIdentityAndAffinity(t *testing.T) {
	cache, _ := newAccountEgressCacheTest(t)
	a := accountEgressTestCandidate(0, 198, "same")
	b := accountEgressTestCandidate(1, 11, "same")
	cfg := accountEgressTestConfig(5029, 3, 0, a, b)
	syncAccountEgressTestConfig(t, cache, cfg)
	for i, want := range []string{b.BindingID, a.BindingID, a.BindingID} {
		req := service.AccountEgressAcquireRequest{Config: cfg, LeaseID: strconv.Itoa(i), RouteCost: map[int64]int{198: 400}}
		if i == 1 {
			req.RequiredBindingID = a.BindingID
		}
		if i == 2 {
			req.PreferredBindingID = a.BindingID
		}
		r, err := cache.AcquireAccountEgress(t.Context(), service.AccountEgressCacheAcquireRequest{AccountEgressAcquireRequest: req, LeaseTTL: service.AccountEgressLeaseTTL, WaiterTTL: 2 * time.Minute})
		require.NoError(t, err)
		require.Equal(t, want, r.BindingID)
		require.Equal(t, 3, r.EffectiveCapacity)
	}
	require.Equal(t, service.AccountEgressStatusFull, acquireAccountEgressTest(t, cache, cfg, "full", "", "").Status)
}

func TestResponsesTrialDrain(t *testing.T) {
	a, server := newAccountEgressCacheTest(t)
	other := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = other.Close() })
	b := NewConcurrencyCache(other, 15, 120).(*concurrencyCache)
	base := accountEgressTestCandidate(0, 198, "primary")
	trial := accountEgressTestCandidate(1, 11, "trial")
	cfg := accountEgressTestConfig(5030, 4, 0, base, trial)
	cfg.TrialRouteID = 11
	syncAccountEgressTestConfig(t, a, cfg)
	require.Equal(t, 4, cfg.EffectiveCapacity())
	now := time.Now().Truncate(time.Second)
	server.SetTime(now)
	key := accountEgressRRKey(cfg.AccountID)
	acquire := func(cache *concurrencyCache, id string, allow bool) service.AccountEgressAcquireResult {
		r, err := cache.AcquireAccountEgress(t.Context(), service.AccountEgressCacheAcquireRequest{
			AccountEgressAcquireRequest: service.AccountEgressAcquireRequest{Config: cfg, LeaseID: id, AllowTrial: allow, RouteCost: map[int64]int{198: 300}},
			LeaseTTL:                    service.AccountEgressLeaseTTL, WaiterTTL: time.Minute})
		require.NoError(t, err)
		return r
	}
	check := func(id string, allow bool, want int64) {
		got := acquire(b, id, allow)
		require.Equal(t, want, got.RouteID)
		require.Equal(t, 4, got.EffectiveCapacity)
		releaseAccountEgressTest(t, b, cfg, got)
	}
	check("unapproved", true, 198)
	server.HSet(key, "trial:11:2", strconv.FormatInt(now.Unix()+30, 10))
	check("wrong_revision", true, 198)
	server.HSet(key, "trial:11:1", strconv.FormatInt(now.Unix()+30, 10))
	check("disabled_gateway", false, 198)
	first := acquire(a, "winner", true)
	require.Equal(t, trial.BindingID, first.BindingID)
	check("second_gateway", true, 198)
	server.HDel(key, "trial:11:1")
	require.Equal(t, trial.BindingID, acquire(b, "winner", false).BindingID)
	releaseAccountEgressTest(t, a, cfg, first)
	check("drained", true, 198)
	for _, r := range []service.AccountEgressAcquireResult{
		acquireAccountEgressTest(t, a, cfg, "required", trial.BindingID, ""),
		acquireAccountEgressTest(t, b, cfg, "preferred", "", trial.BindingID),
	} {
		require.Equal(t, trial.BindingID, r.BindingID)
		releaseAccountEgressTest(t, b, cfg, r)
	}
	server.HSet(key, "trial:11:1", strconv.FormatInt(now.Unix()+30, 10))
	check("reopened", true, 11)
	server.SetTime(now.Add(30 * time.Second))
	check("expired", true, 198)
	cfg.Candidates[0].Healthy = false
	cfg.AuthorityRevision++
	cfg.Version++
	syncAccountEgressTestConfig(t, a, cfg)
	require.Equal(t, service.AccountEgressStatusNoEligibleEgress, acquire(a, "no-base", true).Status)
	require.Equal(t, trial.BindingID, acquireAccountEgressTest(t, b, cfg, "drain-only", trial.BindingID, "").BindingID)
}

func TestResponsesTrialParallelCapacity(t *testing.T) {
	a, server := newAccountEgressCacheTest(t)
	client := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	b := NewConcurrencyCache(client, 15, 120).(*concurrencyCache)
	cfg := accountEgressTestConfig(5031, 4, 0, accountEgressTestCandidate(0, 198, "rn"), accountEgressTestCandidate(1, 11, "new"), accountEgressTestCandidate(2, 9, "local"))
	cfg.TrialRouteID = 11
	syncAccountEgressTestConfig(t, a, cfg)
	server.HSet(accountEgressRRKey(cfg.AccountID), "trial:11:1", strconv.FormatInt(time.Now().Unix()+60, 10))
	results := make(chan service.AccountEgressAcquireResult, 32)
	var wg sync.WaitGroup
	for i := range cap(results) {
		wg.Go(func() {
			cache := []*concurrencyCache{a, b}[i%2]
			r, err := cache.AcquireAccountEgress(t.Context(), service.AccountEgressCacheAcquireRequest{
				AccountEgressAcquireRequest: service.AccountEgressAcquireRequest{Config: cfg, LeaseID: strconv.Itoa(i + 1), AllowTrial: true, RouteCost: map[int64]int{198: 200, 9: 200}},
				LeaseTTL:                    service.AccountEgressLeaseTTL, WaiterTTL: time.Minute})
			if err != nil {
				t.Error(err)
				return
			}
			results <- r
		})
	}
	wg.Wait()
	close(results)
	var acquired, pilot int
	for r := range results {
		if r.Status == service.AccountEgressStatusAcquired {
			acquired++
			if r.RouteID == 11 {
				pilot++
			}
		} else {
			require.Equal(t, service.AccountEgressStatusFull, r.Status)
		}
	}
	require.Equal(t, 1, pilot)
	require.Equal(t, 8, acquired)
	invalid := acquireAccountEgressTest(t, a, cfg, "unknown-binding", "gone", "")
	require.Equal(t, service.AccountEgressStatusRequiredBindingUnavailable, invalid.Status)
	snapshot, err := b.GetAccountEgressLoadsBatch(t.Context(), []service.AccountEgressPoolConfig{cfg}, service.AccountEgressLeaseTTL, time.Minute)
	require.NoError(t, err)
	require.Equal(t, 8, snapshot[cfg.AccountID].EffectiveCapacity)
	require.Equal(t, 100, snapshot[cfg.AccountID].LoadRate)
}
