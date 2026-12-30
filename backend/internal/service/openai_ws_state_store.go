package service

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	openAIWSResponseAccountCachePrefix = "openai:response:"
	// Egress bindings use the existing integer session-cache primitive. The
	// stable binding format is accountID:routeID, so the route component can be
	// persisted without exposing proxy credentials or changing GatewayCache.
	openAIWSResponseEgressRouteCachePrefix  = "openai:response:egress-route:"
	openAIWSSessionEgressAccountCachePrefix = "openai:session:egress-account:"
	openAIWSSessionEgressRouteCachePrefix   = "openai:session:egress-route:"
	openAIHTTPResponseOwnerUserPrefix       = "openai:http-response-owner:user:"
	openAIHTTPResponseOwnerKeyPrefix        = "openai:http-response-owner:key:"
	openAIHTTPResponseInvalidCachePrefix    = "openai:http-response-invalid:"
	openAIHTTPResponseInvalidSessionBlocked = int64(1)
	openAIWSStateStoreCleanupInterval       = time.Minute
	openAIWSStateStoreCleanupMaxPerMap      = 512
	openAIWSStateStoreMaxEntriesPerMap      = 65536
	openAIWSStateStoreRedisTimeout          = 3 * time.Second
)

type openAIWSAccountBinding struct {
	accountID int64
	expiresAt time.Time
}

type openAIHTTPResponseOwnerBinding struct {
	userID    int64
	apiKeyID  int64
	expiresAt time.Time
}

type openAIHTTPResponseInvalidBinding struct {
	reason    GatewayFailureReason
	expiresAt time.Time
}

type openAIWSConnBinding struct {
	connID    string
	expiresAt time.Time
}

type openAIWSEgressBinding struct {
	bindingID string
	expiresAt time.Time
}

type openAIWSTurnStateBinding struct {
	revision  string
	accountID int64
	turnState string
	expiresAt time.Time
}

type openAIWSSessionConnBinding struct {
	revision  string
	connID    string
	expiresAt time.Time
}

// openAIWSInvalidEncryptedBinding 记录单个 lineage 键（会话级或账号级）下已被上游
// 判定失效的 encrypted_content 摘要及其独立过期时间。
type openAIWSInvalidEncryptedBinding struct {
	digests   map[string]time.Time
	expiresAt time.Time
}

// openAIWSInvalidEncryptedDigestsPerSession 是单个 lineage 键下摘要集合的存储自保护上限。
// 超出后新增摘要被忽略，仅退化为"该项下次仍触发一次上游拒绝后的常规 recovery"，
// 不影响正确性。
const openAIWSInvalidEncryptedDigestsPerSession = 512

// OpenAIWSStateStore 管理 WSv2 的粘连状态。
// - response_id -> account_id 用于续链路由
// - response_id -> conn_id 用于连接内上下文复用
//
// response_id -> account_id 优先走 GatewayCache（Redis），同时维护本地热缓存。
// response_id -> conn_id 仅在本进程内有效。
type OpenAIWSStateStore interface {
	BindResponseAccount(ctx context.Context, groupID int64, responseID string, accountID int64, ttl time.Duration) error
	GetResponseAccount(ctx context.Context, groupID int64, responseID string) (int64, error)
	DeleteResponseAccount(ctx context.Context, groupID int64, responseID string) error
	BindHTTPResponseOwner(ctx context.Context, groupID int64, responseID string, userID, apiKeyID int64, ttl time.Duration) error
	GetHTTPResponseOwner(ctx context.Context, groupID int64, responseID string) (userID, apiKeyID int64, found bool, err error)

	BindResponseConn(responseID, connID string, ttl time.Duration)
	GetResponseConn(responseID string) (string, bool)
	DeleteResponseConn(responseID string)

	BindSessionTurnState(groupID int64, sessionHash, turnState string, ttl time.Duration)
	GetSessionTurnState(groupID int64, sessionHash string) (string, bool)
	DeleteSessionTurnState(groupID int64, sessionHash string)

	BindSessionConn(groupID int64, sessionHash, connID string, ttl time.Duration)
	GetSessionConn(groupID int64, sessionHash string) (string, bool)
	DeleteSessionConn(groupID int64, sessionHash string)

	// invalid_encrypted_content lineage：按会话记录已被上游拒绝的
	// encrypted_content 摘要，后续 turn 进场时仅剥离命中项，避免同一失效
	// 密文随客户端历史反复触发"整包被拒→剥离→重试/重连"。仅进程内有效。
	MarkSessionInvalidEncryptedContent(groupID int64, sessionHash string, digests []string, ttl time.Duration)
	GetSessionInvalidEncryptedContentDigests(groupID int64, sessionHash string) map[string]struct{}
	// HasAnySessionInvalidEncryptedContent 是热路径快速探测：全局无记录时
	// 调用方可跳过会话哈希计算与摘要匹配。
	HasAnySessionInvalidEncryptedContent() bool
}

// openAIHTTPResponseInvalidStateStore is additive so custom WS state stores do
// not need to implement HTTP continuation invalidation unless they participate
// in session-blocked recovery.
type openAIHTTPResponseInvalidStateStore interface {
	MarkHTTPResponseInvalid(ctx context.Context, groupID int64, responseID string, reason GatewayFailureReason, ttl time.Duration) error
	GetHTTPResponseInvalidReason(ctx context.Context, groupID int64, responseID string) (GatewayFailureReason, bool, error)
}

type defaultOpenAIWSStateStore struct {
	cache       GatewayCache
	routes      OpenAIWSSessionRouteCache
	idleReaders sync.Map // openAIWSIdleReader -> context.CancelFunc, only between completed native turns

	responseToAccountMu  sync.RWMutex
	responseToAccount    map[string]openAIWSAccountBinding
	responseOwnerMu      sync.RWMutex
	responseOwners       map[string]openAIHTTPResponseOwnerBinding
	responseInvalidMu    sync.RWMutex
	responseInvalid      map[string]openAIHTTPResponseInvalidBinding
	responseToConnMu     sync.RWMutex
	responseToConn       map[string]openAIWSConnBinding
	responseToEgressMu   sync.RWMutex
	responseToEgress     map[string]openAIWSEgressBinding
	sessionToTurnStateMu sync.RWMutex
	sessionToTurnState   map[string]openAIWSTurnStateBinding
	sessionToConnMu      sync.RWMutex
	sessionToConn        map[string]openAIWSSessionConnBinding
	sessionToEgressMu    sync.RWMutex
	sessionToEgress      map[string]openAIWSEgressBinding

	sessionInvalidEncryptedMu sync.RWMutex
	sessionInvalidEncrypted   map[string]openAIWSInvalidEncryptedBinding

	lastCleanupUnixNano atomic.Int64
}

// NewOpenAIWSStateStore 创建默认 WS 状态存储。
func NewOpenAIWSStateStore(cache GatewayCache) OpenAIWSStateStore {
	store := &defaultOpenAIWSStateStore{
		cache:                   cache,
		responseToAccount:       make(map[string]openAIWSAccountBinding, 256),
		responseOwners:          make(map[string]openAIHTTPResponseOwnerBinding, 256),
		responseInvalid:         make(map[string]openAIHTTPResponseInvalidBinding, 256),
		responseToConn:          make(map[string]openAIWSConnBinding, 256),
		responseToEgress:        make(map[string]openAIWSEgressBinding, 256),
		sessionToTurnState:      make(map[string]openAIWSTurnStateBinding, 256),
		sessionToConn:           make(map[string]openAIWSSessionConnBinding, 256),
		sessionToEgress:         make(map[string]openAIWSEgressBinding, 256),
		sessionInvalidEncrypted: make(map[string]openAIWSInvalidEncryptedBinding),
	}
	store.lastCleanupUnixNano.Store(time.Now().UnixNano())
	return store
}

func (s *defaultOpenAIWSStateStore) MarkHTTPResponseInvalid(
	ctx context.Context,
	groupID int64,
	responseID string,
	reason GatewayFailureReason,
	ttl time.Duration,
) error {
	id := normalizeOpenAIWSResponseID(responseID)
	if id == "" || reason == "" {
		return nil
	}
	if reason != OpenAISessionBlockedReason {
		return fmt.Errorf("unsupported OpenAI response invalidation reason %q", reason)
	}
	ttl = normalizeOpenAIWSTTL(ttl)
	s.maybeCleanup()

	mapKey := openAIWSResponseAccountMapKey(groupID, id)
	s.responseInvalidMu.Lock()
	ensureBindingCapacity(s.responseInvalid, mapKey, openAIWSStateStoreMaxEntriesPerMap)
	s.responseInvalid[mapKey] = openAIHTTPResponseInvalidBinding{reason: reason, expiresAt: time.Now().Add(ttl)}
	s.responseInvalidMu.Unlock()

	if s.cache == nil {
		return nil
	}
	cacheCtx, cancel := withOpenAIWSStateStoreDetachedRedisTimeout(ctx)
	defer cancel()
	return s.cache.SetSessionAccountID(
		cacheCtx,
		groupID,
		openAIHTTPResponseInvalidCacheKey(id),
		openAIHTTPResponseInvalidSessionBlocked,
		ttl,
	)
}

func (s *defaultOpenAIWSStateStore) GetHTTPResponseInvalidReason(
	ctx context.Context,
	groupID int64,
	responseID string,
) (GatewayFailureReason, bool, error) {
	id := normalizeOpenAIWSResponseID(responseID)
	if id == "" {
		return "", false, nil
	}
	s.maybeCleanup()

	now := time.Now()
	mapKey := openAIWSResponseAccountMapKey(groupID, id)
	s.responseInvalidMu.RLock()
	binding, ok := s.responseInvalid[mapKey]
	s.responseInvalidMu.RUnlock()
	if ok && now.Before(binding.expiresAt) && binding.reason != "" {
		return binding.reason, true, nil
	}

	if s.cache == nil {
		return "", false, nil
	}
	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	marker, err := s.cache.GetSessionAccountID(cacheCtx, groupID, openAIHTTPResponseInvalidCacheKey(id))
	if err != nil {
		if errors.Is(err, ErrStickySessionNotFound) {
			return "", false, nil
		}
		return "", false, err
	}
	if marker != openAIHTTPResponseInvalidSessionBlocked {
		return "", false, fmt.Errorf("unknown OpenAI response invalidation marker %d", marker)
	}

	s.responseInvalidMu.Lock()
	ensureBindingCapacity(s.responseInvalid, mapKey, openAIWSStateStoreMaxEntriesPerMap)
	s.responseInvalid[mapKey] = openAIHTTPResponseInvalidBinding{
		reason: OpenAISessionBlockedReason, expiresAt: now.Add(time.Minute),
	}
	s.responseInvalidMu.Unlock()
	return OpenAISessionBlockedReason, true, nil
}

func (s *defaultOpenAIWSStateStore) BindHTTPResponseOwner(ctx context.Context, groupID int64, responseID string, userID, apiKeyID int64, ttl time.Duration) error {
	id := normalizeOpenAIWSResponseID(responseID)
	if id == "" || userID <= 0 || apiKeyID <= 0 {
		return nil
	}
	ttl = normalizeOpenAIWSTTL(ttl)
	s.maybeCleanup()

	mapKey := openAIWSResponseAccountMapKey(groupID, id)
	s.responseOwnerMu.Lock()
	ensureBindingCapacity(s.responseOwners, mapKey, openAIWSStateStoreMaxEntriesPerMap)
	s.responseOwners[mapKey] = openAIHTTPResponseOwnerBinding{
		userID: userID, apiKeyID: apiKeyID, expiresAt: time.Now().Add(ttl),
	}
	s.responseOwnerMu.Unlock()

	if s.cache == nil {
		return nil
	}
	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	if err := s.cache.SetSessionAccountID(cacheCtx, groupID, openAIHTTPResponseOwnerCacheKey(openAIHTTPResponseOwnerUserPrefix, id), userID, ttl); err != nil {
		return err
	}
	return s.cache.SetSessionAccountID(cacheCtx, groupID, openAIHTTPResponseOwnerCacheKey(openAIHTTPResponseOwnerKeyPrefix, id), apiKeyID, ttl)
}

func (s *defaultOpenAIWSStateStore) GetHTTPResponseOwner(ctx context.Context, groupID int64, responseID string) (int64, int64, bool, error) {
	id := normalizeOpenAIWSResponseID(responseID)
	if id == "" {
		return 0, 0, false, nil
	}
	s.maybeCleanup()

	now := time.Now()
	mapKey := openAIWSResponseAccountMapKey(groupID, id)
	s.responseOwnerMu.RLock()
	if binding, ok := s.responseOwners[mapKey]; ok && now.Before(binding.expiresAt) {
		s.responseOwnerMu.RUnlock()
		return binding.userID, binding.apiKeyID, true, nil
	}
	s.responseOwnerMu.RUnlock()

	if s.cache == nil {
		return 0, 0, false, nil
	}
	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	userID, err := s.cache.GetSessionAccountID(cacheCtx, groupID, openAIHTTPResponseOwnerCacheKey(openAIHTTPResponseOwnerUserPrefix, id))
	if err != nil || userID <= 0 {
		return 0, 0, false, err
	}
	apiKeyID, err := s.cache.GetSessionAccountID(cacheCtx, groupID, openAIHTTPResponseOwnerCacheKey(openAIHTTPResponseOwnerKeyPrefix, id))
	if err != nil || apiKeyID <= 0 {
		return 0, 0, false, err
	}

	s.responseOwnerMu.Lock()
	ensureBindingCapacity(s.responseOwners, mapKey, openAIWSStateStoreMaxEntriesPerMap)
	s.responseOwners[mapKey] = openAIHTTPResponseOwnerBinding{
		userID: userID, apiKeyID: apiKeyID, expiresAt: now.Add(time.Minute),
	}
	s.responseOwnerMu.Unlock()
	return userID, apiKeyID, true, nil
}

func (s *defaultOpenAIWSStateStore) BindResponseAccount(ctx context.Context, groupID int64, responseID string, accountID int64, ttl time.Duration) error {
	id := normalizeOpenAIWSResponseID(responseID)
	if id == "" || accountID <= 0 {
		return nil
	}
	ttl = normalizeOpenAIWSTTL(ttl)
	s.maybeCleanup()

	expiresAt := time.Now().Add(ttl)
	mapKey := openAIWSResponseAccountMapKey(groupID, id)
	s.responseToAccountMu.Lock()
	ensureBindingCapacity(s.responseToAccount, mapKey, openAIWSStateStoreMaxEntriesPerMap)
	s.responseToAccount[mapKey] = openAIWSAccountBinding{accountID: accountID, expiresAt: expiresAt}
	s.responseToAccountMu.Unlock()

	if s.cache == nil {
		return nil
	}
	cacheKey := openAIWSResponseAccountCacheKey(id)
	cacheCtx, cancel := withOpenAIWSStateStoreDetachedRedisTimeout(ctx)
	defer cancel()
	return s.cache.SetSessionAccountID(cacheCtx, groupID, cacheKey, accountID, ttl)
}

func cleanupExpiredHTTPResponseOwnerBindings(bindings map[string]openAIHTTPResponseOwnerBinding, now time.Time, maxScan int) {
	if len(bindings) == 0 || maxScan <= 0 {
		return
	}
	scanned := 0
	for key, binding := range bindings {
		if now.After(binding.expiresAt) {
			delete(bindings, key)
		}
		scanned++
		if scanned >= maxScan {
			break
		}
	}
}

func (s *defaultOpenAIWSStateStore) GetResponseAccount(ctx context.Context, groupID int64, responseID string) (int64, error) {
	id := normalizeOpenAIWSResponseID(responseID)
	if id == "" {
		return 0, nil
	}
	s.maybeCleanup()

	// Keep the original hot-path behavior for callers that intentionally use
	// best-effort continuation: a locally written binding is authoritative for
	// the short response TTL and avoids a Redis round trip. Do not populate the
	// local cache from a remote read here; otherwise a later Redis miss could
	// resurrect a deleted response binding.
	now := time.Now()
	mapKey := openAIWSResponseAccountMapKey(groupID, id)
	s.responseToAccountMu.RLock()
	if binding, ok := s.responseToAccount[mapKey]; ok && now.Before(binding.expiresAt) && binding.accountID > 0 {
		accountID := binding.accountID
		s.responseToAccountMu.RUnlock()
		return accountID, nil
	}
	s.responseToAccountMu.RUnlock()

	if s.cache == nil {
		return 0, nil
	}

	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	accountID, err := s.cache.GetSessionAccountID(cacheCtx, groupID, openAIWSResponseAccountCacheKey(id))
	if err != nil || accountID <= 0 {
		// This interface is deliberately best effort. Hard continuation paths use
		// GetResponseAccountWithError and preserve Redis failures distinctly.
		return 0, nil
	}
	return accountID, nil
}

// GetResponseAccountWithError is the strict continuation read. It preserves
// the distinction between a genuine cache miss and an unavailable cache so a
// previous_response_id request cannot silently move to another account during
// a Redis outage.
func (s *defaultOpenAIWSStateStore) GetResponseAccountWithError(ctx context.Context, groupID int64, responseID string) (int64, bool, error) {
	id := normalizeOpenAIWSResponseID(responseID)
	if id == "" {
		return 0, false, nil
	}
	s.maybeCleanup()

	now := time.Now()
	mapKey := openAIWSResponseAccountMapKey(groupID, id)
	// A strict continuation read must validate the durable marker whenever a
	// shared cache is configured. A local hit can outlive a deletion performed
	// by another instance and would otherwise resurrect a response binding.
	if s.cache == nil {
		s.responseToAccountMu.RLock()
		binding, ok := s.responseToAccount[mapKey]
		s.responseToAccountMu.RUnlock()
		if ok && now.Before(binding.expiresAt) && binding.accountID > 0 {
			return binding.accountID, true, nil
		}
		return 0, false, nil
	}

	cacheKey := openAIWSResponseAccountCacheKey(id)
	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	accountID, err := s.cache.GetSessionAccountID(cacheCtx, groupID, cacheKey)
	if err != nil {
		if errors.Is(err, ErrStickySessionNotFound) {
			s.deleteResponseAccountLocal(groupID, id)
			return 0, false, nil
		}
		s.deleteResponseAccountLocal(groupID, id)
		return 0, false, err
	}
	if accountID <= 0 {
		s.deleteResponseAccountLocal(groupID, id)
		return 0, false, fmt.Errorf("invalid OpenAI response account marker %d", accountID)
	}
	// Do not populate the local cache from a strict remote read. The Redis
	// marker may have a shorter TTL than the fixed local cache window, and a
	// later request must observe its expiry/deletion rather than resurrect it.
	return accountID, true, nil
}

func (s *defaultOpenAIWSStateStore) DeleteResponseAccount(ctx context.Context, groupID int64, responseID string) error {
	id := normalizeOpenAIWSResponseID(responseID)
	if id == "" {
		return nil
	}
	s.responseToAccountMu.Lock()
	delete(s.responseToAccount, openAIWSResponseAccountMapKey(groupID, id))
	s.responseToAccountMu.Unlock()
	// The route binding has the same lifetime as the response owner. Clear the
	// local and Redis route fence together so a later account re-selection cannot
	// accidentally inherit the old egress.
	s.deleteResponseEgressLocal(groupID, id)

	if s.cache == nil {
		return nil
	}
	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	if err := s.cache.DeleteSessionAccountID(cacheCtx, groupID, openAIWSResponseAccountCacheKey(id)); err != nil {
		return err
	}
	return s.cache.DeleteSessionAccountID(cacheCtx, groupID, openAIWSEgressCacheKey(openAIWSResponseEgressRouteCachePrefix, id))
}

// openAIWSEgressStateStore is deliberately separate from OpenAIWSStateStore so
// embedders that supplied the pre-egress interface remain source compatible.
// The default store implements it and all call sites use the helper functions
// below, which safely no-op for older custom stores.
type openAIWSEgressStateStore interface {
	BindResponseEgress(context.Context, int64, string, string, time.Duration) error
	GetResponseEgress(context.Context, int64, string) (string, bool)
	BindSessionEgress(context.Context, int64, string, string, time.Duration) error
	GetSessionEgress(context.Context, int64, string) (string, bool)
	DeleteSessionEgress(context.Context, int64, string) error
}

// openAIWSStrictContinuationStateStore is additive: existing custom state
// stores can keep implementing OpenAIWSStateStore plus the legacy egress
// methods, while the built-in store exposes read errors to hard-fence paths.
type openAIWSStrictContinuationStateStore interface {
	GetResponseAccountWithError(context.Context, int64, string) (int64, bool, error)
	GetResponseEgressWithError(context.Context, int64, string) (string, bool, error)
}

func bindOpenAIWSResponseEgress(store OpenAIWSStateStore, ctx context.Context, groupID int64, responseID, bindingID string, ttl time.Duration) error {
	if typed, ok := store.(openAIWSEgressStateStore); ok {
		return typed.BindResponseEgress(ctx, groupID, responseID, bindingID, ttl)
	}
	return nil
}

func bindOpenAIWSResponseRoutingPair(
	store OpenAIWSStateStore,
	ctx context.Context,
	groupID int64,
	responseID string,
	accountID int64,
	bindingID string,
	ttl time.Duration,
) error {
	if store == nil {
		return nil
	}
	bindingID = strings.TrimSpace(bindingID)
	if bindingID != "" {
		boundAccountID, _, ok := parseStableAccountEgressBindingID(bindingID)
		if !ok || boundAccountID != accountID {
			err := fmt.Errorf(
				"%w: response egress binding %q does not match account %d",
				ErrAccountEgressConfigStale,
				bindingID,
				accountID,
			)
			logOpenAIWSBindResponseEgressWarn(groupID, accountID, responseID, bindingID, err)
			return err
		}
	}
	accountBindErr := store.BindResponseAccount(ctx, groupID, responseID, accountID, ttl)
	if accountBindErr != nil {
		err := fmt.Errorf("bind response account: %w", accountBindErr)
		// Marker writes are monotonic fences. BindResponseAccount may have
		// committed locally or remotely before reporting an error, and callers
		// deliberately treat persistence as best effort. Deleting here could turn
		// an uncertain but fail-closed state into an unfenced continuation.
		logOpenAIWSBindResponseAccountWarn(groupID, accountID, responseID, err)
		return err
	}

	if bindingID == "" {
		return nil
	}
	if egressBindErr := bindOpenAIWSResponseEgress(store, ctx, groupID, responseID, bindingID, ttl); egressBindErr != nil {
		err := fmt.Errorf("bind response egress: %w", egressBindErr)
		// Keep the successfully written account marker, plus any old or partially
		// committed route marker. Strict readers validate both halves and fail
		// closed; deleting either half can erase a previously valid hard fence.
		logOpenAIWSBindResponseEgressWarn(groupID, accountID, responseID, bindingID, err)
		return err
	}
	return nil
}

func getOpenAIWSResponseEgress(store OpenAIWSStateStore, ctx context.Context, groupID int64, responseID string) (string, bool) {
	if typed, ok := store.(openAIWSEgressStateStore); ok {
		return typed.GetResponseEgress(ctx, groupID, responseID)
	}
	return "", false
}

func getOpenAIWSResponseEgressWithError(
	store OpenAIWSStateStore,
	ctx context.Context,
	groupID int64,
	responseID string,
) (string, bool, error) {
	if typed, ok := store.(openAIWSStrictContinuationStateStore); ok {
		return typed.GetResponseEgressWithError(ctx, groupID, responseID)
	}
	bindingID, found := getOpenAIWSResponseEgress(store, ctx, groupID, responseID)
	return bindingID, found, nil
}

func getOpenAIWSResponseAccountWithError(
	store OpenAIWSStateStore,
	ctx context.Context,
	groupID int64,
	responseID string,
) (int64, bool, error) {
	if typed, ok := store.(openAIWSStrictContinuationStateStore); ok {
		return typed.GetResponseAccountWithError(ctx, groupID, responseID)
	}
	accountID, err := store.GetResponseAccount(ctx, groupID, responseID)
	if err != nil {
		return 0, false, err
	}
	return accountID, accountID > 0, nil
}

func bindOpenAIWSSessionEgress(store OpenAIWSStateStore, ctx context.Context, groupID int64, sessionHash, bindingID string, ttl time.Duration) error {
	if typed, ok := store.(openAIWSEgressStateStore); ok {
		return typed.BindSessionEgress(ctx, groupID, sessionHash, bindingID, ttl)
	}
	return nil
}

func getOpenAIWSSessionEgress(store OpenAIWSStateStore, ctx context.Context, groupID int64, sessionHash string) (string, bool) {
	if typed, ok := store.(openAIWSEgressStateStore); ok {
		return typed.GetSessionEgress(ctx, groupID, sessionHash)
	}
	return "", false
}

func (s *defaultOpenAIWSStateStore) BindResponseEgress(
	ctx context.Context,
	groupID int64,
	responseID string,
	bindingID string,
	ttl time.Duration,
) error {
	id := normalizeOpenAIWSResponseID(responseID)
	bindingID = strings.TrimSpace(bindingID)
	if id == "" || bindingID == "" {
		return nil
	}
	ttl = normalizeOpenAIWSTTL(ttl)
	s.maybeCleanup()
	mapKey := openAIWSResponseAccountMapKey(groupID, id)
	s.responseToEgressMu.Lock()
	ensureBindingCapacity(s.responseToEgress, mapKey, openAIWSStateStoreMaxEntriesPerMap)
	s.responseToEgress[mapKey] = openAIWSEgressBinding{bindingID: bindingID, expiresAt: time.Now().Add(ttl)}
	s.responseToEgressMu.Unlock()

	if s.cache == nil {
		return nil
	}
	_, routeID, ok := parseStableAccountEgressBindingID(bindingID)
	if !ok {
		// Non-stable IDs are valid for in-process test/custom stores, but cannot
		// be represented by the legacy integer Redis primitive.
		return nil
	}
	cacheCtx, cancel := withOpenAIWSStateStoreDetachedRedisTimeout(ctx)
	defer cancel()
	return s.cache.SetSessionAccountID(cacheCtx, groupID, openAIWSEgressCacheKey(openAIWSResponseEgressRouteCachePrefix, id), routeID, ttl)
}

func (s *defaultOpenAIWSStateStore) GetResponseEgress(ctx context.Context, groupID int64, responseID string) (string, bool) {
	id := normalizeOpenAIWSResponseID(responseID)
	if id == "" {
		return "", false
	}
	s.maybeCleanup()
	now := time.Now()
	mapKey := openAIWSResponseAccountMapKey(groupID, id)
	s.responseToEgressMu.RLock()
	binding, ok := s.responseToEgress[mapKey]
	s.responseToEgressMu.RUnlock()
	if ok && now.Before(binding.expiresAt) && strings.TrimSpace(binding.bindingID) != "" {
		return binding.bindingID, true
	}
	if s.cache == nil {
		return "", false
	}
	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	routeID, err := s.cache.GetSessionAccountID(cacheCtx, groupID, openAIWSEgressCacheKey(openAIWSResponseEgressRouteCachePrefix, id))
	if err != nil || routeID <= 0 {
		return "", false
	}
	accountID, err := s.cache.GetSessionAccountID(cacheCtx, groupID, openAIWSResponseAccountCacheKey(id))
	if err != nil || accountID <= 0 {
		return "", false
	}
	return StableAccountEgressBindingID(accountID, routeID), true
}

// GetResponseEgressWithError is the strict route-fence read. A missing marker
// is a normal miss; a Redis failure is returned so callers cannot interpret an
// unavailable fence as permission to move a continuation.
func (s *defaultOpenAIWSStateStore) GetResponseEgressWithError(ctx context.Context, groupID int64, responseID string) (string, bool, error) {
	id := normalizeOpenAIWSResponseID(responseID)
	if id == "" {
		return "", false, nil
	}
	s.maybeCleanup()
	now := time.Now()
	mapKey := openAIWSResponseAccountMapKey(groupID, id)
	// As with the account marker, strict continuation reads must not trust a
	// local route cache while a shared cache is available: another gateway
	// instance may have deleted either half of the durable fence.
	if s.cache == nil {
		s.responseToEgressMu.RLock()
		binding, ok := s.responseToEgress[mapKey]
		s.responseToEgressMu.RUnlock()
		if ok && now.Before(binding.expiresAt) && strings.TrimSpace(binding.bindingID) != "" {
			return binding.bindingID, true, nil
		}
		return "", false, nil
	}
	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	routeID, err := s.cache.GetSessionAccountID(cacheCtx, groupID, openAIWSEgressCacheKey(openAIWSResponseEgressRouteCachePrefix, id))
	if err != nil {
		if errors.Is(err, ErrStickySessionNotFound) {
			s.deleteResponseEgressLocal(groupID, id)
			return "", false, nil
		}
		s.deleteResponseEgressLocal(groupID, id)
		return "", false, err
	}
	if routeID <= 0 {
		s.deleteResponseEgressLocal(groupID, id)
		return "", false, fmt.Errorf("invalid OpenAI response egress route marker %d", routeID)
	}
	accountID, err := s.cache.GetSessionAccountID(cacheCtx, groupID, openAIWSResponseAccountCacheKey(id))
	if err != nil {
		if errors.Is(err, ErrStickySessionNotFound) {
			s.deleteResponseEgressLocal(groupID, id)
			s.deleteResponseAccountLocal(groupID, id)
			return "", false, fmt.Errorf("%w: response %s egress marker has no account marker", ErrAccountEgressConfigStale, id)
		}
		s.deleteResponseEgressLocal(groupID, id)
		return "", false, err
	}
	if accountID <= 0 {
		s.deleteResponseEgressLocal(groupID, id)
		s.deleteResponseAccountLocal(groupID, id)
		return "", false, fmt.Errorf("invalid OpenAI response account marker %d", accountID)
	}
	bindingID := StableAccountEgressBindingID(accountID, routeID)
	// Keep strict reads remote-authoritative. In particular, never cache this
	// reconstruction for a fixed minute because the actual Redis TTL may be
	// shorter and another instance may delete the response meanwhile.
	return bindingID, true, nil
}

func (s *defaultOpenAIWSStateStore) deleteResponseEgressLocal(groupID int64, responseID string) {
	id := normalizeOpenAIWSResponseID(responseID)
	if id == "" {
		return
	}
	mapKey := openAIWSResponseAccountMapKey(groupID, id)
	s.responseToEgressMu.Lock()
	delete(s.responseToEgress, mapKey)
	s.responseToEgressMu.Unlock()
}

func (s *defaultOpenAIWSStateStore) deleteResponseAccountLocal(groupID int64, responseID string) {
	id := normalizeOpenAIWSResponseID(responseID)
	if id == "" {
		return
	}
	mapKey := openAIWSResponseAccountMapKey(groupID, id)
	s.responseToAccountMu.Lock()
	delete(s.responseToAccount, mapKey)
	s.responseToAccountMu.Unlock()
}

func (s *defaultOpenAIWSStateStore) BindResponseConn(responseID, connID string, ttl time.Duration) {
	id := normalizeOpenAIWSResponseID(responseID)
	conn := strings.TrimSpace(connID)
	if id == "" || conn == "" {
		return
	}
	ttl = normalizeOpenAIWSTTL(ttl)
	s.maybeCleanup()

	s.responseToConnMu.Lock()
	ensureBindingCapacity(s.responseToConn, id, openAIWSStateStoreMaxEntriesPerMap)
	s.responseToConn[id] = openAIWSConnBinding{
		connID:    conn,
		expiresAt: time.Now().Add(ttl),
	}
	s.responseToConnMu.Unlock()
}

func (s *defaultOpenAIWSStateStore) GetResponseConn(responseID string) (string, bool) {
	id := normalizeOpenAIWSResponseID(responseID)
	if id == "" {
		return "", false
	}
	s.maybeCleanup()

	now := time.Now()
	s.responseToConnMu.RLock()
	binding, ok := s.responseToConn[id]
	s.responseToConnMu.RUnlock()
	if !ok || now.After(binding.expiresAt) || strings.TrimSpace(binding.connID) == "" {
		return "", false
	}
	return binding.connID, true
}

func (s *defaultOpenAIWSStateStore) DeleteResponseConn(responseID string) {
	id := normalizeOpenAIWSResponseID(responseID)
	if id == "" {
		return
	}
	s.responseToConnMu.Lock()
	delete(s.responseToConn, id)
	s.responseToConnMu.Unlock()
}

func bindOpenAIWSTurnStateForAccount(store OpenAIWSStateStore, groupID int64, sessionHash, turnState string, ttl time.Duration, accountID int64) {
	if owned, ok := store.(*defaultOpenAIWSStateStore); ok {
		owned.bindSessionTurnState(groupID, sessionHash, turnState, ttl, accountID)
		return
	}
	store.BindSessionTurnState(groupID, sessionHash, turnState, ttl)
}

func (s *defaultOpenAIWSStateStore) BindSessionTurnState(groupID int64, sessionHash, turnState string, ttl time.Duration) {
	s.bindSessionTurnState(groupID, sessionHash, turnState, ttl, 0)
}

func (s *defaultOpenAIWSStateStore) bindSessionTurnState(groupID int64, sessionHash, turnState string, ttl time.Duration, accountID int64) {
	key := openAIWSSessionTurnStateKey(groupID, sessionHash)
	state := strings.TrimSpace(turnState)
	if key == "" || state == "" {
		return
	}
	ttl = normalizeOpenAIWSTTL(ttl)
	s.maybeCleanup()

	s.sessionToTurnStateMu.Lock()
	ensureBindingCapacity(s.sessionToTurnState, key, openAIWSStateStoreMaxEntriesPerMap)
	s.sessionToTurnState[key] = openAIWSTurnStateBinding{
		accountID: accountID,
		turnState: state,
		expiresAt: time.Now().Add(ttl),
	}
	s.sessionToTurnStateMu.Unlock()
}

func (s *defaultOpenAIWSStateStore) GetSessionTurnState(groupID int64, sessionHash string) (string, bool) {
	key := openAIWSSessionTurnStateKey(groupID, sessionHash)
	if key == "" {
		return "", false
	}
	s.maybeCleanup()

	now := time.Now()
	s.sessionToTurnStateMu.RLock()
	binding, ok := s.sessionToTurnState[key]
	s.sessionToTurnStateMu.RUnlock()
	if !ok || now.After(binding.expiresAt) || strings.TrimSpace(binding.turnState) == "" {
		return "", false
	}
	return binding.turnState, true
}

func (s *defaultOpenAIWSStateStore) DeleteSessionTurnState(groupID int64, sessionHash string) {
	key := openAIWSSessionTurnStateKey(groupID, sessionHash)
	if key == "" {
		return
	}
	s.sessionToTurnStateMu.Lock()
	delete(s.sessionToTurnState, key)
	s.sessionToTurnStateMu.Unlock()
}

func (s *defaultOpenAIWSStateStore) BindSessionConn(groupID int64, sessionHash, connID string, ttl time.Duration) {
	key := openAIWSSessionTurnStateKey(groupID, sessionHash)
	conn := strings.TrimSpace(connID)
	if key == "" || conn == "" {
		return
	}
	ttl = normalizeOpenAIWSTTL(ttl)
	s.maybeCleanup()

	s.sessionToConnMu.Lock()
	ensureBindingCapacity(s.sessionToConn, key, openAIWSStateStoreMaxEntriesPerMap)
	s.sessionToConn[key] = openAIWSSessionConnBinding{
		connID:    conn,
		expiresAt: time.Now().Add(ttl),
	}
	s.sessionToConnMu.Unlock()
}

func (s *defaultOpenAIWSStateStore) GetSessionConn(groupID int64, sessionHash string) (string, bool) {
	key := openAIWSSessionTurnStateKey(groupID, sessionHash)
	if key == "" {
		return "", false
	}
	s.maybeCleanup()

	now := time.Now()
	s.sessionToConnMu.RLock()
	binding, ok := s.sessionToConn[key]
	s.sessionToConnMu.RUnlock()
	if !ok || now.After(binding.expiresAt) || strings.TrimSpace(binding.connID) == "" {
		return "", false
	}
	return binding.connID, true
}

func (s *defaultOpenAIWSStateStore) DeleteSessionConn(groupID int64, sessionHash string) {
	key := openAIWSSessionTurnStateKey(groupID, sessionHash)
	if key == "" {
		return
	}
	s.sessionToConnMu.Lock()
	delete(s.sessionToConn, key)
	s.sessionToConnMu.Unlock()
}

func (s *defaultOpenAIWSStateStore) MarkSessionInvalidEncryptedContent(groupID int64, sessionHash string, digests []string, ttl time.Duration) {
	key := openAIWSSessionTurnStateKey(groupID, sessionHash)
	if key == "" || len(digests) == 0 {
		return
	}
	validDigests := make([]string, 0, len(digests))
	for _, digest := range digests {
		if digest = strings.TrimSpace(digest); digest != "" {
			validDigests = append(validDigests, digest)
		}
	}
	if len(validDigests) == 0 {
		return
	}
	ttl = normalizeOpenAIWSTTL(ttl)
	s.maybeCleanup()

	now := time.Now()
	digestExpiry := now.Add(ttl)
	overflowed := 0
	updated := false
	prunedExpired := false
	s.sessionInvalidEncryptedMu.Lock()
	ensureBindingCapacity(s.sessionInvalidEncrypted, key, openAIWSStateStoreMaxEntriesPerMap)
	binding, ok := s.sessionInvalidEncrypted[key]
	if !ok || now.After(binding.expiresAt) || binding.digests == nil {
		binding = openAIWSInvalidEncryptedBinding{digests: make(map[string]time.Time, len(validDigests))}
		prunedExpired = true
	}
	for _, digest := range validDigests {
		if _, exists := binding.digests[digest]; exists {
			binding.digests[digest] = digestExpiry
			updated = true
			continue
		}
		if len(binding.digests) >= openAIWSInvalidEncryptedDigestsPerSession && !prunedExpired {
			for existing, exp := range binding.digests {
				if now.After(exp) {
					delete(binding.digests, existing)
				}
			}
			prunedExpired = true
		}
		if len(binding.digests) >= openAIWSInvalidEncryptedDigestsPerSession {
			overflowed++
			continue
		}
		binding.digests[digest] = digestExpiry
		updated = true
	}
	if updated && digestExpiry.After(binding.expiresAt) {
		binding.expiresAt = digestExpiry
	}
	s.sessionInvalidEncrypted[key] = binding
	s.sessionInvalidEncryptedMu.Unlock()

	// HasAny/Get 在每个 OpenAI 请求热路径上抢同一把锁，日志 IO 必须在锁外。
	if overflowed > 0 {
		logOpenAIWSModeInfo(
			"invalid_encrypted_lineage_capacity_overflow dropped_digests=%d capacity=%d",
			overflowed,
			openAIWSInvalidEncryptedDigestsPerSession,
		)
	}
}

func (s *defaultOpenAIWSStateStore) GetSessionInvalidEncryptedContentDigests(groupID int64, sessionHash string) map[string]struct{} {
	key := openAIWSSessionTurnStateKey(groupID, sessionHash)
	if key == "" {
		return nil
	}
	s.maybeCleanup()
	now := time.Now()
	s.sessionInvalidEncryptedMu.RLock()
	defer s.sessionInvalidEncryptedMu.RUnlock()
	binding, ok := s.sessionInvalidEncrypted[key]
	if !ok || now.After(binding.expiresAt) || len(binding.digests) == 0 {
		return nil
	}
	digests := make(map[string]struct{}, len(binding.digests))
	for digest, exp := range binding.digests {
		if !now.After(exp) {
			digests[digest] = struct{}{}
		}
	}
	if len(digests) == 0 {
		return nil
	}
	return digests
}

func (s *defaultOpenAIWSStateStore) HasAnySessionInvalidEncryptedContent() bool {
	s.sessionInvalidEncryptedMu.RLock()
	defer s.sessionInvalidEncryptedMu.RUnlock()
	return len(s.sessionInvalidEncrypted) > 0
}

func (s *defaultOpenAIWSStateStore) BindSessionEgress(
	ctx context.Context,
	groupID int64,
	sessionHash string,
	bindingID string,
	ttl time.Duration,
) error {
	key := openAIWSSessionTurnStateKey(groupID, sessionHash)
	bindingID = strings.TrimSpace(bindingID)
	if key == "" || bindingID == "" {
		return nil
	}
	ttl = normalizeOpenAIWSTTL(ttl)
	if s.routes != nil {
		return s.updateSharedSessionRoute(context.WithoutCancel(ctx), groupID, sessionHash, bindingID, 0, ttl)
	}
	s.maybeCleanup()
	s.sessionToEgressMu.Lock()
	ensureBindingCapacity(s.sessionToEgress, key, openAIWSStateStoreMaxEntriesPerMap)
	s.sessionToEgress[key] = openAIWSEgressBinding{bindingID: bindingID, expiresAt: time.Now().Add(ttl)}
	s.sessionToEgressMu.Unlock()

	if s.cache == nil {
		return nil
	}
	accountID, routeID, ok := parseStableAccountEgressBindingID(bindingID)
	if !ok {
		return nil
	}
	cacheCtx, cancel := withOpenAIWSStateStoreDetachedRedisTimeout(ctx)
	defer cancel()
	if err := s.cache.SetSessionAccountID(cacheCtx, groupID, openAIWSEgressCacheKey(openAIWSSessionEgressAccountCachePrefix, sessionHash), accountID, ttl); err != nil {
		return err
	}
	return s.cache.SetSessionAccountID(cacheCtx, groupID, openAIWSEgressCacheKey(openAIWSSessionEgressRouteCachePrefix, sessionHash), routeID, ttl)
}

func (s *defaultOpenAIWSStateStore) GetSessionEgress(ctx context.Context, groupID int64, sessionHash string) (string, bool) {
	key := openAIWSSessionTurnStateKey(groupID, sessionHash)
	if key == "" {
		return "", false
	}
	if s.routes != nil {
		cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
		defer cancel()
		route, err := s.routes.ReadOpenAIWSSessionRoute(cacheCtx, groupID, openAIWSRouteKeys(sessionHash))
		return route.bindingID(), err == nil && route.bindingID() != ""
	}
	s.maybeCleanup()
	now := time.Now()
	s.sessionToEgressMu.RLock()
	binding, ok := s.sessionToEgress[key]
	s.sessionToEgressMu.RUnlock()
	if ok && now.Before(binding.expiresAt) && strings.TrimSpace(binding.bindingID) != "" {
		return binding.bindingID, true
	}
	if s.cache == nil {
		return "", false
	}
	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	accountID, err := s.cache.GetSessionAccountID(cacheCtx, groupID, openAIWSEgressCacheKey(openAIWSSessionEgressAccountCachePrefix, sessionHash))
	if err != nil || accountID <= 0 {
		return "", false
	}
	routeID, err := s.cache.GetSessionAccountID(cacheCtx, groupID, openAIWSEgressCacheKey(openAIWSSessionEgressRouteCachePrefix, sessionHash))
	if err != nil || routeID <= 0 {
		return "", false
	}
	bindingID := StableAccountEgressBindingID(accountID, routeID)
	s.sessionToEgressMu.Lock()
	ensureBindingCapacity(s.sessionToEgress, key, openAIWSStateStoreMaxEntriesPerMap)
	s.sessionToEgress[key] = openAIWSEgressBinding{bindingID: bindingID, expiresAt: now.Add(time.Minute)}
	s.sessionToEgressMu.Unlock()
	return bindingID, true
}

// The other account may have rebound the same session while the rejected request was in flight.
func (s *defaultOpenAIWSStateStore) clearSessionRoutingForAccount(ctx context.Context, groupID int64, sessionHash string, accountID int64) error {
	key := openAIWSSessionTurnStateKey(groupID, sessionHash)
	s.sessionToTurnStateMu.Lock()
	turn := s.sessionToTurnState[key]
	if turn.accountID == accountID || (turn.accountID == 0 && s.cache == nil) {
		delete(s.sessionToTurnState, key)
	}
	s.sessionToTurnStateMu.Unlock()
	s.sessionToEgressMu.Lock()
	owner, _, _ := parseStableAccountEgressBindingID(s.sessionToEgress[key].bindingID)
	if owner == accountID {
		delete(s.sessionToEgress, key)
	}
	s.sessionToEgressMu.Unlock()
	if s.cache == nil {
		return nil
	}
	if s.routes != nil {
		return s.updateSharedSessionRoute(ctx, groupID, sessionHash, "", accountID, time.Minute)
	}
	cache, ok := s.cache.(GatewaySessionBindingCompareDeleter)
	if !ok {
		return errors.New("conditional session egress cleanup is unavailable")
	}
	// The route hint is readable only with its owner. Its TTL handles expiry and
	// the next bind replaces it. Deleting it separately could erase a newer route.
	_, err := cache.CompareAndDeleteSessionAccountID(ctx, groupID, openAIWSEgressCacheKey(openAIWSSessionEgressAccountCachePrefix, sessionHash), accountID)
	return err
}

func (s *defaultOpenAIWSStateStore) DeleteSessionEgress(ctx context.Context, groupID int64, sessionHash string) error {
	key := openAIWSSessionTurnStateKey(groupID, sessionHash)
	if key == "" {
		return nil
	}
	s.sessionToEgressMu.Lock()
	delete(s.sessionToEgress, key)
	s.sessionToEgressMu.Unlock()
	if s.cache == nil {
		return nil
	}
	if s.routes != nil {
		return s.updateSharedSessionRoute(ctx, groupID, sessionHash, "", 0, time.Minute)
	}
	cacheCtx, cancel := withOpenAIWSStateStoreRedisTimeout(ctx)
	defer cancel()
	if err := s.cache.DeleteSessionAccountID(cacheCtx, groupID, openAIWSEgressCacheKey(openAIWSSessionEgressAccountCachePrefix, sessionHash)); err != nil {
		return err
	}
	return s.cache.DeleteSessionAccountID(cacheCtx, groupID, openAIWSEgressCacheKey(openAIWSSessionEgressRouteCachePrefix, sessionHash))
}

func (s *defaultOpenAIWSStateStore) maybeCleanup() {
	if s == nil {
		return
	}
	now := time.Now()
	last := time.Unix(0, s.lastCleanupUnixNano.Load())
	if now.Sub(last) < openAIWSStateStoreCleanupInterval {
		return
	}
	if !s.lastCleanupUnixNano.CompareAndSwap(last.UnixNano(), now.UnixNano()) {
		return
	}

	// 增量限额清理，避免高规模下一次性全量扫描导致长时间阻塞。
	s.responseToAccountMu.Lock()
	cleanupExpiredAccountBindings(s.responseToAccount, now, openAIWSStateStoreCleanupMaxPerMap)
	s.responseToAccountMu.Unlock()

	s.responseOwnerMu.Lock()
	cleanupExpiredHTTPResponseOwnerBindings(s.responseOwners, now, openAIWSStateStoreCleanupMaxPerMap)
	s.responseOwnerMu.Unlock()

	s.responseInvalidMu.Lock()
	cleanupExpiredHTTPResponseInvalidBindings(s.responseInvalid, now, openAIWSStateStoreCleanupMaxPerMap)
	s.responseInvalidMu.Unlock()

	s.responseToConnMu.Lock()
	cleanupExpiredConnBindings(s.responseToConn, now, openAIWSStateStoreCleanupMaxPerMap)
	s.responseToConnMu.Unlock()

	s.responseToEgressMu.Lock()
	cleanupExpiredEgressBindings(s.responseToEgress, now, openAIWSStateStoreCleanupMaxPerMap)
	s.responseToEgressMu.Unlock()

	s.sessionToTurnStateMu.Lock()
	cleanupExpiredTurnStateBindings(s.sessionToTurnState, now, openAIWSStateStoreCleanupMaxPerMap)
	s.sessionToTurnStateMu.Unlock()

	s.sessionToConnMu.Lock()
	cleanupExpiredSessionConnBindings(s.sessionToConn, now, openAIWSStateStoreCleanupMaxPerMap)
	s.sessionToConnMu.Unlock()

	s.sessionInvalidEncryptedMu.Lock()
	cleanupExpiredInvalidEncryptedBindings(s.sessionInvalidEncrypted, now, openAIWSStateStoreCleanupMaxPerMap)
	s.sessionInvalidEncryptedMu.Unlock()
	s.sessionToEgressMu.Lock()
	cleanupExpiredEgressBindings(s.sessionToEgress, now, openAIWSStateStoreCleanupMaxPerMap)
	s.sessionToEgressMu.Unlock()
}

func cleanupExpiredInvalidEncryptedBindings(bindings map[string]openAIWSInvalidEncryptedBinding, now time.Time, maxScan int) {
	if len(bindings) == 0 || maxScan <= 0 {
		return
	}
	scanned := 0
	for key, binding := range bindings {
		if now.After(binding.expiresAt) {
			delete(bindings, key)
		} else {
			for digest, exp := range binding.digests {
				if now.After(exp) {
					delete(binding.digests, digest)
				}
			}
			if len(binding.digests) == 0 {
				delete(bindings, key)
			}
		}
		scanned++
		if scanned >= maxScan {
			break
		}
	}
}

func cleanupExpiredHTTPResponseInvalidBindings(bindings map[string]openAIHTTPResponseInvalidBinding, now time.Time, maxScan int) {
	if len(bindings) == 0 || maxScan <= 0 {
		return
	}
	scanned := 0
	for key, binding := range bindings {
		if now.After(binding.expiresAt) {
			delete(bindings, key)
		}
		scanned++
		if scanned >= maxScan {
			break
		}
	}
}

func cleanupExpiredAccountBindings(bindings map[string]openAIWSAccountBinding, now time.Time, maxScan int) {
	if len(bindings) == 0 || maxScan <= 0 {
		return
	}
	scanned := 0
	for key, binding := range bindings {
		if now.After(binding.expiresAt) {
			delete(bindings, key)
		}
		scanned++
		if scanned >= maxScan {
			break
		}
	}
}

func cleanupExpiredConnBindings(bindings map[string]openAIWSConnBinding, now time.Time, maxScan int) {
	if len(bindings) == 0 || maxScan <= 0 {
		return
	}
	scanned := 0
	for key, binding := range bindings {
		if now.After(binding.expiresAt) {
			delete(bindings, key)
		}
		scanned++
		if scanned >= maxScan {
			break
		}
	}
}

func cleanupExpiredTurnStateBindings(bindings map[string]openAIWSTurnStateBinding, now time.Time, maxScan int) {
	if len(bindings) == 0 || maxScan <= 0 {
		return
	}
	scanned := 0
	for key, binding := range bindings {
		if now.After(binding.expiresAt) {
			delete(bindings, key)
		}
		scanned++
		if scanned >= maxScan {
			break
		}
	}
}

func cleanupExpiredSessionConnBindings(bindings map[string]openAIWSSessionConnBinding, now time.Time, maxScan int) {
	if len(bindings) == 0 || maxScan <= 0 {
		return
	}
	scanned := 0
	for key, binding := range bindings {
		if now.After(binding.expiresAt) {
			delete(bindings, key)
		}
		scanned++
		if scanned >= maxScan {
			break
		}
	}
}

func cleanupExpiredEgressBindings(bindings map[string]openAIWSEgressBinding, now time.Time, maxScan int) {
	if len(bindings) == 0 || maxScan <= 0 {
		return
	}
	scanned := 0
	for key, binding := range bindings {
		if now.After(binding.expiresAt) {
			delete(bindings, key)
		}
		scanned++
		if scanned >= maxScan {
			break
		}
	}
}

func ensureBindingCapacity[T any](bindings map[string]T, incomingKey string, maxEntries int) {
	if len(bindings) < maxEntries || maxEntries <= 0 {
		return
	}
	if _, exists := bindings[incomingKey]; exists {
		return
	}
	// 固定上限保护：淘汰任意一项，优先保证内存有界。
	for key := range bindings {
		delete(bindings, key)
		return
	}
}

func normalizeOpenAIWSResponseID(responseID string) string {
	return strings.TrimSpace(responseID)
}

func openAIWSEgressCacheKey(prefix, value string) string {
	sum := sha256.Sum256([]byte(strings.TrimSpace(value)))
	return prefix + hex.EncodeToString(sum[:])
}

func parseStableAccountEgressBindingID(bindingID string) (accountID, routeID int64, ok bool) {
	parts := strings.Split(strings.TrimSpace(bindingID), ":")
	if len(parts) != 2 {
		return 0, 0, false
	}
	accountID, err := strconv.ParseInt(strings.TrimSpace(parts[0]), 10, 64)
	if err != nil || accountID <= 0 {
		return 0, 0, false
	}
	routeID, err = strconv.ParseInt(strings.TrimSpace(parts[1]), 10, 64)
	if err != nil || routeID <= 0 {
		return 0, 0, false
	}
	return accountID, routeID, true
}

func openAIWSResponseAccountCacheKey(responseID string) string {
	sum := sha256.Sum256([]byte(responseID))
	return openAIWSResponseAccountCachePrefix + hex.EncodeToString(sum[:])
}

func openAIHTTPResponseOwnerCacheKey(prefix, responseID string) string {
	sum := sha256.Sum256([]byte(responseID))
	return prefix + hex.EncodeToString(sum[:])
}

func openAIHTTPResponseInvalidCacheKey(responseID string) string {
	return openAIHTTPResponseOwnerCacheKey(openAIHTTPResponseInvalidCachePrefix, responseID)
}

// openAIWSResponseAccountMapKey 本地热缓存按分组隔离的 key，与 Redis 层保持一致，避免跨组命中。
func openAIWSResponseAccountMapKey(groupID int64, responseID string) string {
	return fmt.Sprintf("%d:%s", groupID, responseID)
}

func normalizeOpenAIWSTTL(ttl time.Duration) time.Duration {
	if ttl <= 0 {
		return time.Hour
	}
	return ttl
}

func openAIWSSessionTurnStateKey(groupID int64, sessionHash string) string {
	hash := strings.TrimSpace(sessionHash)
	if hash == "" {
		return ""
	}
	return fmt.Sprintf("%d:%s", groupID, hash)
}

func withOpenAIWSStateStoreRedisTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithTimeout(ctx, openAIWSStateStoreRedisTimeout)
}

// Response bindings must outlive client disconnects because continuations use Redis as their authority.
func withOpenAIWSStateStoreDetachedRedisTimeout(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	} else {
		ctx = context.WithoutCancel(ctx)
	}
	return context.WithTimeout(ctx, openAIWSStateStoreRedisTimeout)
}
