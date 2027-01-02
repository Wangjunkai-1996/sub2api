package service

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// The incident marker guards transport recovery. Quality and group eligibility
// are tracked separately, including after a successful probe answers incorrectly.
const (
	candyReviews  = "account:candy:reviews"
	candyDisabled = "account:candy:disabled"
)

// An incident arriving while a check is in flight invalidates its commit.
// Do not shorten a quota reset when transient failures overlap it.
var queueCandyReview = redis.NewScript(`
if redis.call('EXISTS',KEYS[1])==1 then return 0 end
local id=ARGV[1]
local due=tonumber(ARGV[2])
if tonumber(redis.call('ZSCORE',KEYS[3],id))==tonumber(ARGV[4]) then return 0 end
local prior=redis.call('GET',KEYS[2])
if prior and ARGV[6]=='repair' then return 1 end
local kind=ARGV[3]
if prior and string.sub(prior,1,1)=='Q' then
 kind='Q'
 due=math.max(due,tonumber(string.sub(prior,2, string.find(prior,':')-1)))
end
redis.call('SET',KEYS[2],kind..due..':'..ARGV[5])
redis.call('ZADD',KEYS[3],due,id)
redis.call('ZADD',KEYS[4],due,id)
redis.call('ZREM',KEYS[5],id)
redis.call('SREM',KEYS[6],id)
redis.call('ZREM',KEYS[7],id)
redis.call('DEL',KEYS[8])
return 1`)

func candyReviewKeys(id int64) []string {
	return []string{candyDisabled, candyKey("review", id), candyDue, candyReviews, candyRetry, candyIdle, candyPlusTurns, candyKey("turn", id)}
}

func candyReviewEligible(a *Account) bool {
	return supportsOpenAITextProbe(a, candyModel) && a.IsModelSupported(candyModel) && !a.getExtraBool(candyAutoStoppedKey)
}

func (s *OpenAIGatewayService) scheduleCandyReview(a *Account, until time.Time, quota bool) {
	if _, err := s.enqueueCandyReview(a, until, quota, "new"); err != nil {
		slog.Warn("candy_review_enqueue_failed", "account_id", a.ID, "error", err)
	}
}

// A repair never renews or replaces an existing incident. The caller must
// still reject business traffic if another worker already created the gate.
func (s *OpenAIGatewayService) enqueueCandyReview(a *Account, until time.Time, quota bool, op string) (bool, error) {
	checks := s.candyChecks.Load()
	if checks == nil || !candyReviewEligible(a) {
		return false, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), openAI429CacheTimeout)
	defer cancel()
	kind := "T"
	if quota {
		kind = "Q"
	}
	queued, err := queueCandyReview.Run(ctx, checks.candyRedis, candyReviewKeys(a.ID),
		a.ID, until.Unix(), kind, candyParked, uuid.NewString(), op).Int()
	return queued == 1, err
}

func (st CandyState) reviewDeadline() int64 {
	if st.review == "" {
		return 0
	}
	due, _, _ := strings.Cut(st.review[1:], ":")
	v, _ := strconv.ParseInt(due, 10, 64)
	return v
}

// A limit changes the probe deadline, never the evidence about answer quality.
func (st *CandyState) prepareReview() {
	if st.review != "" {
		st.Idle = false
		st.ReviewID = st.review
	}
}

type candyReviewContextKey struct{}

// Skip pending incidents before ranking large pools. Otherwise rejected slots
// can consume the entire bounded overflow pass before any eligible account.
// The caller owns the slice. A failed read leaves final admission authoritative.
func (s *OpenAIGatewayService) filterPendingCandyReviews(ctx context.Context, accounts []*Account) []*Account {
	if len(accounts) <= openAIAccountSelectionProbeLimit || ctx.Value(candyReviewContextKey{}) == nil {
		return accounts
	}
	checks := s.candyChecks.Load()
	if checks == nil {
		return accounts
	}
	keys := []string{candyDisabled}
	var indices []int
	for i, a := range accounts {
		if candyReviewEligible(a) {
			keys = append(keys, candyKey("review", a.ID))
			indices = append(indices, i)
		}
	}
	if len(indices) == 0 {
		return accounts
	}
	values, err := checks.candyRedis.MGet(ctx, keys...).Result()
	if err != nil || values[0] != nil {
		return accounts
	}
	for j, i := range indices {
		if values[j+1] != nil {
			accounts[i] = nil
		}
	}
	return slices.DeleteFunc(accounts, func(a *Account) bool { return a == nil })
}

// Always recheck the selected account, including a limit that arrived after ranking.
func (s *OpenAIGatewayService) checkCandyReview(ctx context.Context, a *Account) error {
	group, _ := ctx.Value(candyReviewContextKey{}).(int64)
	return s.checkCandyGroupReview(ctx, a, group)
}

func (s *OpenAIGatewayService) checkCandyGroupReview(ctx context.Context, a *Account, group int64) error {
	checks := s.candyChecks.Load()
	if checks == nil || !candyReviewEligible(a) {
		return nil
	}
	keys := []string{candyKey("review", a.ID), candyDisabled}
	if singleSlotPlus(a) {
		keys = append(keys, candyKey("lock", a.ID), candyKey("turn", a.ID), candyKey("state", a.ID), candyPlusPools)
	}
	values, err := checks.candyRedis.MGet(ctx, keys...).Result()
	if err != nil {
		return errors.Join(ErrOpenAI429RecoveryUnavailable, err)
	}
	if values[1] == nil && (values[0] != nil || len(values) > 2 && candyPlusBlocked(a, group, values[2:])) {
		return &OpenAI429CooldownError{RetryAfter: time.Second}
	}
	return nil
}

// Fast wakeup for short cooldowns. No full scans or settings reads on
// empty ticks. Both dispatchers use the same account and global leases.
func (s *AccountTestService) tickCandyReviews(now time.Time) {
	if s == nil || s.candyRedis == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	r := s.candyRedis
	due := &redis.ZRangeBy{Min: "-inf", Max: strconv.FormatInt(now.Unix(), 10), Count: 30}
	q := r.Pipeline()
	reviews := q.ZRangeByScore(ctx, candyReviews, due)
	turns := q.ZRangeByScore(ctx, candyPlusTurns, &redis.ZRangeBy{Min: due.Min, Max: due.Max, Count: 6})
	_, err := q.Exec(ctx)
	ids := reviews.Val()
	// Keep the fast path exclusively for recovery while a review is due.
	if err == nil && len(ids) == 0 && len(turns.Val()) > 0 {
		active, e := r.ZCount(ctx, candyLeases, "("+due.Max, "+inf").Result()
		if e != nil || active >= 24 {
			return
		}
		ids = turns.Val()[:min(len(turns.Val()), 24-int(active))]
	}
	if err != nil || len(ids) == 0 {
		return
	}
	if won, err := r.SetNX(ctx, candyKey("review_tick:v6", now.Unix()), 1, 3*time.Second).Result(); err != nil || !won {
		return
	}
	p, err := s.CandySettings(ctx)
	if err != nil || !p.Enabled {
		return
	}
	if owned, err := s.ownsCandyRound(ctx, now); err != nil || !owned {
		return
	}
	s.runCandyBatch(ids, p)
}

// A quota reset can be cleared by the administrator before its deadline.
// Wake only a pending quota incident. Never clear the gate, disturb an
// in-progress streak, or bypass the worker's authoritative preflight.
var wakeCandyReview = redis.NewScript(`
local marker=redis.call("GET",KEYS[1])
if not marker or string.sub(marker,1,1)~="Q" then return 0 end
local now=tonumber(ARGV[2])
local deadline=tonumber(string.sub(marker,2,string.find(marker,":")-1))
if deadline<=now then return 0 end
redis.call("SET",KEYS[1],"Q"..now..":"..ARGV[3])
redis.call("ZADD",KEYS[2],now,ARGV[1])
redis.call("ZADD",KEYS[3],now,ARGV[1])
return 1`)

func (s *OpenAIGatewayService) wakeCandyAfterReset(id int64) {
	checks := s.candyChecks.Load()
	if checks == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), openAI429CacheTimeout)
	defer cancel()
	if err := wakeCandyReview.Run(ctx, checks.candyRedis, []string{candyKey("review", id), candyDue, candyReviews}, id, time.Now().Unix(), uuid.NewString()).Err(); err != nil {
		slog.Warn("candy_review_wake_failed", "account_id", id, "error", err)
	}
}
