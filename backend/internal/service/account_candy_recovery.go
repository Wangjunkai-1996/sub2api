package service

import (
	"context"
	"errors"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

// The transport probe and the quality gate have different lifetimes. In
// particular a valid 29 can settle a transport probe but cannot reopen text.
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
return 1`)

func candyReviewKeys(id int64) []string {
	return []string{candyDisabled, candyKey("review", id), candyDue, candyReviews, candyRetry, candyIdle}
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

// Every new quota window and every interrupted confirmation starts a new
// streak. Only an already confirmed, fresh account gets the single-pass path.
func (st *CandyState) prepareReview(p CandySettings) {
	if st.review == "" || st.review == st.ReviewID {
		return
	}
	st.Idle = false
	st.ReviewID = st.review
	if strings.HasPrefix(st.review, "T") && st.Since == 0 && st.Status == "normal" && st.Passed >= p.Recovery && st.Failures < 3 {
		return
	}
	st.Passed = 0
	st.Streak = nil
	if st.Since != 0 {
		st.Status = "degraded"
	} else {
		st.Wrong = 0
		st.Status = "recovering"
	}
}

type candyReviewContextKey struct{}

// Only the selected account needs a lookup. Do not rely on the periodic
// policy snapshot: it can predate the limit or omit a cooling account.
func (s *OpenAIGatewayService) checkCandyReview(ctx context.Context, a *Account) error {
	checks := s.candyChecks.Load()
	if checks == nil || !candyReviewEligible(a) {
		return nil
	}
	values, err := checks.candyRedis.MGet(ctx, candyKey("review", a.ID), candyDisabled).Result()
	if err != nil {
		return errors.Join(ErrOpenAI429RecoveryUnavailable, err)
	}
	if values[0] != nil && values[1] == nil {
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
	ids, err := r.ZRangeByScore(ctx, candyReviews, &redis.ZRangeBy{Min: "-inf", Max: strconv.FormatInt(now.Unix(), 10), Count: 30}).Result()
	if err != nil || len(ids) == 0 {
		return
	}
	if won, err := r.SetNX(ctx, candyKey("review_tick", now.Unix()), 1, 3*time.Second).Result(); err != nil || !won {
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
