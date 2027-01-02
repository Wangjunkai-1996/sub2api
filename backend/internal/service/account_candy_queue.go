package service

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	candyDue    = "account:candy:due"
	candyRetry  = "account:candy:retry"
	candyLeases = "account:candy:leases"
	candyIdle   = "account:candy:idle"
	candyDirty  = "account:candy:dirty"
)

var (
	errCandyUnavailable = infraerrors.ServiceUnavailable("CANDY_UNAVAILABLE", "Candy service unavailable")
	errCandyBusy        = infraerrors.Conflict("CANDY_BUSY", "Check in progress, at capacity or within cooldown")
)

func candyKey(kind string, id int64) string {
	return "account:candy:" + kind + ":" + strconv.FormatInt(id, 10)
}

// Called by the scheduler outbox after the account commit. The periodic scan
// repairs missed notifications. Never move a scheduled retry backwards.
func ScheduleNewCandy(ctx context.Context, r *redis.Client, a *Account) {
	if supportsOpenAITextProbe(a, candyModel) && !a.getExtraBool(candyAutoStoppedKey) && time.Since(a.CreatedAt) < 3*time.Minute {
		r.ZAddNX(ctx, candyDue, redis.Z{Score: float64(time.Now().Unix()), Member: a.ID})
	}
}

var wakeCandy = redis.NewScript(`
for i=2,#ARGV do
 if redis.call("SREM",KEYS[1],ARGV[i])==1 then
 redis.call("ZADD",KEYS[2],ARGV[1],ARGV[i])
 end
end`)

func WakeIdleCandy(ctx context.Context, r *redis.Client, updates map[int64]time.Time) {
	args := []any{time.Now().Unix()}
	for id, at := range updates {
		if time.Since(at) < time.Minute {
			args = append(args, id)
		}
	}
	if len(args) > 1 {
		wakeCandy.Run(ctx, r, []string{candyIdle, candyDue}, args...)
	}
}

// Atomic, shared by manual and scheduled checks. Retain due entries while
// leased so a crashed worker automatically becomes retryable.
var claimCandy = redis.NewScript(`
local now=tonumber(ARGV[1])
local id=ARGV[2]
local op=ARGV[4]
if redis.call("EXISTS",KEYS[1])==1 then return 0 end
if op=="auto" then
 local due=redis.call("ZSCORE",KEYS[3],id)
 if not due or tonumber(due)>now then return 0 end
end
redis.call("ZREMRANGEBYSCORE",KEYS[2],"-inf",now)
if op~="release" and redis.call("ZCARD",KEYS[2])>=30 then return 0 end
if (op=="manual" or op=="diagnostic") and not redis.call("SET",KEYS[4],1,"EX",30,"NX") then return 0 end
redis.call("SET",KEYS[1],ARGV[3],"EX",75)
redis.call("ZADD",KEYS[2],now+75,id)
if op=="auto" then
 redis.call("ZREM",KEYS[5],id)
 if KEYS[7] then redis.call("ZREM",KEYS[7],id) end
 redis.call("ZADD",KEYS[3],now+75,id)
 redis.call("ZADD",KEYS[6],"XX",now+75,id)
end
return 1`)

var dropCandy = redis.NewScript(`
if redis.call("GET",KEYS[1])==ARGV[1] then
 redis.call("DEL",KEYS[1])
 redis.call("ZREM",KEYS[2],ARGV[2])
 return 1
end
return 0`)

// Older replicas claim a whole three-minute round and drain before its end.
// Never overwrite a live v1 claim. Reserve the next round before the boundary
// even while waiting for a v1 round to finish or when monitoring is disabled.
// Rollback replicas still run cron. Fence previous workers, including v5 which
// kept transport incidents open until the answer streak recovered.
// A rollback without v6 workers can take over again within 40 seconds.
var fenceCandyRound = redis.NewScript(`
local function reserve(key)
 local v=redis.call("GET",key)
 if v and v~="reserved" and v~="v2" and v~="v3" and v~="v4" and v~="v5" and v~="v6" then return 0 end
 redis.call("SET",key,"v6","EX",40)
 return 1
end
if KEYS[2] then reserve(KEYS[2]) end
return reserve(KEYS[1])`)

func (s *AccountTestService) ownsCandyRound(ctx context.Context, now time.Time) (bool, error) {
	round := now.Unix() / 180
	keys := []string{candyKey("round", round)}
	if now.Unix()%180 >= 110 {
		keys = append(keys, candyKey("round", round+1))
	}
	owned, err := fenceCandyRound.Run(ctx, s.candyRedis, keys).Int()
	return owned == 1, err
}

// Legacy candy workers claim a round with an owner value. A v2 or v3 round is
// already protected by the per-account lease in claimCandy and must not block
// an explicit manual check.
func (s *AccountTestService) legacyCandyRoundActive(ctx context.Context, now time.Time) (bool, error) {
	round := now.Unix() / 180
	keys := []string{candyKey("round", round)}
	if now.Unix()%180 >= 110 {
		keys = append(keys, candyKey("round", round+1))
	}
	for _, key := range keys {
		value, err := s.candyRedis.Get(ctx, key).Result()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			return false, err
		}
		if value != "" && value != "v2" && value != "v3" && value != "v4" && value != "v5" && value != "v6" && value != "reserved" {
			return true, nil
		}
	}
	return false, nil
}

func (s *AccountTestService) CandyAction(ctx context.Context, id int64, op string) error {
	if s == nil || s.candyRedis == nil || (op != "manual" && op != "diagnostic" && op != "release") {
		return errCandyUnavailable
	}
	p, err := s.CandySettings(ctx)
	if err != nil {
		return err
	}
	if op == "manual" || op == "diagnostic" {
		legacyActive, err := s.legacyCandyRoundActive(ctx, time.Now())
		if err != nil {
			return err
		}
		if legacyActive {
			return errCandyBusy
		}
	}
	return s.doCandy(ctx, id, p, op)
}

func (s *AccountTestService) doCandy(parent context.Context, id int64, p CandySettings, op string) error {
	ctx, cancel := context.WithTimeout(parent, 60*time.Second)
	defer cancel()
	r := s.candyRedis
	token := uuid.NewString()
	if op == "auto" || op == "manual" {
		token = candyProbeToken + token
	}
	lock := candyKey("lock", id)
	ok, err := claimCandy.Run(ctx, r, []string{lock, candyLeases, candyDue, candyKey("manual", id), candyRetry, candyReviews, candyPlusTurns}, time.Now().Unix(), id, token, op).Int()
	if err != nil {
		return err
	}
	if ok == 0 {
		return errCandyBusy
	}
	defer func() {
		clean, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		dropCandy.Run(clean, r, []string{lock, candyLeases}, token, id)
	}()
	a, err := s.accountRepo.GetByID(ctx, id)
	if err != nil && !errors.Is(err, ErrAccountNotFound) {
		return err
	}
	if !supportsOpenAITextProbe(a, candyModel) {
		if op == "auto" {
			r.ZRem(ctx, candyDue, id)
			r.ZRem(ctx, candyRetry, id)
			r.ZRem(ctx, candyReviews, id)
			clearCandyTurn(ctx, r, id)
			r.Del(ctx, candyKey("review", id))
			r.SRem(ctx, candyIdle, id)
		}
		return ErrAccountNotFound
	}
	stopped := a.getExtraBool(candyAutoStoppedKey)
	if op == "auto" && stopped {
		return s.withCandyLease(ctx, id, token, func(q redis.Pipeliner) { parkCandy(ctx, q, id) })
	}
	// A stale dialog must never start a stateful retest.
	if op == "diagnostic" && !candyDiagnosticOnly(a) {
		return errCandyBusy
	}
	st, err := s.candyState(ctx, id)
	if err != nil {
		return err
	}
	now := time.Now()
	st.prepareReview()
	if op == "auto" && st.review == "" && st.LastResult == "degraded" && st.NextAt > now.Unix() {
		return s.saveCandyState(ctx, id, token, st, st.review, nil)
	}
	c := CandyCheck{At: now.Unix(), Status: "skipped"}
	last := a.CreatedAt
	if a.LastUsedAt != nil {
		last = *a.LastUsedAt
	}
	switch {
	case op == "release":
		if st.Since == 0 && !(singleSlotPlus(a) && st.plusHoldSince() != 0) {
			return infraerrors.Conflict("CANDY_NOT_PROTECTED", "Account is not degraded")
		}
		c.Status = "released"
		st.AutoStopped = stopped
	case st.review != "" && st.reviewDeadline() > now.Unix() && !candyDiagnosticOnly(a) && !a.IsRateLimited():
		c.Reason = "recovery"
		c.retryAt = st.reviewDeadline()
	case op == "auto" && st.review == "" && st.Since == 0 && st.PlusHeldAt == 0 && st.Status != "recovering" && st.Status != "suspect" && st.LastResult != "degraded" && st.LastAt > 0 && !last.IsZero() && now.Sub(last) >= time.Duration(p.IdleMinutes)*time.Minute:
		c.Reason = "idle"
	case s.openaiGatewayService == nil || s.openaiGatewayService.concurrencyService == nil:
		return errCandyUnavailable
	default:
		c = s.checkCandy(ctx, a, op == "manual" || op == "diagnostic")
		if c.Reason == "limited" && a.RateLimitResetAt != nil {
			c.retryAt = a.RateLimitResetAt.Unix() + 1
			c.quotaReset = true
		}
	}
	c.Manual = op != "auto"
	c.singlePlus = singleSlotPlus(a)
	persist, stop := context.WithTimeout(context.WithoutCancel(parent), 3*time.Second)
	defer stop()
	// The account was edited between the initial lookup and the preflight
	// read. Do not record a skipped check or apply routing in this case.
	if c.Reason == "stopped" {
		return s.withCandyLease(persist, id, token, func(q redis.Pipeliner) { parkCandy(persist, q, id) })
	}
	if c.Diagnostic {
		event, err := json.Marshal(c)
		if err != nil {
			return err
		}
		return s.withCandyLease(persist, id, token, func(q redis.Pipeliner) {
			appendCandySample(persist, q, id, c.At, "events", event, 200)
		})
	}
	if p.Enabled && candyReviewEligible(a) && (c.HTTPStatus == 429 || (c.Reason == "limited" && st.review == "")) {
		c.newReview = true
	}
	if err := s.commitCandy(persist, id, token, st, &c, p); err != nil {
		return err
	}
	if err := s.applyCandyGroups(persist, a, c, p.GroupRouting); err != nil {
		logger.LegacyPrintf("service.account_candy", "account=%d group assignment failed: %v", id, err)
		return infraerrors.ServiceUnavailable("CANDY_GROUP_ASSIGNMENT_FAILED", "Check saved, group assignment failed")
	}
	return nil
}

func (s *AccountTestService) candyState(ctx context.Context, id int64) (CandyState, error) {
	var st CandyState
	b, err := s.candyRedis.Get(ctx, candyKey("state", id)).Bytes()
	if errors.Is(err, redis.Nil) {
		err = nil
	} else if err == nil {
		err = json.Unmarshal(b, &st)
	}
	now := time.Now().Unix()
	st.expire(now)
	if err == nil {
		st.review, err = s.candyRedis.Get(ctx, candyKey("review", id)).Result()
		if errors.Is(err, redis.Nil) {
			err = nil
		}
	}
	if err == nil && st.LastResult == "" && st.Wrong > 0 && st.ValidAt+candyLegacyInterval > now {
		last := s.candyRedis.ZRange(ctx, candyKey("bars", id), -1, -1)
		if last.Err() != nil {
			return st, last.Err()
		}
		st.restoreCandyInterval(decodeCandy(last))
	}
	return st, err
}

func appendCandySample(ctx context.Context, q redis.Pipeliner, id, at int64, kind string, data []byte, n int64) {
	key := candyKey(kind, id)
	q.ZAdd(ctx, key, redis.Z{Score: float64(at), Member: string(data)})
	q.ZRemRangeByScore(ctx, key, "-inf", strconv.FormatInt(time.Now().Add(-candyLifetime).Unix(), 10))
	q.ZRemRangeByRank(ctx, key, 0, -n-1)
	q.Expire(ctx, key, candyLifetime)
}

func (s *AccountTestService) commitCandy(ctx context.Context, id int64, token string, st CandyState, c *CandyCheck, p CandySettings) error {
	now := time.Now().Unix()
	before := st
	st.advance(*c, p, now)
	st.advancePlus(*c, before, p, now)
	st.review = before.review
	// Only a completed, nonempty answer after this incident's deadline
	// proves availability. Failed, skipped and release events cannot clear it.
	st.ReviewPending = st.review != "" && !(c.valid() && c.At >= st.reviewDeadline())
	if c.newReview {
		kind := "T"
		if c.quotaReset {
			kind = "Q"
		}
		st.review = kind + strconv.FormatInt(st.NextAt, 10) + ":" + uuid.NewString()
		st.ReviewPending = true
		st.prepareReview()
	}
	if !st.ReviewPending {
		st.ReviewID = ""
	}
	st.PlusLateness = 0
	if c.singlePlus {
		st.PlusLateness = st.plusLateness(p, now)
	}
	c.State = st.displayStatus()
	if before.displayStatus() != c.State || c.Status == "released" {
		c.Previous = before.displayStatus()
	}
	event, err := json.Marshal(c)
	if err != nil {
		return err
	}
	bar, err := json.Marshal(c.summary())
	if err != nil {
		return err
	}
	return s.saveCandyState(ctx, id, token, st, before.review, func(q redis.Pipeliner) {
		saveCandyPlus(ctx, q, id, st, *c, p)
		appendCandySample(ctx, q, id, c.At, "events", event, 200)
		if c.valid() {
			appendCandySample(ctx, q, id, c.At, "valid", event, candyHistoryLimit)
			appendCandySample(ctx, q, id, c.At, "bars", bar, candyHistoryLimit)
			writeCandyHour(ctx, q, id, *c)
		}
		if c.Previous != "" {
			appendCandySample(ctx, q, id, c.At, "changes", event, 200)
		}
		if before.AutoStopped {
			parkCandy(ctx, q, id)
		}
		refreshPlus := st.PlusLateness != before.PlusLateness || st.PlusHeldAt != before.PlusHeldAt ||
			c.singlePlus && c.valid() && before.plusLateness(p, now) > 0
		if refreshPlus || st.Since != before.Since || (st.Status == "suspect") != (before.Status == "suspect") {
			q.Set(ctx, candyDirty, 1, candyLifetime)
		}
	})
}

func (s *AccountTestService) saveCandyState(ctx context.Context, id int64, token string, st CandyState, expectedReview string, record func(redis.Pipeliner)) error {
	state, err := json.Marshal(st)
	if err != nil {
		return err
	}
	return s.withCandyStateLease(ctx, id, token, &expectedReview, func(q redis.Pipeliner) {
		if st.ReviewPending {
			if expectedReview != st.review {
				q.Set(ctx, candyKey("review", id), st.review, 0)
			}
			q.ZAdd(ctx, candyReviews, redis.Z{Score: float64(st.NextAt), Member: id})
		} else {
			if expectedReview != "" {
				q.Del(ctx, candyKey("review", id))
			}
			q.ZRem(ctx, candyReviews, id)
		}
		q.Set(ctx, candyKey("state", id), state, candyLifetime)
		if st.NextAt > 0 && (st.Status == "suspect" || st.Status == "recovering" || st.Status == "degraded" && st.NextAt <= time.Now().Unix()+60) {
			q.ZAdd(ctx, candyRetry, redis.Z{Score: float64(st.NextAt), Member: id})
		} else {
			q.ZRem(ctx, candyRetry, id)
		}
		if st.NextAt == 0 {
			q.ZRem(ctx, candyDue, id)
			q.SAdd(ctx, candyIdle, id)
		} else {
			q.SRem(ctx, candyIdle, id)
			q.ZAdd(ctx, candyDue, redis.Z{Score: float64(st.NextAt), Member: id})
		}
		if record != nil {
			record(q)
		}
	})
}

func (s *AccountTestService) withCandyLease(ctx context.Context, id int64, token string, write func(redis.Pipeliner)) error {
	return s.withCandyStateLease(ctx, id, token, nil, write)
}

func (s *AccountTestService) withCandyStateLease(ctx context.Context, id int64, token string, review *string, write func(redis.Pipeliner)) error {
	lock := candyKey("lock", id)
	key := candyKey("review", id)
	return s.candyRedis.Watch(ctx, func(tx *redis.Tx) error {
		if v, err := tx.Get(ctx, lock).Result(); err != nil || v != token {
			return errCandyBusy
		}
		if review != nil {
			current, err := tx.Get(ctx, key).Result()
			if err != nil && !errors.Is(err, redis.Nil) {
				return err
			}
			if current != *review {
				return errCandyBusy
			}
		}
		_, err := tx.TxPipelined(ctx, func(q redis.Pipeliner) error {
			write(q)
			return nil
		})
		return err
	}, lock, key)
}

func (s *AccountTestService) syncCandy(ctx context.Context, now time.Time, p CandySettings) error {
	accounts, err := s.accountRepo.ListAllWithFilters(ctx, PlatformOpenAI, "", "", "", 0, "")
	if err != nil {
		return err
	}
	if done, err := s.candyRedis.Exists(ctx, "account:candy:imported").Result(); err == nil && done == 0 {
		migration, stop := context.WithTimeout(ctx, 4*time.Second)
		err = s.importCandyHistory(migration, accounts)
		stop()
		if err == nil {
			s.candyRedis.Set(ctx, "account:candy:imported", 1, 0)
		} else {
			logger.LegacyPrintf("service.account_candy", "history import deferred: %v", err)
		}
	}
	states, err := s.readCandyStates(ctx, accounts)
	if err != nil {
		return err
	}
	// Compare the durable flag with the queue to repair interrupted writes
	// or activity from old workers. Re-read mismatches under the probe lock.
	score := strconv.FormatInt(candyParked, 10)
	parked, err := s.candyRedis.ZRangeByScore(ctx, candyDue, &redis.ZRangeBy{Min: score, Max: score}).Result()
	if err != nil {
		return err
	}
	paused := make(map[string]bool, len(parked))
	for _, id := range parked {
		paused[id] = true
	}
	var repair []int64
	q := s.candyRedis.Pipeline()
	for i := range accounts {
		a := &accounts[i]
		st, ok := states[a.ID]
		if !ok {
			continue
		}
		if st.AutoStopped != paused[strconv.FormatInt(a.ID, 10)] {
			repair = append(repair, a.ID)
			continue
		}
		if st.AutoStopped {
			continue
		}
		if a.IsRateLimited() && st.review == "" && candyReviewEligible(a) {
			queueCandyReview.Eval(ctx, q, candyReviewKeys(a.ID), a.ID, a.RateLimitResetAt.Unix()+1, "Q", candyParked, uuid.NewString(), "repair")
			continue
		}
		if st.review != "" {
			// Restore both queues after a partial cache loss. The incident,
			// not the idle flag or a previous backoff, owns this deadline.
			due := st.NextAt
			if deadline := st.reviewDeadline(); deadline > due {
				due = deadline
			}
			q.ZAddNX(ctx, candyDue, redis.Z{Score: float64(due), Member: a.ID})
			q.ZAddNX(ctx, candyReviews, redis.Z{Score: float64(due), Member: a.ID})
			continue
		}
		if st.Idle && (a.LastUsedAt == nil || now.Sub(*a.LastUsedAt) >= time.Duration(p.IdleMinutes)*time.Minute) {
			continue
		}
		due := st.NextAt
		if due == 0 {
			due = now.Unix()
			if !st.Idle && now.Sub(a.CreatedAt) > 3*time.Minute {
				due += a.ID % 120
			}
		}
		q.ZAddNX(ctx, candyDue, redis.Z{Score: float64(due), Member: a.ID})
	}
	if _, err = q.Exec(ctx); err != nil {
		return err
	}
	for len(repair) > 0 {
		n := min(len(repair), 500)
		if _, err = s.updateCandyAuto(ctx, repair[:n], nil); err != nil {
			return err
		}
		repair = repair[n:]
	}
	return s.publishCandyPolicy(ctx, accounts, states, p, now)
}

func (s *AccountTestService) tickCandy(now time.Time) {
	if s == nil || s.candyRedis == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	if err := s.dispatchCandy(ctx, now); err != nil {
		if s.openaiGatewayService != nil {
			s.openaiGatewayService.candyPolicy.Store(nil)
		}
		logger.LegacyPrintf("service.account_candy", "dispatch failed: %v", err)
	}
}

func (s *AccountTestService) dispatchCandy(ctx context.Context, now time.Time) error {
	r := s.candyRedis
	// A v2 replica can still win its own tick before seeing the round fence.
	won, err := r.SetNX(ctx, candyKey("tick:v6", now.Unix()/10), 1, 20*time.Second).Result()
	if err != nil || !won {
		s.refreshCandyPolicy(ctx)
		return err
	}
	owned, err := s.ownsCandyRound(ctx, now)
	if err != nil || !owned {
		return err
	}
	p, err := s.CandySettings(ctx)
	if err != nil {
		return err
	}
	if err = s.syncCandyAdmission(ctx, p); err != nil {
		return err
	}
	if !p.Enabled {
		r.Del(ctx, candyPolicyKey)
		if s.openaiGatewayService != nil {
			s.openaiGatewayService.candyPolicy.Store(nil)
		}
		return nil
	}
	full, err := r.SetNX(ctx, fmt.Sprintf("account:candy:sync:%d", now.Unix()/180), 1, 4*time.Minute).Result()
	if err != nil {
		return err
	}
	dirty, err := r.Del(ctx, candyDirty).Result()
	if err != nil {
		return err
	}
	if full || dirty > 0 {
		if err = s.syncCandy(ctx, now, p); err != nil {
			r.Set(ctx, candyDirty, 1, candyLifetime)
			return err
		}
	}
	due := &redis.ZRangeBy{Min: "-inf", Max: strconv.FormatInt(now.Unix(), 10), Count: 30}
	q := r.Pipeline()
	// Count only live leases. If every worker died, no new claim could
	// otherwise reach the cleanup in claimCandy.
	active := q.ZCount(ctx, candyLeases, "("+due.Max, "+inf")
	reviews := q.ZRangeByScore(ctx, candyReviews, due)
	retries := q.ZRangeByScore(ctx, candyRetry, due)
	regular := q.ZRangeByScore(ctx, candyDue, due)
	if _, err = q.Exec(ctx); err != nil {
		return err
	}
	// Claim rapid retries first, before workers for routine tests can take the
	// remaining shared slots. Reserve ordering even under sustained backlog.
	s.refreshCandyPolicy(ctx)
	free := 30 - int(active.Val())
	if free <= 0 {
		return nil
	}
	ids := make([]string, 0, free)
	seen := map[string]bool{}
	for _, raw := range append(append(reviews.Val(), retries.Val()...), regular.Val()...) {
		if !seen[raw] {
			ids = append(ids, raw)
			seen[raw] = true
		}
		if len(ids) == free {
			break
		}
	}
	s.runCandyBatch(ids, p)
	return nil
}

func (s *AccountTestService) runCandyBatch(ids []string, p CandySettings) {
	var wg sync.WaitGroup
	for _, raw := range ids {
		id, err := strconv.ParseInt(raw, 10, 64)
		if err != nil {
			continue
		}
		wg.Go(func() {
			if e := s.doCandy(context.Background(), id, p, "auto"); e != nil && !errors.Is(e, errCandyBusy) && !errors.Is(e, ErrAccountNotFound) {
				logger.LegacyPrintf("service.account_candy", "account=%d check failed: %v", id, e)
			}
		})
	}
	// cron owns the goroutines through shutdown; the next tick may run concurrently.
	wg.Wait()
}
