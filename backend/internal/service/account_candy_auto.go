package service

import (
	"context"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const candyAutoStoppedKey = "candy_auto_stopped"

// A parked member prevents older workers from re-enqueuing the account with
// ZADD NX. The durable preference lives in account.extra, not in check history.
const candyParked = 253402300800 // first second after year 9999

type CandyAutoResult struct {
	UpdatedIDs []int64 `json:"updated_ids"`
	BusyIDs    []int64 `json:"busy_ids"`
	SkippedIDs []int64 `json:"skipped_ids"`
}

func (s *AccountTestService) SetCandyAuto(ctx context.Context, ids []int64, enabled bool) (CandyAutoResult, error) {
	if adminaccess.RestrictedFromContext(ctx) != nil {
		return CandyAutoResult{}, infraerrors.Forbidden("CANDY_AUTO_SCOPE", "Full admin access required")
	}
	if len(ids) == 0 || len(ids) > 500 {
		return CandyAutoResult{}, infraerrors.BadRequest("INVALID_CANDY_ACCOUNTS", "Select between 1 and 500 accounts")
	}
	seen := make(map[int64]bool, len(ids))
	for _, id := range ids {
		if id <= 0 || seen[id] {
			return CandyAutoResult{}, infraerrors.BadRequest("INVALID_CANDY_ACCOUNTS", "Invalid or duplicate account ID")
		}
		seen[id] = true
	}
	stop := !enabled
	return s.updateCandyAuto(ctx, ids, &stop)
}

func parkCandy(ctx context.Context, q redis.Pipeliner, id int64) {
	clearCandyTurn(ctx, q, id)
	q.ZRem(ctx, candyRetry, id)
	q.ZRem(ctx, candyReviews, id)
	q.Del(ctx, candyKey("review", id))
	q.SRem(ctx, candyIdle, id)
	q.ZAdd(ctx, candyDue, redis.Z{Score: candyParked, Member: id})
}

// nil means repair the queue from the persisted preference. Take the same
// locks as probes before reading the accounts, but don't consume probe slots.
func (s *AccountTestService) updateCandyAuto(parent context.Context, ids []int64, stopAuto *bool) (CandyAutoResult, error) {
	result := CandyAutoResult{UpdatedIDs: []int64{}, BusyIDs: []int64{}, SkippedIDs: []int64{}}
	if s == nil || s.candyRedis == nil || s.accountRepo == nil {
		return result, errCandyUnavailable
	}
	ctx, cancel := context.WithTimeout(parent, 15*time.Second)
	defer cancel()
	r := s.candyRedis
	token := uuid.NewString()
	locks := make(map[int64]*redis.BoolCmd, len(ids))
	defer func() {
		clean, stop := context.WithTimeout(context.Background(), 2*time.Second)
		defer stop()
		_, _ = r.Pipelined(clean, func(q redis.Pipeliner) error {
			for _, id := range ids {
				dropCandy.Eval(clean, q, []string{candyKey("lock", id), candyLeases}, token, id)
			}
			return nil
		})
	}()
	_, err := r.Pipelined(ctx, func(q redis.Pipeliner) error {
		for _, id := range ids {
			locks[id] = q.SetNX(ctx, candyKey("lock", id), token, 75*time.Second)
		}
		return nil
	})
	if err != nil {
		return result, err
	}
	var locked []int64
	for _, id := range ids {
		if locks[id].Val() {
			locked = append(locked, id)
		} else {
			result.BusyIDs = append(result.BusyIDs, id)
		}
	}
	if len(locked) == 0 {
		return result, nil
	}
	accounts, err := s.accountRepo.GetByIDs(ctx, locked)
	if err != nil {
		return result, err
	}
	stopped := map[int64]bool{}
	var changed []int64
	for _, a := range accounts {
		if !supportsOpenAITextProbe(a, candyModel) {
			continue
		}
		off := a.getExtraBool(candyAutoStoppedKey)
		if stopAuto != nil && off != *stopAuto {
			changed = append(changed, a.ID)
			off = *stopAuto
		}
		stopped[a.ID] = off
	}
	for _, id := range locked {
		if _, ok := stopped[id]; ok {
			result.UpdatedIDs = append(result.UpdatedIDs, id)
		} else {
			result.SkippedIDs = append(result.SkippedIDs, id)
		}
	}
	if len(changed) > 0 {
		n, err := s.accountRepo.BulkUpdate(ctx, changed, AccountBulkUpdate{Extra: map[string]any{candyAutoStoppedKey: *stopAuto}})
		if err != nil {
			return result, err
		}
		if n != int64(len(changed)) {
			return result, errCandyUnavailable
		}
	}
	// Only remove parked entries on resume. A repeated enable must not move
	// a live cooldown or a priority retry. The next scan restores the deadline.
	_, err = r.TxPipelined(ctx, func(q redis.Pipeliner) error {
		for id, off := range stopped {
			if off {
				parkCandy(ctx, q, id)
			} else {
				unparkCandy.Eval(ctx, q, []string{candyDue, candyDirty}, id, candyParked)
			}
		}
		return nil
	})
	return result, err
}

var unparkCandy = redis.NewScript(`
if tonumber(redis.call("ZSCORE",KEYS[1],ARGV[1]))==tonumber(ARGV[2]) then
 redis.call("ZREM",KEYS[1],ARGV[1])
 redis.call("SET",KEYS[2],1,"EX",240)
end
return 1`)
