package service

import (
	"cmp"
	"context"
	"encoding/json"
	"slices"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

// A turn is only a preference over new, movable text requests. The worker
// still has to acquire the real account/egress slot and pass 429 admission.
const (
	candyPlusPools  = "account:candy:plus_pools"
	candyPlusTurns  = "account:candy:turns"
	candyProbeToken = "probe:"
	candyTurnTTL    = 15 * time.Second
	candyTurnRetry  = 3
)

// Keep the group exceptions current across replicas, including settings
// changes while a check is in flight. No settings/database read on admission.
func (s *AccountTestService) syncCandyAdmission(ctx context.Context, p CandySettings) error {
	if !p.Enabled {
		return s.candyRedis.Set(ctx, candyDisabled, 1, 0).Err()
	}
	pools, err := json.Marshal(p.plusPools())
	if err != nil {
		return err
	}
	_, err = s.candyRedis.TxPipelined(ctx, func(q redis.Pipeliner) error {
		q.Set(ctx, candyPlusPools, pools, 0)
		q.Del(ctx, candyDisabled)
		return nil
	})
	return err
}

func (p CandySettings) plusPools() []int64 {
	if !p.GroupRouting.Enabled {
		return nil
	}
	return slices.Concat(p.GroupRouting.Suspect, p.GroupRouting.Degraded)
}

func (st *CandyState) advancePlus(c CandyCheck, before CandyState, p CandySettings, now int64) {
	if !c.singlePlus || !p.Enabled || c.Status == "released" {
		st.PlusHeldAt = 0
		return
	}
	if c.valid() && before.Model != st.Model {
		st.PlusHeldAt = 0
	}
	if st.Status == "normal" && c.Status == "passed" {
		st.PlusHeldAt = 0
	} else if st.PlusHeldAt == 0 {
		switch {
		case c.valid() && c.Status != "passed":
			st.PlusHeldAt = c.At
		case before.ValidAt > 0 && (before.Status == "suspect" || before.Since != 0) && before.Model == st.Model:
			// First observation after an upgrade, including a busy retry.
			st.PlusHeldAt = before.ValidAt
		}
	}
	if c.priorityBusy() {
		st.NextAt = now + candyTurnRetry
	}
}

func (c CandyCheck) priorityBusy() bool {
	return c.singlePlus && !c.Manual && c.Status == "skipped" && c.Reason == "busy" && c.retryAt == 0
}

func clearCandyTurn(ctx context.Context, q redis.Cmdable, id int64) {
	q.ZRem(ctx, candyPlusTurns, id)
	q.Del(ctx, candyKey("turn", id))
}

// Called inside the same watched transaction that checks the probe token
// and the incident generation. A new 429 always owns its own deadline.
func saveCandyPlus(ctx context.Context, q redis.Pipeliner, id int64, st CandyState, c CandyCheck, p CandySettings) {
	if p.Enabled && c.priorityBusy() && !st.ReviewPending {
		q.Set(ctx, candyKey("turn", id), 1, candyTurnTTL)
		q.ZAdd(ctx, candyPlusTurns, redis.Z{Score: float64(st.NextAt), Member: id})
	} else {
		clearCandyTurn(ctx, q, id)
	}
}

// Read the same state that the check commits, including evidence from before
// an upgrade. Never infer a wrong answer from an empty, busy or failed probe.
func (st CandyState) plusHoldSince() int64 {
	if st.PlusHeldAt != 0 {
		return st.PlusHeldAt
	}
	if st.Status == "suspect" || st.Since != 0 {
		return st.ValidAt
	}
	return 0
}

func candyPlusBlocked(a *Account, group int64, values []any) bool {
	lock, _ := values[0].(string)
	if strings.HasPrefix(lock, candyProbeToken) || values[1] != nil {
		return true
	}
	raw, ok := values[2].(string)
	if !ok {
		return false
	}
	var st CandyState
	if json.Unmarshal([]byte(raw), &st) != nil {
		return false
	}
	st.expire(time.Now().Unix())
	if st.plusHoldSince() == 0 || st.Model != normalizeOpenAIModelForUpstream(a, a.GetMappedModel(candyModel)) {
		return false
	}
	var pools []int64
	if data, ok := values[3].(string); ok {
		if json.Unmarshal([]byte(data), &pools) != nil {
			return true
		}
	}
	return !slices.Contains(pools, group)
}

// Relative to the configured stable period (five minutes by default).
// Age is a scheduling hint, never an answer or a change of group.
func (st CandyState) plusLateness(p CandySettings, now int64) int {
	if !p.Enabled || st.AutoStopped || st.Idle || st.ReviewPending || st.ValidAt == 0 || st.plusHoldSince() != 0 || st.LastResult != "normal" {
		return 0
	}
	late := now - st.ValidAt - int64(p.MaxMinutes)*60
	switch {
	case late >= 180:
		return 2
	case late >= 60:
		return 1
	default:
		return 0
	}
}

// Bound stale exclusions against the capacity left after existing protections.
// Widespread loss of evidence should prefer fresh accounts, not empty a group.
func (policy *candyPolicy) protectLatePlus(late map[int64][]int64, available map[int64]int, states map[int64]CandyState, p CandySettings, now int64) {
	for group, ids := range late {
		n := available[group]
		limit := min(n-p.MinAvailable, n*p.MaxPercent/100-len(policy.Groups[group]))
		if p.BurstGuard && n >= 5 && len(ids)*100 >= n*30 {
			limit = 0
		}
		slices.SortFunc(ids, func(a, b int64) int {
			if d := cmp.Compare(states[a].ValidAt, states[b].ValidAt); d != 0 {
				return d
			}
			return cmp.Compare(a, b)
		})
		for _, id := range ids {
			if limit > 0 && states[id].plusLateness(p, now) == 2 {
				if policy.PlusStale[group] == nil {
					policy.PlusStale[group] = map[int64]bool{}
				}
				policy.PlusStale[group][id] = true
				limit--
			} else {
				if policy.Suspects[group] == nil {
					policy.Suspects[group] = map[int64]bool{}
				}
				policy.Suspects[group][id] = true
			}
		}
	}
}
