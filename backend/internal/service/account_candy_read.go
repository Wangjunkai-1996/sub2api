package service

import (
	"context"
	"encoding/json"
	"strconv"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/redis/go-redis/v9"
)

func (s *AccountTestService) readCandyStates(ctx context.Context, accounts []Account) (map[int64]CandyState, error) {
	if s == nil || s.candyRedis == nil {
		return nil, errCandyUnavailable
	}
	states := map[int64]CandyState{}
	var keys []string
	var eligible []*Account
	for i := range accounts {
		a := &accounts[i]
		if supportsOpenAITextProbe(a, candyModel) {
			keys = append(keys, candyKey("state", a.ID), candyKey("review", a.ID))
			eligible = append(eligible, a)
		}
	}
	if len(keys) == 0 {
		return states, nil
	}
	vals, err := s.candyRedis.MGet(ctx, keys...).Result()
	if err != nil {
		return nil, err
	}
	now := time.Now().Unix()
	for i, a := range eligible {
		v := vals[2*i]
		var st CandyState
		if b, ok := v.(string); ok {
			if err = json.Unmarshal([]byte(b), &st); err != nil {
				return nil, err
			}
		}
		st.expire(now)
		st.review, _ = vals[2*i+1].(string)
		st.ReviewPending = st.review != ""
		if st.ReviewPending && st.review != st.ReviewID {
			st.NextAt = st.reviewDeadline()
		}
		st.AutoStopped = a.getExtraBool(candyAutoStoppedKey)
		states[a.ID] = st
	}
	return states, nil
}

func (s *AccountTestService) candySummaries(ctx context.Context, accounts []Account, group int64) (map[int64]CandyState, error) {
	states, err := s.readCandyStates(ctx, accounts)
	if err != nil || len(states) == 0 {
		return states, err
	}
	p, err := s.CandySettings(ctx)
	if err != nil {
		return nil, err
	}
	for i := range accounts {
		a := &accounts[i]
		id := a.ID
		st, ok := states[id]
		if !ok {
			continue
		}
		st.PlusHeldAt = 0
		if p.Enabled && singleSlotPlus(a) && candyReviewEligible(a) && st.Model == normalizeOpenAIModelForUpstream(a, a.GetMappedModel(candyModel)) {
			st.PlusHeldAt = states[id].plusHoldSince()
		}
		if p.Enabled && !st.AutoStopped {
			st.prepareReview(p)
		} else {
			st.ReviewPending = false
		}
		st.ReviewID = ""
		st.Streak = nil
		st.RecoveryTarget = p.Recovery
		if !p.Enabled || st.AutoStopped {
			st.NextAt = 0
		}
		states[id] = st
	}
	if policy := s.loadCandyPolicy(ctx); policy != nil && p.Enabled && p.Mode == policy.Mode {
		for g, ids := range policy.Groups {
			if !policy.Shared && (group > 0 && group != g || group == AccountListGroupUngrouped && g != 0) {
				continue
			}
			for id, since := range ids {
				st, ok := states[id]
				if !ok || st.Since == 0 || st.Since > since {
					continue
				}
				st.Protection = policy.Mode
				st.ProtectedAt = since
				states[id] = st
			}
		}
	}
	return states, nil
}

func candySamples(ctx context.Context, q redis.Pipeliner, id int64, kind string) *redis.StringSliceCmd {
	return q.ZRangeByScore(ctx, candyKey(kind, id), &redis.ZRangeBy{Min: strconv.FormatInt(time.Now().Add(-candyLifetime).Unix(), 10), Max: "+inf"})
}

func decodeCandy(cmd *redis.StringSliceCmd) []CandyCheck {
	out := make([]CandyCheck, 0, len(cmd.Val()))
	for _, v := range cmd.Val() {
		var c CandyCheck
		if json.Unmarshal([]byte(v), &c) == nil {
			out = append(out, c)
		}
	}
	return out
}

func (s *AccountTestService) CandyList(ctx context.Context, accounts []Account, group int64) (map[int64][]CandyCheck, map[int64]*CandyState) {
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	states, err := s.candySummaries(ctx, accounts, group)
	if err != nil || len(states) == 0 {
		return nil, nil
	}
	q := s.candyRedis.Pipeline()
	reads := map[int64]*redis.StringSliceCmd{}
	for id := range states {
		reads[id] = candySamples(ctx, q, id, "bars")
	}
	if _, err = q.Exec(ctx); err != nil {
		return nil, nil
	}
	bars := map[int64][]CandyCheck{}
	out := map[int64]*CandyState{}
	for id, st := range states {
		bars[id] = decodeCandy(reads[id])
		st.restoreCandyInterval(bars[id])
		out[id] = &st
	}
	return bars, out
}

type CandyDetail struct {
	Paused  bool         `json:"paused"`
	State   CandyState   `json:"state"`
	Valid   []CandyCheck `json:"valid"`
	Events  []CandyCheck `json:"events"`
	Changes []CandyCheck `json:"changes"`
}

func (s *AccountTestService) CandyDetail(ctx context.Context, id int64) (CandyDetail, error) {
	var d CandyDetail
	a, err := s.accountRepo.GetByID(ctx, id)
	if err != nil {
		return d, err
	}
	if !supportsOpenAITextProbe(a, candyModel) {
		return d, ErrAccountNotFound
	}
	states, err := s.candySummaries(ctx, []Account{*a}, 0)
	if err != nil {
		return d, err
	}
	d.Paused = !a.Schedulable
	d.State = states[id]
	q := s.candyRedis.Pipeline()
	valid := candySamples(ctx, q, id, "valid")
	events := candySamples(ctx, q, id, "events")
	changes := candySamples(ctx, q, id, "changes")
	if _, err = q.Exec(ctx); err != nil {
		return d, err
	}
	d.Valid = decodeCandy(valid)
	d.State.restoreCandyInterval(d.Valid)
	d.Events = decodeCandy(events)
	d.Changes = decodeCandy(changes)
	return d, nil
}

// Pass the allowlist to the repository before Count, sorting and pagination.
// An empty allowlist must never mean an unrestricted query.
type candyListIDsKey struct{}

func CandyListIDs(ctx context.Context) ([]int64, bool) {
	ids, ok := ctx.Value(candyListIDsKey{}).([]int64)
	return ids, ok
}

func (s *AccountTestService) CandyFilter(ctx context.Context, status, exit, model string, hours int, group int64) (context.Context, error) {
	if status == "" && exit == "" {
		return ctx, nil
	}
	switch status {
	case "", "unknown", "normal", "suspect", "degraded", "recovering", "error", "isolate", "demote", "stopped":
	default:
		return ctx, infraerrors.BadRequest("INVALID_CANDY_FILTER", "Invalid candy status")
	}
	if s == nil || s.candyRedis == nil {
		return ctx, errCandyUnavailable
	}
	accounts, err := s.accountRepo.ListAllWithFilters(ctx, PlatformOpenAI, "", "", "", group, "")
	if err != nil {
		return ctx, err
	}
	states, err := s.candySummaries(ctx, accounts, group)
	if err != nil {
		return ctx, err
	}
	var members map[int64]candyPoint
	if exit != "" {
		stats, err := s.candyHours(ctx, hours, model)
		if err != nil {
			return ctx, err
		}
		members = stats.members[exit]
	}
	ids := []int64{}
	for id, st := range states {
		if exit != "" {
			if _, ok := members[id]; !ok {
				continue
			}
		}
		if status == "" || status == st.displayStatus() || status == st.Protection || (status == "stopped" && st.AutoStopped) {
			ids = append(ids, id)
		}
	}
	return context.WithValue(ctx, candyListIDsKey{}, ids), nil
}

// Import v1 samples for display only. Historical answers cannot cause an
// automatic isolation after upgrading. Leave v1 keys intact for rollback.
func (s *AccountTestService) importCandyHistory(ctx context.Context, accounts []Account) error {
	for len(accounts) > 0 {
		n := min(64, len(accounts))
		q := s.candyRedis.Pipeline()
		old := map[int64]*redis.StringSliceCmd{}
		for i := range accounts[:n] {
			a := &accounts[i]
			if supportsOpenAITextProbe(a, candyModel) {
				old[a.ID] = q.LRange(ctx, candyHistoryKey(a.ID), -60, -1)
			}
		}
		accounts = accounts[n:]
		if _, err := q.Exec(ctx); err != nil {
			return err
		}
		for id, rows := range old {
			if len(rows.Val()) == 0 {
				continue
			}
			for _, c := range decodeCandy(rows) {
				if c.At < time.Now().Add(-candyLifetime).Unix() {
					continue
				}
				add := func(kind string) {
					b, _ := json.Marshal(c)
					key := candyKey(kind, id)
					q.ZAddNX(ctx, key, redis.Z{Score: float64(c.At), Member: string(b)})
				}
				add("events")
				if c.valid() {
					add("valid")
					c = c.summary()
					add("bars")
				}
			}
			for kind, limit := range map[string]int64{"events": 200, "valid": candyHistoryLimit, "bars": candyHistoryLimit} {
				key := candyKey(kind, id)
				q.ZRemRangeByRank(ctx, key, 0, -limit-1)
				q.Expire(ctx, key, candyLifetime)
			}
		}
		if _, err := q.Exec(ctx); err != nil {
			return err
		}
	}
	return nil
}
