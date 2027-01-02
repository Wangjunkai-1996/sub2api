package service

import (
	"context"
	"encoding/json"
	"reflect"
	"slices"
	"sort"
	"time"

	"github.com/redis/go-redis/v9"
)

const candyPolicyKey = "account:candy:policy"

// Immutable, group-scoped snapshot. A stale or unavailable snapshot adds no
// exclusions. The gateway never fetches per-account history on the hot path.
type candyPolicy struct {
	Mode      string
	Shared    bool
	Groups    map[int64]map[int64]int64 // group -> account -> first protection time
	Suspects  map[int64]map[int64]bool
	PlusStale map[int64]map[int64]bool `json:",omitempty"`
	Alerts    []int64
	Until     int64
}

func (s *AccountTestService) invalidateCandyPolicy(ctx context.Context) error {
	if s.openaiGatewayService != nil {
		s.openaiGatewayService.candyPolicy.Store(nil)
	}
	if s.candyRedis != nil {
		_, err := s.candyRedis.TxPipelined(ctx, func(q redis.Pipeliner) error {
			q.Del(ctx, candyPolicyKey)
			q.Set(ctx, candyDirty, 1, candyLifetime)
			return nil
		})
		return err
	}
	return nil
}

func (s *AccountTestService) loadCandyPolicy(ctx context.Context) *candyPolicy {
	var v candyPolicy
	b, err := s.candyRedis.Get(ctx, candyPolicyKey).Bytes()
	if err != nil || json.Unmarshal(b, &v) != nil || v.Until <= time.Now().Unix() {
		return nil
	}
	return &v
}

func (s *AccountTestService) refreshCandyPolicy(ctx context.Context) {
	if s.openaiGatewayService != nil && ctx.Err() == nil {
		s.openaiGatewayService.candyPolicy.Store(s.loadCandyPolicy(ctx))
	}
}

func (s *AccountTestService) publishCandyPolicy(ctx context.Context, accounts []Account, states map[int64]CandyState, p CandySettings, now time.Time) error {
	shared := s.cfg.UsesSharedSimpleModePool()
	policy := buildCandyPolicy(accounts, states, p, s.loadCandyPolicy(ctx), shared, now.Unix())
	data, err := json.Marshal(policy)
	if err != nil {
		return err
	}
	// A settings change or a recovery racing this scan must not republish a
	// stale exclusion. Its dirty marker triggers another scan next tick.
	return s.candyRedis.Watch(ctx, func(tx *redis.Tx) error {
		dirty, err := tx.Exists(ctx, candyDirty).Result()
		if err != nil || dirty != 0 {
			return err
		}
		current, err := s.CandySettings(ctx)
		if err != nil || !reflect.DeepEqual(current, p) {
			return err
		}
		_, err = tx.TxPipelined(ctx, func(q redis.Pipeliner) error {
			q.Set(ctx, candyPolicyKey, data, 4*time.Minute)
			return nil
		})
		return err
	}, candyDirty)
}

func buildCandyPolicy(accounts []Account, states map[int64]CandyState, p CandySettings, prev *candyPolicy, shared bool, now int64) *candyPolicy {
	result := &candyPolicy{Mode: p.Mode, Shared: shared, Until: now + 240, Groups: make(map[int64]map[int64]int64), Suspects: make(map[int64]map[int64]bool)}
	result.PlusStale = map[int64]map[int64]bool{}
	pools := p.plusPools()
	late := map[int64][]int64{}
	availableForPlus := map[int64]int{}
	totals := map[int64]int{}
	bad := map[int64][]int64{}
	cooling := map[int64]map[int64]int64{}
	for i := range accounts {
		a := &accounts[i]
		st, ok := states[a.ID]
		if !ok || !a.IsModelSupported(candyModel) {
			continue
		}
		available := a.IsSchedulable()
		if !available && !(a.IsRateLimited() && p.Enabled && prev != nil && prev.Mode == p.Mode && st.Since != 0) {
			continue
		}
		groups := a.GroupIDs
		if shared || len(groups) == 0 {
			groups = []int64{0}
		}
		model := a.GetMappedModel(candyModel)
		if a.IsOpenAIOAuth() {
			model = normalizeOpenAIModelForUpstream(a, model)
		}
		for _, g := range groups {
			if !available {
				// Preserve existing protections, but cooling accounts do not
				// count toward capacity or consume a new isolation slot.
				if since := prev.Groups[g][a.ID]; since >= st.Since && st.Model == model {
					if cooling[g] == nil {
						cooling[g] = map[int64]int64{}
					}
					cooling[g][a.ID] = since
				}
				continue
			}
			totals[g]++
			if p.Enabled && !slices.Contains(pools, g) && !st.ReviewPending && st.Since == 0 && st.Status != "suspect" && st.PlusHeldAt == 0 {
				availableForPlus[g]++
				if singleSlotPlus(a) && st.Model == model && st.plusLateness(p, now) > 0 {
					late[g] = append(late[g], a.ID)
				}
			}
			if p.Enabled && p.Mode != "monitor" && st.Status == "suspect" && st.Model == model {
				if result.Suspects[g] == nil {
					result.Suspects[g] = map[int64]bool{}
				}
				result.Suspects[g][a.ID] = true
			}
			if st.Since != 0 && st.Model == model {
				bad[g] = append(bad[g], a.ID)
			}
		}
	}
	for g, ids := range bad {
		var old map[int64]int64
		if prev != nil && prev.Mode == p.Mode {
			old = prev.Groups[g]
		}
		n := totals[g]
		recent := 0
		for _, id := range ids {
			if now-states[id].Since <= 600 {
				recent++
			}
		}
		burst := p.BurstGuard && n >= 5 && recent*100 >= n*30
		if burst {
			result.Alerts = append(result.Alerts, g)
		}
		if !p.Enabled || p.Mode == "monitor" {
			continue
		}
		limit := len(ids)
		if p.Mode == "isolate" {
			limit = min(limit, n*p.MaxPercent/100, n-p.MinAvailable)
		}
		sort.Slice(ids, func(i, j int) bool {
			x, y := ids[i], ids[j]
			if (old[x] > 0) != (old[y] > 0) {
				return old[x] > 0
			}
			if states[x].Since != states[y].Since {
				return states[x].Since < states[y].Since
			}
			return x < y
		})
		for _, id := range ids {
			if len(result.Groups[g]) >= limit {
				break
			}
			since := old[id]
			if since < states[id].Since {
				if burst && p.Mode == "isolate" {
					continue
				}
				since = now
			}
			if result.Groups[g] == nil {
				result.Groups[g] = make(map[int64]int64)
			}
			result.Groups[g][id] = since
		}
	}
	result.protectLatePlus(late, availableForPlus, states, p, now)
	sort.Slice(result.Alerts, func(i, j int) bool { return result.Alerts[i] < result.Alerts[j] })
	for g, ids := range cooling {
		if result.Groups[g] == nil {
			result.Groups[g] = ids
		} else {
			for id, at := range ids {
				result.Groups[g][id] = at
			}
		}
	}
	return result
}

func (s *OpenAIGatewayService) candyTextRequest(ctx context.Context, group *int64, model, platform, previous string, movable bool, capability OpenAIEndpointCapability, image OpenAIImagesCapability) bool {
	if model != candyModel || image != "" || NormalizeOpenAICompatiblePlatform(platform) != PlatformOpenAI {
		return false
	}
	switch capability {
	case "", OpenAIEndpointCapabilityResponses, OpenAIEndpointCapabilityChatCompletions:
	default:
		return false
	}
	if _, isImage := openAIImageSizeRoutingFromContext(ctx); isImage {
		return false
	}
	if previous == "" {
		return true
	}
	if !movable {
		return false
	}
	marker, err := s.inspectOpenAIMovableResponseEgressMarkers(ctx, group, previous)
	return err == nil && !marker.HasEgressBinding
}

// Hard exclusions survive the capacity fallback. Suspects and demoted
// accounts remain available as a last resort, subject to the 429 gate.
func (s *OpenAIGatewayService) candyGroupExclusions(group *int64) (hard, soft map[int64]struct{}) {
	p := s.candyPolicy.Load()
	if p == nil || p.Until <= time.Now().Unix() || (p.Mode != "demote" && p.Mode != "isolate" && p.Mode != "monitor") {
		return nil, nil
	}
	g := derefGroupID(group)
	if p.Shared {
		g = 0
	}
	if p.Mode != "monitor" && len(p.Groups[g]) > 0 {
		ids := make(map[int64]struct{}, len(p.Groups[g]))
		for id := range p.Groups[g] {
			ids[id] = struct{}{}
		}
		if p.Mode == "isolate" {
			hard = ids
		} else {
			soft = ids
		}
	}
	if len(p.PlusStale[g]) > 0 {
		if hard == nil {
			hard = make(map[int64]struct{})
		}
		for id := range p.PlusStale[g] {
			hard[id] = struct{}{}
		}
	}
	if len(p.Suspects[g]) > 0 {
		if soft == nil {
			soft = make(map[int64]struct{})
		}
		for id := range p.Suspects[g] {
			soft[id] = struct{}{}
		}
	}
	return hard, soft
}
