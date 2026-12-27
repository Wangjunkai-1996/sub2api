package service

import (
	"context"
	"encoding/json"
	"reflect"
	"sort"
	"time"

	"github.com/redis/go-redis/v9"
)

const candyPolicyKey = "account:candy:policy"

// Immutable, group-scoped snapshot. A stale or unavailable snapshot adds no
// exclusions. The gateway never fetches per-account history on the hot path.
type candyPolicy struct {
	Mode   string
	Shared bool
	Groups map[int64]map[int64]int64 // group -> account -> first protection time
	Alerts []int64
	Until  int64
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
	result := &candyPolicy{Mode: p.Mode, Shared: shared, Until: now + 240, Groups: make(map[int64]map[int64]int64)}
	totals := map[int64]int{}
	bad := map[int64][]int64{}
	for i := range accounts {
		a := &accounts[i]
		st, ok := states[a.ID]
		if !ok || !a.IsSchedulable() || !a.IsModelSupported(candyModel) {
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
			totals[g]++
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
	sort.Slice(result.Alerts, func(i, j int) bool { return result.Alerts[i] < result.Alerts[j] })
	return result
}

func (s *OpenAIGatewayService) candyExclusions(ctx context.Context, group *int64, model, platform, previous string, movable bool, capability OpenAIEndpointCapability, image OpenAIImagesCapability) (map[int64]int64, bool) {
	p := s.candyPolicy.Load()
	if p == nil || p.Until <= time.Now().Unix() || (p.Mode != "demote" && p.Mode != "isolate") ||
		model != candyModel || image != "" || NormalizeOpenAICompatiblePlatform(platform) != PlatformOpenAI {
		return nil, false
	}
	switch capability {
	case "", OpenAIEndpointCapabilityResponses, OpenAIEndpointCapabilityChatCompletions:
	default:
		return nil, false
	}
	g := derefGroupID(group)
	if p.Shared {
		g = 0
	}
	ids := p.Groups[g]
	// Responses image tools also use a text model as their outer request.
	if _, isImage := openAIImageSizeRoutingFromContext(ctx); isImage {
		return nil, false
	}
	if len(ids) > 0 && previous != "" {
		if !movable {
			return nil, false
		}
		marker, err := s.inspectOpenAIMovableResponseEgressMarkers(ctx, group, previous)
		if err != nil || marker.HasEgressBinding {
			return nil, false
		}
	}
	return ids, p.Mode == "demote"
}
