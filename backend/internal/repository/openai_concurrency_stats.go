package repository

import (
	"context"
	"encoding/json"
	"sort"
	"strconv"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/redis/go-redis/v9"
)

// All keys use the allocator's {acct:N} hash tag. Read leases without
// pruning or renewing them. The short ring is only read on a 429.
// One field per clock hour (24 slots), plus the last event. No request IDs.
var openAIConcurrencyObservation = redis.NewScript(`
redis.replicate_commands()
local clock = redis.call('TIME')
local sec = tonumber(clock[1])
local ms = sec*1000 + math.floor(tonumber(clock[2])/1000)
local kind, start, probe = ARGV[1], tonumber(ARGV[2]), ARGV[3]=='1'
local current = 0
if kind ~= 'success' then
    current = redis.call('ZCOUNT',KEYS[3],'('..(ms-tonumber(ARGV[6])),'+inf')
        + redis.call('ZCOUNT',KEYS[4],'('..(sec-tonumber(ARGV[7])),'+inf')
        + redis.call('ZCOUNT',KEYS[5],'('..(sec-tonumber(ARGV[8])),'+inf')
end
if kind == 'start' then
    if current == 0 then return 0 end
    local slot = sec % 60
    local raw = redis.call('HGET',KEYS[2],slot)
    local tick = raw and cjson.decode(raw) or {}
    if tick[1] ~= sec then tick = {sec,0,0} end
    tick[2] = tick[2]+1
    tick[3] = math.max(tick[3],current)
    redis.call('HSET',KEYS[2],slot,cjson.encode(tick))
    redis.call('EXPIRE',KEYS[2],60)
    return current
end
local hour = math.floor(sec/3600)
local slot = hour % 24
local raw = redis.call('HGET',KEYS[1],slot)
local h = raw and cjson.decode(raw) or {}
if h.hour ~= hour then h = {hour=hour,peak=0,limits=0,sum=0} end
h.peak = math.max(h.peak,start,current)
if kind ~= 'success' then
    local peak, starts = current, 0
    for _,v in ipairs(redis.call('HVALS',KEYS[2])) do
        local t = cjson.decode(v)
        if t[1] > sec-60 then starts = starts+t[2] end
        if t[1] > sec-10 then peak = math.max(peak,t[3]) end
    end
    h.peak = math.max(h.peak,peak)
    local event = {at_ms=ms,current=current,start=start,peak_10s=peak,starts_60s=starts,
        reason=kind,model=ARGV[4],probe=probe,retry_after_ms=tonumber(ARGV[5])}
    redis.call('HSET',KEYS[1],'last',cjson.encode(event))
    h.limits = h.limits+1
    h.sum = h.sum+current
end
-- Use identical admission-time loads on both sides of each rate.
-- Cap bucket cardinality for exceptionally large pools.
if not probe and start > 0 and (kind=='success' or kind=='transient') then
    h.bands = h.bands or {}
    local band = tostring(math.ceil(start/5))
    if not h.bands[band] then
        h.distinct = (h.distinct or 0) + 1
        if h.distinct > 100 then h.overflow = true end
    end
    if h.overflow then band = '0' end
    local b = h.bands[band] or {0,0,0}
    b[1] = b[1]+1
    if kind=='transient' then b[2]=b[2]+1 else b[3]=math.max(b[3],start) end
    h.bands[band] = b
end
redis.call('HSET',KEYS[1],slot,cjson.encode(h))
redis.call('EXPIRE',KEYS[1],86400)
return current
`)

func openAIConcurrencyStatsKey(id int64) string {
	return accountEgressBaseKey(id) + ":openai:stats"
}

func (c *concurrencyCache) ObserveOpenAIConcurrency(ctx context.Context, id int64, sample service.OpenAIConcurrencySample) (int, error) {
	key := openAIConcurrencyStatsKey(id)
	return openAIConcurrencyObservation.Run(ctx, c.observationRedis, []string{key, key + ":starts", accountEgressTotalKey(id), accountEgressLegacyRegularKey(id), accountEgressLegacyLiveKey(id)},
		sample.Kind, sample.Start, sample.Probe, sample.Model, sample.RetryAfterMS, service.AccountEgressLeaseTTL.Milliseconds(), c.slotTTLSeconds, liveLeaseTTLSeconds).Int()
}

func (c *concurrencyCache) GetOpenAIConcurrencyStatsBatch(ctx context.Context, ids []int64) (map[int64]*service.OpenAIConcurrencyStats, error) {
	pipe := c.rdb.Pipeline()
	clock := pipe.Time(ctx)
	cmds := make(map[int64]*redis.MapStringStringCmd, len(ids))
	for _, id := range ids {
		cmds[id] = pipe.HGetAll(ctx, openAIConcurrencyStatsKey(id))
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	result := make(map[int64]*service.OpenAIConcurrencyStats, len(ids))
	for id, cmd := range cmds {
		if stats := summarizeOpenAIConcurrency(clock.Val(), cmd.Val()); stats != nil {
			result[id] = stats
		}
	}
	return result, nil
}

func summarizeOpenAIConcurrency(now time.Time, fields map[string]string) *service.OpenAIConcurrencyStats {
	hour := now.Unix() / 3600
	stats := &service.OpenAIConcurrencyStats{}
	type band struct{ samples, limits, peak int }
	bands := make(map[int]band)
	sum := 0
	for slot, raw := range fields {
		if slot == "last" {
			var event service.OpenAIConcurrencyLimit
			if json.Unmarshal([]byte(raw), &event) == nil && event.AtMS/3600000 > hour-24 && event.AtMS <= now.UnixMilli() {
				stats.Last = &event
			}
			continue
		}
		var h struct {
			Hour              int64
			Peak, Limits, Sum int
			Bands             map[int][3]int
		}
		if json.Unmarshal([]byte(raw), &h) != nil || h.Hour <= hour-24 || h.Hour > hour || strconv.FormatInt(h.Hour%24, 10) != slot {
			continue
		}
		stats.Peak = max(stats.Peak, h.Peak)
		stats.Limits += h.Limits
		sum += h.Sum
		for index, v := range h.Bands {
			b := bands[index]
			b.samples += v[0]
			b.limits += v[1]
			b.peak = max(b.peak, v[2])
			bands[index] = b
			stats.Samples += v[0]
		}
	}
	if stats.Limits == 0 && stats.Samples == 0 {
		return nil
	}
	if stats.Limits > 0 {
		stats.Average = float64(sum) / float64(stats.Limits)
	}
	// Band 0 indicates overflow. A higher, quiet band cannot override an already risky lower one.
	indices := make([]int, 0, len(bands))
	for index := range bands {
		indices = append(indices, index)
	}
	sort.Ints(indices)
	for _, index := range indices {
		b := bands[index]
		if index == 0 || (b.limits*100 > b.samples && (b.samples >= 100 || b.limits >= 3)) {
			break
		}
		if b.samples >= 100 {
			stats.Recommended = b.peak
			stats.RecommendedSamples = b.samples
			stats.RecommendedLimits = b.limits
		}
	}
	return stats
}
