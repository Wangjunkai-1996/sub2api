package repository

import (
	"context"
	"crypto/sha256"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/redis/go-redis/v9"
)

// One hash holds the generation, cooldown round and probe token. Redis time
// and a single script make admission and state changes atomic across instances.
var openAI429RecoveryScript = redis.NewScript(`
redis.replicate_commands()
local key = KEYS[1]
local op = ARGV[1]
local generation = ARGV[2]
local token = ARGV[3]
local nextGeneration = ARGV[4]
local duration = tonumber(ARGV[5])
local clock = redis.call('TIME')
local now = tonumber(clock[1]) * 1000 + math.floor(tonumber(clock[2]) / 1000)
local retention = 86400000
local accountWide = ARGV[6] == 'true'

-- Same Redis hash slot, separate expiry. A normal probe may clear 'until'
-- and refresh its 24h retention even while a longer media hint is active.
local function holdMedia(ms)
    if ms > 0 and now + ms > tonumber(redis.call('GET', KEYS[2]) or '0') then
        redis.call('SET', KEYS[2], now + ms, 'PX', ms)
    end
end
if op == 'media_hold' then
    -- A real signaling 429 remains binding on media even if an earlier
    -- concurrent request advanced the shared generation.
    holdMedia(duration)
    return 1
end
local current = redis.call('HGET', key, 'generation')
if op == 'media_wait' or op == 'media_acquire' then
    local state = redis.call('HMGET', key, 'until', 'probe_until')
    local deadline = math.max(tonumber(state[1] or '0'), tonumber(state[2] or '0'),
        tonumber(redis.call('GET', KEYS[2]) or '0'))
    local wait = math.max(0, deadline - now)
    -- Never turn a corrupted or unrepresentable delay into a negative
    -- Go duration (floor(MaxInt64 / time.Millisecond)).
    if wait > 9223372036854 then return redis.error_reply('invalid media delay') end
    if op == 'media_wait' then return wait end
    -- Recheck inside the same script that claims the probe. Do not spend
    -- the text-only early opportunity, even if readiness just succeeded.
    if wait > 0 then return {0, current or token, 0, wait} end
end

if op == 'acquire' or op == 'media_acquire' then
    if not current then
        current = token
        redis.call('HSET', key, 'generation', current, 'round', 0, 'until', 0)
        redis.call('PEXPIRE', key, retention)
    end
    local state = redis.call('HMGET', key, 'until', 'early_at', 'ramp_until', 'next_at')
    local untilAt = tonumber(state[1]) or 0
    if untilAt == 0 then
        -- Pace new starts across instances, without queuing requests or accumulating burst credits.
        local rampUntil = tonumber(state[3]) or 0
        if rampUntil > now then
            local nextAt = tonumber(state[4]) or 0
            if nextAt > now then return {0, current, 0, nextAt - now} end
            local spacing = rampUntil - now > 10000 and 1000 or 500
            redis.call('HSET', key, 'next_at', now + spacing)
        end
        return {1, current, 0, 0}
    end
    local probeUntil = tonumber(redis.call('HGET', key, 'probe_until') or '0')
    if probeUntil > now then return {0, current, 0, probeUntil - now} end
    -- Older slots can replace the deadline without clearing our extra fields.
    local eligibleAt = untilAt
    if state[2] and redis.call('HGET', key, 'early_for') == state[1] then
        eligibleAt = tonumber(state[2]) or untilAt
    end
    if eligibleAt > now then return {0, current, 0, eligibleAt - now} end
    -- Consume the single early opportunity even if this probe is cancelled.
    if state[2] then redis.call('HDEL', key, 'early_at', 'early_for') end
    redis.call('HSET', key, 'probe', token, 'probe_until', now + duration)
    redis.call('PEXPIRE', key, retention)
    return {1, current, 1, 0}
end

if not current or current ~= generation then return 0 end
local untilAt = tonumber(redis.call('HGET', key, 'until') or '0')
local probe = redis.call('HGET', key, 'probe')
local probeUntil = tonumber(redis.call('HGET', key, 'probe_until') or '0')
local ownsProbe = probe == token and probeUntil > now

if op == 'fail' then
    if untilAt ~= 0 and not ownsProbe then return 0 end
    local round = math.min(4, tonumber(redis.call('HGET', key, 'round') or '0') + 1)
    local delays = accountWide and {1000, 2000, 4000, 8000} or {2000, 4000, 8000, 15000}
    local delay = math.max(delays[round], duration, untilAt - now)
    redis.call('HDEL', key, 'early_at', 'early_for', 'ramp_until', 'next_at')
    -- Only transient account-wide 429s with short hints get one early probe.
    -- Keep the original deadline for a failed, lost or abandoned probe.
    if accountWide and round == 1 and duration > 10000 and duration <= 60000 then
        redis.call('HSET', key, 'early_at', now + 10000, 'early_for', now + delay)
        -- Invalid media state must block media, never strand a text probe.
        pcall(holdMedia, delay)
    end
    redis.call('HSET', key, 'generation', nextGeneration, 'round', round, 'until', now + delay)
    redis.call('HDEL', key, 'probe', 'probe_until')
    redis.call('PEXPIRE', key, math.max(retention, delay + retention))
    return 1
end
if not ownsProbe then return 0 end
if op == 'accept' then
    -- An older instance may have opened this round without the media key.
    if accountWide and untilAt > now then pcall(holdMedia, untilAt - now) end
    redis.call('HSET', key, 'generation', nextGeneration, 'round', 0, 'until', 0)
    redis.call('HDEL', key, 'probe', 'probe_until')
    if accountWide then
        redis.call('HSET', key, 'ramp_until', now + 15000, 'next_at', now)
    end
    redis.call('PEXPIRE', key, retention)
    return 1
end
if op == 'refresh' then
    redis.call('HSET', key, 'probe_until', now + duration)
    redis.call('PEXPIRE', key, retention)
    return 1
end
if op == 'release' then
    redis.call('HDEL', key, 'probe', 'probe_until')
    return 1
end
return 0
`)

var _ service.OpenAI429RecoveryCache = (*concurrencyCache)(nil)

func openAI429RecoveryKey(accountID int64, model string) string {
	modelHash := sha256.Sum256([]byte(strings.TrimSpace(model)))
	return fmt.Sprintf("concurrency:openai_429:{%d}:%x", accountID, modelHash[:])
}

func openAI429RecoveryKeys(accountID int64, model string) []string {
	key := openAI429RecoveryKey(accountID, model)
	return []string{key, key + ":skydive"}
}

func (c *concurrencyCache) AcquireOpenAI429Attempt(ctx context.Context, accountID int64, model, token string, ttl time.Duration) (service.OpenAI429Admission, error) {
	op := "acquire"
	if model == "" && service.IsSkydiveLeaseAdmission(ctx) {
		op = "media_acquire"
	}
	keys := []string{openAI429RecoveryKey(accountID, model)}
	if op == "media_acquire" {
		keys = append(keys, keys[0]+":skydive")
	}
	values, err := openAI429RecoveryScript.Run(ctx, c.rdb, keys, op, "", token, "", ttl.Milliseconds()).Slice()
	if err != nil {
		return service.OpenAI429Admission{}, err
	}
	if len(values) != 4 {
		return service.OpenAI429Admission{}, fmt.Errorf("invalid openai 429 admission result")
	}
	allowed, allowedOK := values[0].(int64)
	generation, generationOK := values[1].(string)
	probe, probeOK := values[2].(int64)
	wait, waitOK := values[3].(int64)
	if !allowedOK || !generationOK || !probeOK || !waitOK || generation == "" {
		return service.OpenAI429Admission{}, fmt.Errorf("invalid openai 429 admission fields")
	}
	return service.OpenAI429Admission{Allowed: allowed == 1, Generation: generation, Probe: probe == 1, RetryAfter: time.Duration(wait) * time.Millisecond}, nil
}

func (c *concurrencyCache) FailOpenAI429Attempt(ctx context.Context, accountID int64, model, generation, token, nextGeneration string, retryAfter time.Duration) (bool, error) {
	return c.updateOpenAI429Recovery(ctx, accountID, model, "fail", generation, token, nextGeneration, retryAfter)
}

func (c *concurrencyCache) AcceptOpenAI429Attempt(ctx context.Context, accountID int64, model, generation, token, nextGeneration string) (bool, error) {
	return c.updateOpenAI429Recovery(ctx, accountID, model, "accept", generation, token, nextGeneration, 0)
}

func (c *concurrencyCache) RefreshOpenAI429Probe(ctx context.Context, accountID int64, model, generation, token string, ttl time.Duration) (bool, error) {
	return c.updateOpenAI429Recovery(ctx, accountID, model, "refresh", generation, token, "", ttl)
}

func (c *concurrencyCache) ReleaseOpenAI429Probe(ctx context.Context, accountID int64, model, generation, token string) (bool, error) {
	return c.updateOpenAI429Recovery(ctx, accountID, model, "release", generation, token, "", 0)
}

func (c *concurrencyCache) updateOpenAI429Recovery(ctx context.Context, accountID int64, model, operation, generation, token, nextGeneration string, duration time.Duration) (bool, error) {
	keys := []string{openAI429RecoveryKey(accountID, model)}
	ms := duration.Milliseconds()
	if strings.TrimSpace(model) == "" && (operation == "accept" || (operation == "fail" && ms > 10000 && ms <= 60000)) {
		keys = append(keys, keys[0]+":skydive")
	}
	result, err := openAI429RecoveryScript.Run(ctx, c.rdb, keys, operation, generation, token, nextGeneration, strconv.FormatInt(duration.Milliseconds(), 10), strconv.FormatBool(strings.TrimSpace(model) == "")).Int64()
	return result == 1, err
}

// RecordSkydiveRetryAfter only bounds new media leases. Never change the
// shared generation, round, probe owner, ramp, or ordinary account TTL.
func (c *concurrencyCache) RecordSkydiveRetryAfter(ctx context.Context, id int64, delay time.Duration) error {
	if delay <= 0 {
		return nil
	}
	ms := 1 + (delay - 1).Milliseconds()
	return openAI429RecoveryScript.Run(ctx, c.rdb, openAI429RecoveryKeys(id, ""), "media_hold", "", "", "", ms).Err()
}

// GetSkydiveRetryAfter uses the same Redis clock and deadlines as admission,
// without creating a key, claiming a probe or extending a lease.
func (c *concurrencyCache) GetSkydiveRetryAfter(ctx context.Context, id int64) (time.Duration, error) {
	ms, err := openAI429RecoveryScript.Run(ctx, c.rdb, openAI429RecoveryKeys(id, ""), "media_wait").Int64()
	if err != nil {
		return 0, err
	}
	return time.Duration(ms) * time.Millisecond, nil
}

// One read-only pipeline for the visible page. Never return probe tokens or generations.
func (c *concurrencyCache) GetOpenAI429RecoveryBatch(ctx context.Context, ids []int64) (map[int64]*service.OpenAI429Status, error) {
	pipe := c.rdb.Pipeline()
	clock := pipe.Time(ctx)
	cmds := make(map[int64]*redis.SliceCmd, len(ids))
	for _, id := range ids {
		cmds[id] = pipe.HMGet(ctx, openAI429RecoveryKey(id, ""), "until", "early_at", "probe_until", "ramp_until", "early_for")
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, err
	}
	now := clock.Val().UnixMilli()
	result := make(map[int64]*service.OpenAI429Status)
	for id, cmd := range cmds {
		values := cmd.Val()
		millis := func(index int) int64 {
			raw, _ := values[index].(string)
			ms, _ := strconv.ParseInt(raw, 10, 64)
			return ms
		}
		until, early, probe, ramp := millis(0), millis(1), millis(2), millis(3)
		if early > 0 && early < until && millis(4) == until {
			until = early
		}
		switch {
		case until > 0 && probe > now:
			result[id] = &service.OpenAI429Status{Phase: "probing", UntilMS: probe}
		case until > now:
			result[id] = &service.OpenAI429Status{Phase: "cooldown", UntilMS: until}
		case until > 0:
			result[id] = &service.OpenAI429Status{Phase: "pending"}
		case ramp > now:
			result[id] = &service.OpenAI429Status{Phase: "ramping", UntilMS: ramp}
		}
	}
	return result, nil
}
