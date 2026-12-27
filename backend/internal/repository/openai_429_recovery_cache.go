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
local current = redis.call('HGET', key, 'generation')
local retention = 86400000
local accountWide = ARGV[6] == 'true'

if op == 'acquire' then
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
    end
    redis.call('HSET', key, 'generation', nextGeneration, 'round', round, 'until', now + delay)
    redis.call('HDEL', key, 'probe', 'probe_until')
    redis.call('PEXPIRE', key, math.max(retention, delay + retention))
    return 1
end
if not ownsProbe then return 0 end
if op == 'accept' then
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

func (c *concurrencyCache) AcquireOpenAI429Attempt(ctx context.Context, accountID int64, model, token string, ttl time.Duration) (service.OpenAI429Admission, error) {
	values, err := openAI429RecoveryScript.Run(ctx, c.rdb, []string{openAI429RecoveryKey(accountID, model)}, "acquire", "", token, "", ttl.Milliseconds()).Slice()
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
	result, err := openAI429RecoveryScript.Run(ctx, c.rdb, []string{openAI429RecoveryKey(accountID, model)}, operation, generation, token, nextGeneration, strconv.FormatInt(duration.Milliseconds(), 10), strconv.FormatBool(strings.TrimSpace(model) == "")).Int64()
	return result == 1, err
}

// One read-only pipeline for the visible page. Never return probe tokens or generations.
func (c *concurrencyCache) GetOpenAI429RecoveryBatch(ctx context.Context, ids []int64) (map[int64]*service.OpenAI429Status, error) {
	statuses, _, err := c.readOpenAI429Recovery(ctx, ids, true)
	return statuses, err
}

// GetSkydiveRetryAfter uses the full shared deadline and Redis clock. A short
// OAuth recovery round can allow one earlier probe on ordinary requests, but
// that must not start a new media session before the indicated wait expires.
func (c *concurrencyCache) GetSkydiveRetryAfter(ctx context.Context, id int64) (time.Duration, error) {
	statuses, now, err := c.readOpenAI429Recovery(ctx, []int64{id}, false)
	if err != nil {
		return 0, err
	}
	status := statuses[id]
	if status == nil || (status.Phase != "cooldown" && status.Phase != "probing") {
		return 0, nil
	}
	return time.Duration(status.UntilMS-now) * time.Millisecond, nil
}

func (c *concurrencyCache) readOpenAI429Recovery(ctx context.Context, ids []int64, allowEarly bool) (map[int64]*service.OpenAI429Status, int64, error) {
	pipe := c.rdb.Pipeline()
	clock := pipe.Time(ctx)
	cmds := make(map[int64]*redis.SliceCmd, len(ids))
	for _, id := range ids {
		cmds[id] = pipe.HMGet(ctx, openAI429RecoveryKey(id, ""), "until", "early_at", "probe_until", "ramp_until", "early_for")
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil, 0, err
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
		if allowEarly && early > 0 && early < until && millis(4) == until {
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
	return result, now, nil
}
