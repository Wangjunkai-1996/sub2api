package repository

import (
	"context"
	"strconv"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/redis/go-redis/v9"
)

const (
	plusRecentPrefix  = "openai:plus:recent:"
	plusOwnerPrefix   = "openai:plus:owner:"
	plusPausePrefix   = "openai:plus:pause:"
	plusHistoryTTL    = 5 * time.Minute
	plusProtectionTTL = 15 * time.Second
	plusPressureTTL   = 30 * time.Second
)

var _ service.OpenAIPlusAffinityCache = (*gatewayCache)(nil)

// Each account has one short-lived owner across groups. When a session changes
// accounts, release its old preference only if it hasn't already been borrowed.
// Keep independent timestamps for the three latest distinct successful accounts.
var rememberPlusAccount = redis.NewScript(`
local old = redis.call('ZREVRANGE', KEYS[1], 0, 0, 'WITHSCORES')
local score = tonumber(ARGV[3])
if old[1] then
  if tonumber(old[2]) > score then return 0 end
  if old[1] ~= ARGV[2] then
    local previous = ARGV[6] .. old[1]
    if redis.call('GET', previous) == ARGV[1] then redis.call('DEL', previous) end
  end
end
redis.call('ZADD', KEYS[1], ARGV[3], ARGV[2])
redis.call('ZREMRANGEBYRANK', KEYS[1], 0, -4)
redis.call('EXPIRE', KEYS[1], ARGV[4])
redis.call('SET', KEYS[2], ARGV[1], 'EX', ARGV[5])
return 1
`)

func (c *gatewayCache) RememberOpenAIPlusAccount(ctx context.Context, session string, accountID int64) error {
	id := strconv.FormatInt(accountID, 10)
	return rememberPlusAccount.Run(ctx, c.rdb, []string{plusRecentPrefix + session, plusOwnerPrefix + id},
		session, id, time.Now().UnixMicro(), int(plusHistoryTTL/time.Second), int(plusProtectionTTL/time.Second), plusOwnerPrefix).Err()
}

func (c *gatewayCache) PauseOpenAIPlusProtection(ctx context.Context, groupID int64) error {
	return c.rdb.Set(ctx, plusPausePrefix+strconv.FormatInt(groupID, 10), 1, plusPressureTTL).Err()
}

func (c *gatewayCache) LoadOpenAIPlusAffinity(ctx context.Context, groupID int64, session string, ids []int64) (service.OpenAIPlusAffinity, error) {
	var prefs service.OpenAIPlusAffinity
	// One round trip per subscription pool, including when it has hundreds of accounts.
	keys := make([]string, 1, len(ids)+1)
	keys[0] = plusPausePrefix + strconv.FormatInt(groupID, 10)
	for _, id := range ids {
		keys = append(keys, plusOwnerPrefix+strconv.FormatInt(id, 10))
	}
	pipe := c.rdb.Pipeline()
	owners := pipe.MGet(ctx, keys...)
	var recent *redis.StringSliceCmd
	if session != "" {
		recent = pipe.ZRevRangeByScore(ctx, plusRecentPrefix+session, &redis.ZRangeBy{
			Min: "(" + strconv.FormatInt(time.Now().Add(-plusHistoryTTL).UnixMicro(), 10), Max: "+inf", Count: 3,
		})
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return prefs, err
	}
	if recent != nil {
		for _, raw := range recent.Val() {
			if id, err := strconv.ParseInt(raw, 10, 64); err == nil && id > 0 {
				prefs.Recent = append(prefs.Recent, id)
			}
		}
	}
	if values := owners.Val(); values[0] == nil {
		for i, owner := range values[1:] {
			if owner != nil && owner != session {
				if prefs.Protected == nil {
					prefs.Protected = make(map[int64]bool)
				}
				prefs.Protected[ids[i]] = true
			}
		}
	}
	return prefs, nil
}
