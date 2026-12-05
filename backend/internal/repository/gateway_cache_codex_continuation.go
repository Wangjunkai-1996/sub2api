package repository

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

const codexStatePrefix = "openai:codex:v1:"

func (c *gatewayCache) ReadCodexState(ctx context.Context, key string) (string, error) {
	value, err := c.rdb.Get(ctx, codexStatePrefix+key).Result()
	if errors.Is(err, redis.Nil) {
		return "", nil
	}
	return value, err
}

// A duplicate delivery must not extend an existing receipt's TTL or roll back a
// newer head. Two concurrent children remain readable even when the head forks.
var commitCodexState = redis.NewScript(`
local receipt=redis.call('GET',KEYS[1])
if receipt then
 if receipt~=ARGV[1] then return redis.error_reply('codex receipt conflict') end
 return 0
end
redis.call('SET',KEYS[1],ARGV[1],'PX',ARGV[4])
if #KEYS==2 then
 local head=redis.call('GET',KEYS[2]) or ''
 local next=ARGV[3]
 if head~=ARGV[2] then next='!' end
 redis.call('SET',KEYS[2],next,'PX',ARGV[4])
end
return 1
`)

func (c *gatewayCache) CommitCodexState(ctx context.Context, nodeKey, node, headKey, expectedHead, nextHead string, ttl time.Duration) error {
	keys := []string{codexStatePrefix + nodeKey}
	if headKey != "" {
		keys = append(keys, codexStatePrefix+headKey)
	}
	return commitCodexState.Run(ctx, c.rdb, keys, node, expectedHead, nextHead, ttl.Milliseconds()).Err()
}

// Checking an existing active fallback extends its session lifetime in one operation.
func (c *gatewayCache) CodexHTTPFallback(ctx context.Context, key string, mark bool, ttl time.Duration) (bool, error) {
	key = codexStatePrefix + key
	if mark {
		return true, c.rdb.Set(ctx, key, "1", ttl).Err()
	}
	return c.rdb.PExpire(ctx, key, ttl).Result()
}
