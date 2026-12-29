package repository

import (
	"context"
	"errors"
	"strconv"
	"strings"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/redis/go-redis/v9"
)

func wsRouteKeys(group int64, k service.OpenAIWSSessionRouteKeys) []string {
	keys := []string{buildSessionKey(group, k.Account), buildSessionKey(group, k.Route), buildSessionKey(group, k.Revision)}
	if k.OwnerWindow != "" {
		keys = append(keys, buildOpenAIResponsesSessionWindowKey(group, k.OwnerWindow))
	}
	return keys
}

func (c *gatewayCache) ReadOpenAIWSSessionRoute(ctx context.Context, group int64, k service.OpenAIWSSessionRouteKeys) (service.OpenAIWSSessionRoute, error) {
	var r service.OpenAIWSSessionRoute
	values, err := c.rdb.MGet(ctx, wsRouteKeys(group, k)...).Result()
	if err != nil {
		return r, err
	}
	if k.OwnerWindow != "" {
		r.Owner, _ = values[3].(string)
	}
	r.Revision, _ = values[2].(string)
	if values[0] == nil && values[1] == nil && (r.Revision == "" || strings.HasPrefix(r.Revision, "unconfirmed/")) {
		return r, nil
	}
	a, _ := values[0].(string)
	b, _ := values[1].(string)
	r.AccountID, _ = strconv.ParseInt(a, 10, 64)
	r.RouteID, _ = strconv.ParseInt(b, 10, 64)
	// Older conditional invalidations deleted just the account. Preserve that
	// orphan in the comparison, but never treat it as a confirmed binding.
	if r.RouteID <= 0 || (r.AccountID <= 0 && (values[0] != nil || r.Revision != "")) {
		return r, errors.New("incomplete websocket session route")
	}
	return r, nil
}

// Compare the exact snapshot, including the existing preemption owner. IDs
// remain strings because Redis Lua numbers cannot represent every int64.
var wsRouteSwap = redis.NewScript(`
for i=1,#KEYS do
 if (redis.call('GET',KEYS[i]) or '') ~= ARGV[i] then return 0 end
end
if #KEYS == 4 then redis.call('SET',KEYS[4],ARGV[8],'PX',ARGV[10]) end
if ARGV[1] ~= ARGV[5] or ARGV[2] ~= ARGV[6] or ARGV[3] ~= ARGV[7] then
 for i=1,3 do
  if ARGV[i+4] == '' then redis.call('DEL',KEYS[i])
  else redis.call('SET',KEYS[i],ARGV[i+4],'PX',ARGV[9]) end
 end
end
return 1
`)

func (c *gatewayCache) CompareAndSwapOpenAIWSSessionRoute(ctx context.Context, group int64, k service.OpenAIWSSessionRouteKeys, old, next service.OpenAIWSSessionRoute, ttl time.Duration) (bool, error) {
	if ttl.Milliseconds() <= 0 || (k.OwnerWindow != "" && next.Owner == "") {
		return false, errors.New("invalid websocket route update")
	}
	id := func(n int64) string {
		if n == 0 {
			return ""
		}
		return strconv.FormatInt(n, 10)
	}
	return wsRouteSwap.Run(ctx, c.rdb, wsRouteKeys(group, k),
		id(old.AccountID), id(old.RouteID), old.Revision, old.Owner,
		id(next.AccountID), id(next.RouteID), next.Revision, next.Owner,
		ttl.Milliseconds(), service.OpenAIWSRouteOwnerTTL.Milliseconds()).Bool()
}
