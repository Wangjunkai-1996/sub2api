//go:build unit

package handler

import (
	"net/http"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
)

func TestOpenAIResponsesPlusAffinity(t *testing.T) {
	service.EnableOpenAIWeightedSchedulerForTest(t, true)
	server := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: server.Addr()})
	t.Cleanup(func() { _ = rdb.Close() })
	accounts := []service.Account{}
	for _, id := range []int64{1, 2} {
		accounts = append(accounts, service.Account{
			ID: id, GroupIDs: []int64{3132}, Platform: service.PlatformOpenAI, Type: service.AccountTypeOAuth,
			Status: service.StatusActive, Schedulable: true, Priority: int(id), Concurrency: 1,
			Credentials: map[string]any{"plan_type": "plus", "access_token": "test"},
		})
	}
	upstream := newAstraProCapturedUpstream(astra200(), astra200(), astra200(), astra200(), astra200())
	cfg := &config.Config{RunMode: config.RunModeSimple}
	cfg.Gateway.OpenAIWS.LBTopK = 1
	cfg.Gateway.OpenAIWS.SchedulerScoreWeights.Priority = 1
	slots := service.NewConcurrencyService(repository.NewConcurrencyCache(rdb, 15, 120))
	billing := service.NewBillingCacheService(nil, nil, nil, nil, nil, nil, cfg, nil)
	t.Cleanup(billing.Stop)
	gateway := service.NewOpenAIGatewayService(openAIImagesFailoverAccountRepo{accounts: accounts}, nil, nil, nil, nil, nil, repository.NewGatewayCache(rdb),
		cfg, nil, slots, nil, nil, billing, upstream, nil, nil, nil, nil, nil, nil, nil, nil)
	h := NewOpenAIGatewayHandler(gateway, slots, billing, service.NewAPIKeyService(nil, nil, nil, nil, nil, nil, cfg), nil, nil, nil, nil, cfg)
	turn := func(session string) {
		t.Helper()
		c, rec := newAstraProFailoverContext(t, astraProRequestBody)
		c.Request.Header.Set("Session-Id", session)
		h.Responses(c)
		require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
	}
	turn("A")
	turn("B") // despite Top-K=1 and higher priority of account 1
	turn("A") // immediately available to its original owner
	server.FastForward(15 * time.Second)
	turn("B") // protection expired, recent Plus still wins over priority
	turn("C")
	_, ids, _ := upstream.snapshot()
	require.Equal(t, []int64{1, 2, 1, 2, 1}, ids)
}
