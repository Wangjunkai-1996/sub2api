//go:build unit

package service

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestCandyGrading(t *testing.T) {
	const completed = `data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"reasoning","text":"21"},{"type":"message","role":"assistant","content":[{"type":"output_text","text":%q}]}]}}`
	const delta = "data: " + `{"type":"response.output_text.delta","delta":"21"}` + "\n"
	for _, tc := range []struct{ stream, status, answer string }{
		{fmt.Sprintf(completed, "答案是21个"), "passed", "答案是21个"},
		{delta + fmt.Sprintf(completed, " 121\n"), "calculation", " 121\n"},
		{fmt.Sprintf(completed, "-21"), "calculation", "-21"},
		{fmt.Sprintf(completed, "21.5、210"), "format", "21.5、210"},
		{delta + `data: {"type":"response.completed","response":{"status":"completed"}}`, "passed", "21"},
		{delta + `data: {"type":"response.completed","response":{"status":"completed","output":[]}}`, "failed", ""},
		{delta + `data: {"type":"response.incomplete"}`, "failed", ""},
		{delta + "data: [DONE]", "failed", ""},
		{delta, "failed", ""},
	} {
		c := CandyCheck{Status: "failed"}
		c.readResponse(strings.NewReader(tc.stream))
		require.Equal(t, tc.status, c.Status, tc.stream)
		require.Equal(t, tc.answer, c.Answer)
	}
}

type candyRepo struct {
	openAIAccountTestRepo
	accounts []Account
}

func (r *candyRepo) ListAllWithFilters(_ context.Context, platform, typ, status, search string, group int64, privacy string) ([]Account, error) {
	if platform != PlatformOpenAI {
		return nil, fmt.Errorf("unexpected platform %s", platform)
	}
	return r.accounts, nil
}

func TestCandyRoundAndHistory(t *testing.T) {
	ctx := t.Context()
	db := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: db.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	account := Account{ID: 5, Concurrency: 2, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Credentials: map[string]any{"access_token": "fake"}}
	account.Proxy = &Proxy{ID: 13, Status: StatusActive, Protocol: "http", Host: "proxy.example", Port: 8080}
	account.ProxyID = &account.Proxy.ID
	shadow, paused, apiKey, synthetic, limited := account, account, account, account, account
	shadow.ID, shadow.ParentAccountID = 6, &account.ID
	paused.ID, paused.Schedulable = 7, false
	apiKey.ID, apiKey.Type, apiKey.Status = 8, AccountTypeAPIKey, StatusError
	synthetic.ID, synthetic.Extra = 9, map[string]any{"synthetic_ui_test": true}
	until := time.Now().Add(time.Hour)
	limited.ID, limited.RateLimitResetAt = 10, &until
	repo := &candyRepo{accounts: []Account{shadow, paused, apiKey, account, synthetic, limited}}
	require.True(t, supportsOpenAITextProbe(&apiKey, candyModel))
	repo.accountsByID = map[int64]*Account{account.ID: &account}
	stream := `data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":" 29\n"}]}]}}`
	success := newJSONResponse(200, stream)
	success.Header.Set("x-codex-primary-used-percent", "88")
	upstream := &queuedHTTPUpstream{responses: []*http.Response{success, newJSONResponse(401, "secret"), newJSONResponse(429, "secret")}}
	cache := &stubConcurrencyCacheForTest{acquireResult: true}
	gateway := &OpenAIGatewayService{concurrencyService: NewConcurrencyService(cache)}
	svc := &AccountTestService{openaiGatewayService: gateway, accountRepo: repo, httpUpstream: upstream, candyRedis: client}
	for i := 0; i < 60; i++ {
		require.NoError(t, client.RPush(ctx, candyHistoryKey(account.ID), fmt.Sprintf(`{"at":%d,"status":"passed"}`, i)).Err())
	}
	now := time.Now().Truncate(3 * time.Minute).Add(3 * time.Minute)
	svc.reserveCandyRound(now.Add(-time.Minute))
	require.False(t, client.SetNX(ctx, fmt.Sprintf("account:candy:round:%d", now.Unix()/180), 1, time.Minute).Val())
	svc.runCandyChecks(now)
	svc.runCandyChecks(now)
	require.Len(t, upstream.requests, 1)
	require.Equal(t, []string{"http://proxy.example:8080"}, upstream.proxyURLs)
	payload, err := io.ReadAll(upstream.requests[0].Body)
	require.NoError(t, err)
	require.Equal(t, candyPrompt, gjson.GetBytes(payload, "input.0.content.0.text").Str)
	require.Equal(t, candyModel, gjson.GetBytes(payload, "model").Str)
	require.False(t, gjson.GetBytes(payload, "tools").Exists())
	svc.runCandyChecks(now.Add(3 * time.Minute))
	svc.runCandyChecks(now.Add(6 * time.Minute))
	require.Len(t, upstream.requests, 3)
	require.Zero(t, repo.setErrorID)
	require.Zero(t, repo.rateLimitedID)
	require.Empty(t, repo.updatedExtra)
	require.EqualValues(t, 60, client.LLen(ctx, candyHistoryKey(account.ID)).Val())
	history := svc.CandyHistory(ctx, repo.accounts)
	require.NotContains(t, history, shadow.ID)
	require.Len(t, history[apiKey.ID], 3)
	require.Equal(t, "inactive", history[apiKey.ID][0].Reason)
	require.Equal(t, "paused", history[paused.ID][0].Reason)
	require.Equal(t, "limited", history[limited.ID][0].Reason)
	checks := history[5]
	require.Len(t, checks, 60)
	require.EqualValues(t, 3, checks[0].At)
	require.Equal(t, "calculation", checks[57].Status)
	require.Equal(t, " 29\n", checks[57].Answer)
	require.Equal(t, candyModel, checks[57].Model)
	for _, check := range checks[58:] {
		require.Equal(t, "failed", check.Status)
		require.Empty(t, check.Answer)
	}
	require.Equal(t, []int64{5, 5, 5}, cache.releasedAccountIDs)
	cache.acquireResult = false
	svc.runCandyChecks(now.Add(9 * time.Minute))
	require.Len(t, upstream.requests, 3)
	cache.acquireResult = true
	account.Schedulable = false
	svc.runCandyChecks(now.Add(12 * time.Minute))
	require.Len(t, upstream.requests, 3)
	checks = svc.CandyHistory(ctx, repo.accounts)[account.ID]
	require.Equal(t, "busy", checks[58].Reason)
	require.Equal(t, "paused", checks[59].Reason)
}

func TestCandyChatCompletions(t *testing.T) {
	ctx := t.Context()
	db := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: db.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	a := Account{ID: 98, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 3, Credentials: map[string]any{"api_key": "fake", "base_url": "https://api.example.com"}, Extra: map[string]any{"openai_responses_supported": false}}
	a.Proxy = &Proxy{ID: 14, Status: StatusActive, Protocol: "http", Host: "key.example", Port: 8081}
	a.ProxyID = &a.Proxy.ID
	repo := &candyRepo{accounts: []Account{a}}
	repo.accountsByID = map[int64]*Account{a.ID: &a}
	const delta = `data: {"choices":[{"delta":{"reasoning_content":"21","content":"2"}}]}
`
	const stop = `data: {"choices":[{"delta":{"content":"9"},"finish_reason":"stop"}]}
`
	up := &queuedHTTPUpstream{responses: []*http.Response{newJSONResponse(200, delta+stop), newJSONResponse(200, delta), newJSONResponse(401, "secret"), newJSONResponse(429, "secret"), newJSONResponse(200, `{"choices":[{"message":{"content":"21"},"finish_reason":"stop"}]}`)}}
	svc := &AccountTestService{cfg: &config.Config{}, candyRedis: client, httpUpstream: up, accountRepo: repo, openaiGatewayService: &OpenAIGatewayService{concurrencyService: NewConcurrencyService(&stubConcurrencyCacheForTest{acquireResult: true})}}
	for range 5 {
		svc.checkCandy(ctx, &a)
	}
	require.Len(t, up.requests, 5)
	require.Equal(t, "http://key.example:8081", up.proxyURLs[0])
	body, err := io.ReadAll(up.requests[0].Body)
	require.NoError(t, err)
	require.Equal(t, candyPrompt, gjson.GetBytes(body, "messages.0.content").Str)
	require.Equal(t, "/v1/chat/completions", up.requests[0].URL.Path)
	checks := svc.CandyHistory(ctx, repo.accounts)[a.ID]
	require.Len(t, checks, 5)
	require.Equal(t, "29", checks[0].Answer)
	require.Equal(t, "invalid", checks[1].Reason)
	require.Equal(t, 401, checks[2].HTTPStatus)
	require.Equal(t, 429, checks[3].HTTPStatus)
	require.Equal(t, "passed", checks[4].Status)
	require.Zero(t, repo.setErrorID)
	require.Zero(t, repo.rateLimitedID)
}

func TestCandyFrequency(t *testing.T) {
	now := time.Unix(1800000000, 0)
	a := &Account{CreatedAt: now.Add(-time.Hour)}
	require.Empty(t, candyFrequencyReason(a, nil, now))
	history := []CandyCheck{{At: now.Unix(), Status: "passed"}}
	require.Equal(t, "idle", candyFrequencyReason(a, history, now))
	a.LastUsedAt = &now
	for _, tc := range []struct {
		status         string
		count, minutes int
	}{
		{"passed", 2, 3}, {"passed", 3, 15}, {"passed", 6, 18},
		{"calculation", 1, 3}, {"calculation", 3, 15}, {"format", 3, 15}, {"failed", 3, 15},
	} {
		history = nil
		for i := tc.count - 1; i >= 0; i-- {
			history = append(history, CandyCheck{At: now.Unix() - int64(180*i), Status: tc.status})
		}
		for m := 3; m < tc.minutes; m += 3 {
			tick := now.Add(time.Duration(m) * time.Minute)
			require.Equal(t, "frequency", candyFrequencyReason(a, history, tick), tc.status)
			history = append(history, CandyCheck{At: tick.Unix(), Status: "skipped", Reason: "frequency"})
		}
		require.Empty(t, candyFrequencyReason(a, history, now.Add(time.Duration(tc.minutes)*time.Minute)))
	}
	for _, reason := range []string{"limited", "idle", "busy"} {
		require.Empty(t, candyFrequencyReason(a, append(history, CandyCheck{Status: "skipped", Reason: reason}), now.Add(3*time.Minute)))
	}
}

func TestCandyThrottledRoundRecordsWithoutSending(t *testing.T) {
	db := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: db.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	now := time.Now().Truncate(3 * time.Minute).Add(3 * time.Minute)
	a := Account{ID: 17, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, CreatedAt: now}
	repo := &candyRepo{accounts: []Account{a}}
	up := &queuedHTTPUpstream{}
	svc := &AccountTestService{accountRepo: repo, candyRedis: client, httpUpstream: up, openaiGatewayService: &OpenAIGatewayService{concurrencyService: NewConcurrencyService(&stubConcurrencyCacheForTest{acquireResult: true})}}
	for i := 3; i > 0; i-- {
		svc.saveCandy(t.Context(), a.ID, CandyCheck{At: now.Unix() - int64(i*180), Status: "passed"})
	}
	svc.runCandyChecks(now)
	checks := svc.CandyHistory(t.Context(), repo.accounts)[a.ID]
	require.Len(t, checks, 4)
	require.Equal(t, "frequency", checks[3].Reason)
	require.Empty(t, up.requests)
}

func TestCandyOriginalEgress(t *testing.T) {
	db := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: db.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	expired := time.Now().Add(-time.Hour)
	for _, kind := range []string{AccountTypeOAuth, AccountTypeAPIKey} {
		t.Run(kind, func(t *testing.T) {
			a := Account{ID: 21, Platform: PlatformOpenAI, Type: kind, Status: StatusActive, Schedulable: true, Concurrency: 2, Credentials: map[string]any{"access_token": "fake", "api_key": "fake", "base_url": "https://api.example.com"}}
			if kind == AccountTypeAPIKey {
				a.ID = 22
				a.Extra = map[string]any{"openai_responses_supported": false}
			}
			repo := &candyRepo{}
			repo.accountsByID = map[int64]*Account{a.ID: &a}
			up := &queuedHTTPUpstream{responses: []*http.Response{newJSONResponse(401, "")}}
			svc := &AccountTestService{cfg: &config.Config{}, accountRepo: repo, candyRedis: client, httpUpstream: up, openaiGatewayService: &OpenAIGatewayService{concurrencyService: NewConcurrencyService(&stubConcurrencyCacheForTest{acquireResult: true})}}
			svc.checkCandy(t.Context(), &a)
			require.Equal(t, []string{""}, up.proxyURLs)
			id := int64(33)
			a.ProxyFallbackOriginID = &id
			svc.checkCandy(t.Context(), &a)
			a.ProxyFallbackOriginID = nil
			a.ProxyID = &id
			for _, proxy := range []*Proxy{nil, {ID: id, Status: StatusError}, {ID: id, Status: StatusActive, ExpiresAt: &expired}, {ID: 34, Status: StatusActive}} {
				a.Proxy = proxy
				svc.checkCandy(t.Context(), &a)
			}
			require.Len(t, up.requests, 1)
			checks := svc.CandyHistory(t.Context(), []Account{a})[a.ID]
			require.Len(t, checks, 6)
			for _, check := range checks[1:] {
				require.Equal(t, "egress", check.Reason)
			}
		})
	}
}
