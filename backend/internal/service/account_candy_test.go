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

func (r *candyRepo) ListSchedulableByPlatform(_ context.Context, platform string) ([]Account, error) {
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
	svc.runCandyChecks(now)
	svc.runCandyChecks(now)
	require.Len(t, upstream.requests, 1)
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
	require.Empty(t, history[apiKey.ID])
	require.Empty(t, history[paused.ID])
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
}
