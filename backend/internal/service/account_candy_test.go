//go:build unit

package service

import (
	"context"
	"encoding/json"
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
		{fmt.Sprintf(completed, "21不对，正确答案是29"), "format", "21不对，正确答案是29"},
		{fmt.Sprintf(completed, "不是21"), "format", "不是21"},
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
	accounts      []Account
	assignments   [][]int64
	assignmentErr error
}

func (r *candyRepo) ValidateCandyGroups(_ context.Context, _ []int64) error {
	return r.assignmentErr
}

func (r *candyRepo) ApplyCandyGroups(_ context.Context, _ int64, targets []int64) (bool, error) {
	r.assignments = append(r.assignments, targets)
	return true, r.assignmentErr
}

type candyManualRecoveryCache struct {
	stubConcurrencyCacheForTest
	claimed  int
	accepted int
	readErr  error
	statuses map[int64]*OpenAI429Status
}

func (c *candyManualRecoveryCache) AcquireOpenAI429Attempt(context.Context, int64, string, string, time.Duration) (OpenAI429Admission, error) {
	c.claimed++
	return OpenAI429Admission{Allowed: true, Generation: "probe", Probe: true}, nil
}

func (c *candyManualRecoveryCache) AcceptOpenAI429Attempt(context.Context, int64, string, string, string, string) (bool, error) {
	c.accepted++
	return true, nil
}

func (c *candyManualRecoveryCache) GetOpenAI429RecoveryBatch(context.Context, []int64) (map[int64]*OpenAI429Status, error) {
	return c.statuses, c.readErr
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
	repo.accountsByID = map[int64]*Account{account.ID: &account, 7: &paused, 8: &apiKey, 10: &limited}
	stream := `data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":" 29\n"}]}]}}`
	success := newJSONResponse(200, stream)
	success.Header.Set("x-codex-primary-used-percent", "88")
	upstream := &queuedHTTPUpstream{responses: []*http.Response{success, newJSONResponse(401, "secret"), newJSONResponse(429, "secret")}}
	cache := &stubConcurrencyCacheForTest{acquireResult: true}
	gateway := &OpenAIGatewayService{concurrencyService: NewConcurrencyService(cache)}
	svc := &AccountTestService{openaiGatewayService: gateway, accountRepo: repo, httpUpstream: upstream, candyRedis: client}
	for i := 0; i < 60; i++ {
		require.NoError(t, client.RPush(ctx, candyHistoryKey(account.ID), fmt.Sprintf(`{"at":%d,"status":"passed"}`, time.Now().Unix()-100+int64(i))).Err())
	}
	now := time.Now().Truncate(3 * time.Minute).Add(3 * time.Minute)
	owned, err := svc.ownsCandyRound(ctx, now.Add(-time.Minute))
	require.NoError(t, err)
	require.True(t, owned)
	require.False(t, client.SetNX(ctx, fmt.Sprintf("account:candy:round:%d", now.Unix()/180), 1, time.Minute).Val())
	require.NoError(t, svc.syncCandy(ctx, now, defaultCandySettings()))
	require.Empty(t, repo.assignments)
	for _, id := range []int64{5, 7, 8, 10} {
		require.NoError(t, client.ZAdd(ctx, candyDue, redis.Z{Score: 1, Member: id}).Err())
	}
	svc.tickCandy(time.Now())
	svc.tickCandy(time.Now())
	require.Len(t, upstream.requests, 1)
	require.Equal(t, []string{"http://proxy.example:8080"}, upstream.proxyURLs)
	payload, err := io.ReadAll(upstream.requests[0].Body)
	require.NoError(t, err)
	require.Equal(t, candyPrompt, gjson.GetBytes(payload, "input.0.content.0.text").Str)
	require.Equal(t, candyModel, gjson.GetBytes(payload, "model").Str)
	require.False(t, gjson.GetBytes(payload, "tools").Exists())
	run := func() {
		// Advance both stored deadlines rather than simulating a stale queue entry.
		st, err := svc.candyState(ctx, account.ID)
		require.NoError(t, err)
		st.NextAt = time.Now().Unix() - 1
		state, err := json.Marshal(st)
		require.NoError(t, err)
		require.NoError(t, client.Set(ctx, candyKey("state", account.ID), state, candyLifetime).Err())
		client.ZAdd(ctx, candyDue, redis.Z{Score: 1, Member: account.ID})
		require.NoError(t, svc.doCandy(ctx, account.ID, defaultCandySettings(), "auto"))
	}
	run()
	run()
	require.Equal(t, [][]int64{{13}}, repo.assignments)
	require.Zero(t, repo.setErrorID)
	require.Zero(t, repo.rateLimitedID)
	require.Empty(t, repo.updatedExtra)
	bars, state := svc.CandyList(ctx, repo.accounts, 0)
	require.NotContains(t, bars, shadow.ID)
	require.Len(t, bars[5], 60)
	require.Empty(t, bars[5][59].Answer)
	require.Equal(t, "degraded", state[5].Status)
	require.True(t, state[5].ReviewPending)
	require.NotZero(t, state[5].Since)
	require.Equal(t, 2, state[5].Failures)
	for id, reason := range map[int64]string{7: "paused", 8: "inactive", 10: "limited"} {
		d, err := svc.CandyDetail(ctx, id)
		require.NoError(t, err)
		require.Len(t, d.Events, 1)
		require.Equal(t, reason, d.Events[0].Reason)
	}
	d, err := svc.CandyDetail(ctx, 5)
	require.NoError(t, err)
	require.Len(t, d.Valid, 60)
	require.Equal(t, " 29\n", d.Valid[59].Answer)
	require.Equal(t, candyModel, d.Valid[59].Model)
	require.Equal(t, "proxy:13", d.Valid[59].Exit)
	require.Equal(t, []int64{5, 5, 5}, cache.releasedAccountIDs)
	cache.acquireResult = false
	require.Equal(t, "busy", svc.checkCandy(ctx, &account, false).Reason)
	cache.acquireResult = true
	account.Schedulable = false
	require.Equal(t, "paused", svc.checkCandy(ctx, &account, false).Reason)
	require.Len(t, upstream.requests, 3)
}

func TestManualCandyCheckClaimsRecoveryProbe(t *testing.T) {
	db := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: db.Addr()})
	t.Cleanup(func() { _ = client.Close() })
	account := Account{ID: 55, Concurrency: 1, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Credentials: map[string]any{"access_token": "fake"}}
	repo := &candyRepo{accounts: []Account{account}}
	repo.accountsByID = map[int64]*Account{account.ID: &account}
	cache := &candyManualRecoveryCache{stubConcurrencyCacheForTest: stubConcurrencyCacheForTest{acquireResult: true}}
	upstream := &queuedHTTPUpstream{responses: []*http.Response{newJSONResponse(200, `data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"21"}]}]}}`)}}
	svc := &AccountTestService{
		accountRepo: repo, candyRedis: client, httpUpstream: upstream,
		openaiGatewayService: &OpenAIGatewayService{concurrencyService: NewConcurrencyService(cache)},
	}

	cache.statuses = map[int64]*OpenAI429Status{account.ID: {Phase: "pending"}}
	check := svc.checkCandy(t.Context(), &account, false)
	require.Equal(t, "passed", check.Status)
	require.Equal(t, 1, cache.accepted)
	upstream.responses = append(upstream.responses, newJSONResponse(200, `data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"21"}]}]}}`))
	cache.statuses = nil
	check = svc.checkCandy(t.Context(), &account, true)
	require.Equal(t, "passed", check.Status)
	require.Equal(t, 2, cache.accepted)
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
	var checks []CandyCheck
	for range 5 {
		checks = append(checks, svc.checkCandy(ctx, &a, false))
	}
	require.Len(t, up.requests, 5)
	require.Equal(t, "http://key.example:8081", up.proxyURLs[0])
	body, err := io.ReadAll(up.requests[0].Body)
	require.NoError(t, err)
	require.Equal(t, candyPrompt, gjson.GetBytes(body, "messages.0.content").Str)
	require.Equal(t, "/v1/chat/completions", up.requests[0].URL.Path)

	require.Len(t, checks, 5)
	require.Equal(t, "29", checks[0].Answer)
	require.Equal(t, "invalid", checks[1].Reason)
	require.Equal(t, 401, checks[2].HTTPStatus)
	require.Equal(t, 429, checks[3].HTTPStatus)
	require.Equal(t, "passed", checks[4].Status)
	require.Zero(t, repo.setErrorID)
	require.Zero(t, repo.rateLimitedID)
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
			require.Equal(t, "http", svc.checkCandy(t.Context(), &a, false).Reason)
			require.Equal(t, []string{""}, up.proxyURLs)
			id := int64(33)
			a.ProxyFallbackOriginID = &id
			require.Equal(t, "egress", svc.checkCandy(t.Context(), &a, false).Reason)
			a.ProxyFallbackOriginID = nil
			a.ProxyID = &id
			for _, proxy := range []*Proxy{nil, {ID: id, Status: StatusError}, {ID: id, Status: StatusActive, ExpiresAt: &expired}, {ID: 34, Status: StatusActive}} {
				a.Proxy = proxy
				require.Equal(t, "egress", svc.checkCandy(t.Context(), &a, false).Reason)
			}
			require.Len(t, up.requests, 1)
		})
	}
}

func TestCandyGroupRouting(t *testing.T) {
	rules := CandyGroupRouting{Enabled: true, Normal: []int64{12, 44}, Suspect: []int64{64}, Degraded: []int64{13}}
	for _, tc := range []struct {
		answer string
		want   []int64
	}{
		{" 29\n", rules.Degraded}, {"21", rules.Normal}, {"答案是21个", rules.Normal},
		{"129", rules.Suspect}, {"-29", rules.Suspect}, {"29.5", rules.Suspect}, {"0", rules.Suspect},
		{"29 或 30", nil}, {"", nil}, {"?", nil},
	} {
		c := CandyCheck{Status: "failed"}
		c.grade(tc.answer)
		if c.Status == "passed" {
			c.State = "recovering"
			require.Empty(t, rules.targets(c))
			c.State = "normal"
		}
		require.Equal(t, tc.want, rules.targets(c), tc.answer)
	}
	for _, status := range []string{"skipped", "failed", "released"} {
		require.Empty(t, rules.targets(CandyCheck{Status: status, Answer: "29"}))
	}
	s, a := candyFixture(t)
	ctx := t.Context()
	repo := s.accountRepo.(*candyRepo)
	p := defaultCandySettings()
	p.GroupRouting = rules
	require.NoError(t, s.UpdateCandySettings(ctx, p))
	saved, err := s.CandySettings(ctx)
	require.NoError(t, err)
	require.Equal(t, rules, saved.GroupRouting)
	c := CandyCheck{Status: "calculation", Answer: "29"}
	require.NoError(t, s.applyCandyGroups(ctx, a, c, rules))
	require.Empty(t, repo.assignments, "API keys must never move")
	a.Type = AccountTypeOAuth
	require.NoError(t, s.applyCandyGroups(ctx, a, CandyCheck{Status: "passed", Answer: "21", State: "normal"}, rules))
	require.NoError(t, s.applyCandyGroups(ctx, a, CandyCheck{Status: "calculation", Answer: "31"}, rules))
	require.Equal(t, [][]int64{{12, 44}, {64}}, repo.assignments)
	p.GroupRouting.Enabled = false
	require.NoError(t, s.UpdateCandySettings(ctx, p))
	require.NoError(t, s.applyCandyGroups(ctx, a, c, rules))
	require.Empty(t, p.GroupRouting.targets(c))
	require.Len(t, repo.assignments, 2, "disabled while check was running")
	for _, invalid := range [][]int64{nil, {0}, {-2}, {13, 13}} {
		p.GroupRouting = CandyGroupRouting{Enabled: true, Degraded: invalid}
		require.Error(t, s.UpdateCandySettings(ctx, p))
	}
	repo.assignmentErr = ErrGroupNotFound
	require.ErrorIs(t, s.UpdateCandySettings(ctx, defaultCandySettings()), ErrGroupNotFound)
}

func TestCandyPausedDiagnostic(t *testing.T) {
	for _, tc := range []struct {
		op, answer, status string
		code               int
	}{
		{"manual", "29", "calculation", 200},
		{"diagnostic", "21", "passed", 200},
		{"diagnostic", "", "failed", 429},
		{"manual", "", "failed", 401},
	} {
		t.Run(fmt.Sprint(tc.op, tc.code, tc.answer), func(t *testing.T) {
			s, a := candyFixture(t)
			ctx, r := t.Context(), s.candyRedis
			a.Type, a.Schedulable = AccountTypeOAuth, false
			a.Credentials = map[string]any{"access_token": "fake"}
			cache := &candyManualRecoveryCache{stubConcurrencyCacheForTest: stubConcurrencyCacheForTest{acquireResult: true}}
			s.openaiGatewayService.concurrencyService = NewConcurrencyService(cache)
			stream := fmt.Sprintf(`data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":%q}]}]}}`, tc.answer)
			up := &queuedHTTPUpstream{responses: []*http.Response{newJSONResponse(tc.code, stream)}}
			s.httpUpstream = up
			now := time.Now().Unix()
			st := CandyState{Status: "recovering", Since: now - 600, Passed: 2, ValidAt: now - 10, NextAt: now + 50}
			raw, err := json.Marshal(st)
			require.NoError(t, err)
			require.NoError(t, r.Set(ctx, candyKey("state", a.ID), raw, time.Hour).Err())
			for _, key := range []string{candyRetry, candyDue} {
				require.NoError(t, r.ZAdd(ctx, key, redis.Z{Score: float64(st.NextAt), Member: a.ID}).Err())
			}
			require.NoError(t, s.CandyAction(ctx, a.ID, tc.op))
			require.Len(t, up.requests, 1)
			require.Zero(t, cache.claimed)
			require.False(t, a.Schedulable)
			repo := s.accountRepo.(*candyRepo)
			require.Empty(t, repo.assignments)
			require.Zero(t, repo.setErrorID)
			require.Zero(t, repo.rateLimitedID)
			d, err := s.CandyDetail(ctx, a.ID)
			require.NoError(t, err)
			require.True(t, d.Paused)
			require.Len(t, d.Events, 1)
			c := d.Events[0]
			require.True(t, c.Manual && c.Diagnostic)
			require.Equal(t, tc.status, c.Status)
			require.Equal(t, tc.answer, c.Answer)
			require.Empty(t, d.Valid)
			require.Empty(t, d.Changes)
			require.Equal(t, string(raw), r.Get(ctx, candyKey("state", a.ID)).Val())
			require.Zero(t, r.Exists(ctx, candyDirty, candyIdle, candyKey("bars", a.ID), candyHourKey(c.At/3600)).Val())
			for _, key := range []string{candyRetry, candyDue} {
				require.Equal(t, float64(st.NextAt), r.ZScore(ctx, key, "1").Val())
			}
			require.ErrorIs(t, s.CandyAction(ctx, a.ID, "manual"), errCandyBusy)
		})
	}
}

func TestCandyDiagnosticGuards(t *testing.T) {
	s, a := candyFixture(t)
	ctx := t.Context()
	require.ErrorIs(t, s.CandyAction(ctx, a.ID, "diagnostic"), errCandyBusy)
	a.Schedulable = false
	future, past := time.Now().Add(time.Hour), time.Now().Add(-time.Hour)
	for reason, set := range map[string]func(*Account){
		"inactive":  func(a *Account) { a.Status = StatusError },
		"limited":   func(a *Account) { a.RateLimitResetAt = &future },
		"temporary": func(a *Account) { a.TempUnschedulableUntil = &future },
		"overload":  func(a *Account) { a.OverloadUntil = &future },
		"expired":   func(a *Account) { a.AutoPauseOnExpired, a.ExpiresAt = true, &past },
		"quota":     func(a *Account) { a.Extra = map[string]any{"quota_limit": 1.0, "quota_used": 1.0} },
	} {
		candidate := *a
		set(&candidate)
		require.Equal(t, reason, s.checkCandy(ctx, &candidate, true).Reason)
	}
	cache := &candyManualRecoveryCache{}
	s.openaiGatewayService.concurrencyService = NewConcurrencyService(cache)
	require.Equal(t, "busy", s.checkCandy(ctx, a, true).Reason)
	cache.acquireResult = true
	cache.statuses = map[int64]*OpenAI429Status{a.ID: {Phase: "pending"}}
	require.Equal(t, "recovery", s.checkCandy(ctx, a, true).Reason)
	cache.statuses, cache.readErr = nil, context.DeadlineExceeded
	require.Equal(t, "recovery", s.checkCandy(ctx, a, true).Reason)
	require.Zero(t, cache.claimed)
}

func TestCandyManualGroupAssignment(t *testing.T) {
	s, a := candyFixture(t)
	ctx := t.Context()
	a.Type = AccountTypeOAuth
	a.Credentials = map[string]any{"access_token": "fake"}
	repo := s.accountRepo.(*candyRepo)
	stream := `data: {"type":"response.completed","response":{"status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"29"}]}]}}`
	s.httpUpstream = &queuedHTTPUpstream{responses: []*http.Response{newJSONResponse(200, stream), newJSONResponse(200, stream)}}
	require.NoError(t, s.CandyAction(ctx, a.ID, "manual"))
	require.Equal(t, [][]int64{{13}}, repo.assignments)
	d, err := s.CandyDetail(ctx, a.ID)
	require.NoError(t, err)
	require.Equal(t, "degraded", d.State.Status, "29 triggers protection immediately")
	require.True(t, d.Valid[0].Manual)
	repo.assignmentErr = ErrGroupNotFound
	require.NoError(t, s.candyRedis.Del(ctx, candyKey("manual", a.ID)).Err())
	require.Error(t, s.CandyAction(ctx, a.ID, "manual"))
	d, err = s.CandyDetail(ctx, a.ID)
	require.NoError(t, err)
	require.Equal(t, 2, d.State.Wrong, "failed group assignment must not lose the check")
}
