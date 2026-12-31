//go:build unit

package service

import (
	"context"
	"errors"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

func TestNativeWSQuotaScope(t *testing.T) {
	oauth := &Account{ID: 2, Platform: PlatformOpenAI, Type: AccountTypeOAuth}
	raw := []byte(`{"type":"response.failed","stream_id":"st","response":{"id":"resp_2","status":"failed","error":{"code":"usage_limit_reached","resets_in_seconds":123,"message":"private"},"usage":{"input_tokens":5}}}`)
	require.Nil(t, parseOpenAIRateLimitResetTime(raw), "generic reset parsing excludes OAuth events")
	require.Nil(t, parseOpenAIRateLimitResetTime([]byte(`{"type":"error","error":{"code":"usage_limit_reached","resets_in_seconds":123}}`)))
	original := string(raw)
	path := nativeWSQuotaPath(oauth, "gpt-5.4", "response.failed", raw)
	require.Equal(t, "response.error", path)
	require.Empty(t, nativeWSQuotaPath(oauth, "gpt-5.4", "response.failed", []byte(`{"type":"response.failed","response":{"status":"completed","error":{"code":"usage_limit_reached"}}}`)))
	public := nativeWSClientQuota(raw, path)
	require.Equal(t, original, string(raw))
	require.Equal(t, "upstream_account_quota", gjson.GetBytes(public, "response.error.code").Str)
	require.Equal(t, "st", gjson.GetBytes(public, "stream_id").Str)
	require.Equal(t, "resp_2", gjson.GetBytes(public, "response.id").Str)
	require.EqualValues(t, 5, gjson.GetBytes(public, "response.usage.input_tokens").Int())
	require.NotContains(t, string(public), "private")
	require.NotContains(t, string(public), "resets")
	shadow := *oauth
	shadow.ParentAccountID = &oauth.ID
	key := *oauth
	key.Type = AccountTypeAPIKey
	for _, a := range []*Account{&shadow, &key, nil} {
		require.Empty(t, nativeWSQuotaPath(a, "gpt-5.4", "response.failed", raw))
	}
	require.Empty(t, nativeWSQuotaPath(oauth, "gpt-5.3-codex-spark", "response.failed", raw))
	for _, msg := range []string{
		`{"type":"error","error":{"message":"The usage limit has been reached"}}`,
		`{"type":"error","error":{"type":"usage_limit_reached","scope":"tenant"}}`,
		`{"type":"error","error":{"type":"usage_limit_reached","code":"content_policy_violation"}}`,
		`{"type":"error","error":{"code":"usage_limit_reached","param":"model"}}`,
		`{"type":"error","error":{"code":"usage_limit_reached","code":"policy"}}`,
		`{"type":"error","error":{"type":"usage_limit_reached","status":403}}`,
		`{"type":"error","status":401,"error":{"code":"usage_limit_reached"}}`,
		`{"type":"error","error":{"code":"rate_limit_exceeded"}}`,
		`{"type":"error","code":"content_policy_violation","error":{"type":"usage_limit_reached"}}`,
		`{"type":"error","error":{"code":"slow_down"}}`,
	} {
		require.Empty(t, nativeWSQuotaPath(oauth, "gpt-5.4", "error", []byte(msg)), msg)
	}
}

func TestNativeWSQuotaAcrossGroups(t *testing.T) {
	account := Account{ID: 942, Type: AccountTypeOAuth, Platform: PlatformOpenAI, GroupIDs: []int64{12, 44}, Status: StatusActive, Schedulable: true}
	stale := account
	repo := &usageLimitStateRepo{account: &account}
	cfg := newWSFailLoudTestConfig()
	writer := &OpenAIGatewayService{cfg: cfg, rateLimitService: NewRateLimitService(repo, nil, cfg, nil, nil)}
	reader := &OpenAIGatewayService{cfg: cfg, accountRepo: repo}
	check := func(group int64) string {
		return reader.nativeWSWriteBlock(t.Context(), &stale, group, "gpt-5.4", "gpt-5.4")
	}
	require.Empty(t, check(44))
	before := time.Now()
	writer.handleOpenAIAccountUpstreamError(t.Context(), &stale, http.StatusTooManyRequests, nil, []byte(`{"type":"response.failed","response":{"error":{"code":"usage_limit_reached","resets_in_seconds":3600}}}`), "gpt-5.4")
	require.NotNil(t, account.RateLimitResetAt)
	require.WithinDuration(t, before.Add(time.Hour), *account.RateLimitResetAt, 2*time.Second)
	writer.handleOpenAIAccountUpstreamError(t.Context(), &stale, http.StatusTooManyRequests, nil, []byte(`{"type":"error","error":{"type":"usage_limit_reached","resets_in_seconds":60}}`), "gpt-5.4")
	require.WithinDuration(t, before.Add(time.Hour), *account.RateLimitResetAt, 2*time.Second)
	for _, group := range []int64{12, 44} {
		require.Equal(t, "not_schedulable", check(group))
	}
	expired := time.Now().Add(-time.Minute)
	account.RateLimitResetAt = &expired
	require.Empty(t, check(44))
	account.Extra = map[string]any{"codex_5h_used_percent": 95, "auto_pause_5h_threshold": 0.9}
	require.Equal(t, "quota_5h", check(44))
	account.Extra["auto_pause_5h_disabled"] = true
	require.Empty(t, check(44))
	account.Extra = map[string]any{"codex_7d_used_percent": 95, "auto_pause_7d_threshold": 0.9}
	require.Equal(t, "quota_7d", check(44))
	account.Extra = nil
	require.NoError(t, repo.SetModelRateLimit(t.Context(), account.ID, "gpt-5.4", time.Now().Add(time.Minute)))
	require.Equal(t, "not_schedulable", check(44))
	account.Extra = nil
	require.Equal(t, "mapping_changed", reader.nativeWSWriteBlock(t.Context(), &stale, 44, "gpt-5.4", "other"))
	account.GroupIDs = []int64{12}
	require.Equal(t, "group_changed", check(44))
	require.Empty(t, check(12))
	reader.BlockAccountScheduling(&stale, time.Now().Add(time.Minute), "429")
	require.Equal(t, "runtime_blocked", check(12))
	require.True(t, reader.isOpenAIAccountRuntimeBlocked(&stale))
	reader.accountRepo = &accountAdmissionRepo{err: errors.New("down")}
	require.Equal(t, "read_failed", check(12))
}

func TestNativeWSQuotaEgressRevision(t *testing.T) {
	latest := openAIEgressHydrationAccount(6, 1, &Proxy{ID: 91, Protocol: "http", Host: "egress.example", Port: 9443})
	selected, err := WithResolvedAccountEgress(latest, openAIEgressHydrationResolved(latest))
	require.NoError(t, err)
	svc := &OpenAIGatewayService{cfg: newWSFailLoudTestConfig(), accountRepo: &accountAdmissionRepo{latest: latest}}
	check := func() string {
		return svc.nativeWSWriteBlock(t.Context(), selected, 0, "gpt-5.4", "gpt-5.4")
	}
	require.Empty(t, check())
	latest.EgressRevision++
	require.Equal(t, "egress_changed", check())
}

func TestNativeWSQuotaBeforeToolResult(t *testing.T) {
	for _, tc := range []struct {
		name, mode     string
		local, blocked bool
		reads          int
	}{
		{"enforce", "enforce", false, true, 2},
		{"observe", "observe", false, false, 2},
		{"off", "off", false, false, 0},
		{"local", "off", true, true, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := &openAIWSCaptureConn{events: [][]byte{
				[]byte(`{"type":"response.completed","response":{"id":"resp_1","status":"completed","output":[{"type":"function_call","call_id":"call_1","name":"edit","arguments":"{}"}]}}`),
				[]byte(`{"type":"response.completed","response":{"id":"resp_2","status":"completed","output":[]}}`),
			}}
			cfg := newWSFailLoudTestConfig()
			cfg.Gateway.OpenAIWS.NativeQuotaCheck = tc.mode
			pool := newOpenAIWSConnPool(cfg)
			t.Cleanup(pool.Close)
			pool.setClientDialerForTest(&openAIWSCaptureDialer{conn: up})
			selected := Account{ID: 7204, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 1,
				Extra: map[string]any{"openai_oauth_responses_websockets_v2_enabled": true}}
			latest := selected
			repo := &accountAdmissionRepo{latest: &latest}
			svc := &OpenAIGatewayService{cfg: cfg, accountRepo: repo, cache: &stubGatewayCache{}, openaiWSResolver: NewOpenAIWSProtocolResolver(cfg), openaiWSPool: pool}
			finished := 0
			server, done := startWSIngressTestServerWithHooks(t, svc, &selected, &OpenAIWSIngressHooks{
				BeforeTurn: func(turn int) error {
					if turn == 2 {
						until := time.Now().Add(time.Hour)
						if tc.local {
							svc.BlockAccountScheduling(&selected, until, "429")
						} else {
							latest.RateLimitResetAt = &until
						}
					}
					return nil
				},
				AfterTurn: func(_ int, _ *OpenAIForwardResult, _ error) { finished++ },
			})
			client := dialOpenAIWSExecutionScopeClient(t, server.URL, "thread")
			defer client.CloseNow()
			writeOpenAIWSExecutionScopeRequest(t, client, `{"type":"response.create","model":"gpt-5.4","store":false,"input":[{"role":"user","content":"edit"}]}`)
			require.Equal(t, "call_1", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, client), "response.output.0.call_id").Str)
			writeOpenAIWSExecutionScopeRequest(t, client, `{"type":"response.create","model":"gpt-5.4","store":false,"previous_response_id":"resp_1","input":[{"type":"function_call_output","call_id":"call_1","output":"done"}]}`)
			if !tc.blocked {
				require.Equal(t, "resp_2", gjson.GetBytes(readOpenAIWSExecutionScopeEvent(t, client), "response.id").Str)
				_ = client.CloseNow()
			}
			select {
			case err := <-done:
				if tc.blocked {
					require.ErrorIs(t, err, ErrOpenAIWSReconnectRejected)
					require.Len(t, up.writes, 1)
				} else {
					require.Len(t, up.writes, 2)
				}
				require.Equal(t, 2, finished)
				require.Equal(t, tc.reads, repo.reads)
			case <-time.After(5 * time.Second):
				t.Fatal("turn did not release")
			}
		})
	}
}

func TestNativeWSQuotaConcurrentBlock(t *testing.T) {
	latest := &Account{ID: 942, Type: AccountTypeOAuth, Platform: PlatformOpenAI, Status: StatusActive, Schedulable: true}
	repo := &accountAdmissionRepo{latest: latest}
	svc := &OpenAIGatewayService{cfg: newWSFailLoudTestConfig(), accountRepo: repo}
	// The read has captured an active row when a separate request reports a 429.
	repo.cancel = context.CancelFunc(func() { svc.BlockAccountScheduling(latest, time.Now().Add(time.Minute), "429") })
	require.Equal(t, "runtime_blocked", svc.nativeWSWriteBlock(t.Context(), latest, 0, "gpt-5.4", "gpt-5.4"))
}
