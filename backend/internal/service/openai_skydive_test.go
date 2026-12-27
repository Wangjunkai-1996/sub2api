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
	"github.com/stretchr/testify/require"
)

func TestSkydiveCapability(t *testing.T) {
	a := &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Credentials: map[string]any{"base_url": "https://media.example.invalid"}, Concurrency: 1}
	require.False(t, a.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilitySkydive))
	a.Extra = map[string]any{"skydive_enabled": true}
	require.True(t, a.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilitySkydive))
	a.Concurrency = 50
	require.True(t, a.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilitySkydive))
	a.Concurrency = 0
	require.False(t, a.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilitySkydive))
	a.Concurrency = 1
	a.Type = AccountTypeOAuth
	require.False(t, a.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilitySkydive))
	require.True(t, a.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilityLive))
	require.False(t, ValidSkydiveOffer([]byte(`{"session":{"type":"other"},"transport":{"type":"webrtc","sdp":"v=0"}}`)))
	require.True(t, ValidSkydiveOffer([]byte(`{"session":{"type":"skydive"},"transport":{"type":"webrtc","sdp":"v=0"}}`)))
}

func skydiveTestBinding(accountID, groupID int64) []AccountGroup {
	return []AccountGroup{{AccountID: accountID, GroupID: groupID, Group: &Group{
		ID: groupID, Platform: PlatformOpenAI, Status: StatusActive, Hydrated: true, AllowLive: true, IsExclusive: true, SubscriptionType: SubscriptionTypeStandard,
		ModelAllowlist: GroupModelAllowlist{Enabled: true, Models: []string{"skydive"}},
	}}}
}

type skyStub struct {
	liveHTTPUpstreamStub
	selected int64
	code     int
}

func (s *skyStub) Do(r *http.Request, proxy string, account int64, limit int) (*http.Response, error) {
	s.request = r
	s.selected = account
	s.body, _ = io.ReadAll(r.Body)
	return &http.Response{StatusCode: s.code, Body: io.NopCloser(strings.NewReader(`{"session":{"id":"test","ignored":"internal"},"transport":{"type":"webrtc","sdp":"v=0"},"extra":"internal"}`))}, nil
}
func TestSkydiveLeasedAccount(t *testing.T) {
	resetOpenAIAdvancedSchedulerSettingCacheForTest()
	group := int64(1005)
	oauth := Account{ID: 1, GroupIDs: []int64{group}, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 1, Priority: 1,
		Extra: map[string]any{"skydive_enabled": true}, Credentials: map[string]any{"access_token": "fixture", "chatgpt_account_id": "workspace-fixture"}}
	eligible := Account{ID: 2, AccountGroups: skydiveTestBinding(2, group), GroupIDs: []int64{group}, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, Priority: 10,
		Extra: map[string]any{"skydive_enabled": true}, Credentials: map[string]any{"base_url": "https://media.example.invalid/v1", "api_key": "demo-only"}}
	offer := []byte(`{"session":{"type":"skydive"},"transport":{"type":"webrtc","sdp":"v=0"}}`)
	for _, code := range []int{201, 503} {
		var held, released []int64
		stub := &skyStub{code: code}
		svc := &OpenAIGatewayService{accountRepo: schedulerTestOpenAIAccountRepo{accounts: []Account{oauth, eligible}},
			cache: &schedulerTestGatewayCache{}, cfg: &config.Config{}, httpUpstream: stub,
			concurrencyService: NewConcurrencyService(schedulerTestConcurrencyCache{acquiredIDs: &held, releasedIDs: &released})}
		ctx, cancel := context.WithCancel(context.Background())
		sent := false
		result, err := svc.ServeSkydiveLease(ctx, SkydiveTarget{GroupID: group, AccountID: eligible.ID}, offer, func(msg []byte) error {
			sent = true
			require.Empty(t, released)
			require.JSONEq(t, `{"session":{"id":"test"},"transport":{"type":"webrtc","sdp":"v=0"}}`, string(msg))
			cancel()
			return nil
		})
		cancel()
		if code == 201 {
			require.ErrorIs(t, err, context.Canceled)
		} else {
			require.ErrorIs(t, err, ErrLiveUnavailable)
		}
		require.Equal(t, code, result.UpstreamStatus)
		require.Equal(t, code == 201, sent)
		require.Equal(t, []int64{eligible.ID}, held)
		require.Equal(t, held, released)
		require.Equal(t, eligible.ID, stub.selected)
		require.Equal(t, "https://media.example.invalid/v1/realtime/sd", stub.request.URL.String())
		require.Equal(t, "Bearer demo-only", stub.request.Header.Get("Authorization"))
		require.JSONEq(t, string(offer), string(stub.body))
	}
}

func TestSkydiveReadinessWithoutLease(t *testing.T) {
	group := int64(1005)
	a := Account{ID: 1, AccountGroups: skydiveTestBinding(1, group), GroupIDs: []int64{group}, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, Extra: map[string]any{"skydive_enabled": true}, Credentials: map[string]any{"api_key": "fake", "base_url": "https://media.example.invalid"}}
	s := &OpenAIGatewayService{cfg: &config.Config{}, accountRepo: schedulerTestOpenAIAccountRepo{accounts: []Account{a}}}
	target := SkydiveTarget{GroupID: group, AccountID: a.ID}
	require.Error(t, s.SkydiveReady(t.Context(), SkydiveTarget{}))
	require.Error(t, s.SkydiveReady(t.Context(), SkydiveTarget{GroupID: group, AccountID: a.ID + 1}))
	require.Error(t, s.SkydiveReady(t.Context(), SkydiveTarget{GroupID: group + 1, AccountID: a.ID}))
	require.NoError(t, s.SkydiveReady(t.Context(), target))
	a.Extra["skydive_enabled"] = false
	require.Error(t, s.SkydiveReady(t.Context(), target))
	a.Extra["skydive_enabled"] = true
	a.Credentials["base_url"] = "https://media.example.invalid/?bad=1"
	require.Error(t, s.SkydiveReady(t.Context(), target))
	a.Credentials["base_url"] = "https://media.example.invalid"
	delete(a.Credentials, "api_key")
	require.Error(t, s.SkydiveReady(t.Context(), target))
}

type skydiveRecoveryCache struct{ schedulerTestConcurrencyCache }

func (skydiveRecoveryCache) GetSkydiveRetryAfter(context.Context, int64) (time.Duration, error) {
	return 0, nil
}

type skydiveCooldownRepo struct {
	schedulerTestOpenAIAccountRepo
	current *Account
	reads   []int64
}

func (r *skydiveCooldownRepo) GetByID(_ context.Context, id int64) (*Account, error) {
	r.reads = append(r.reads, id)
	return r.current, r.getByIDErr
}

func TestSkydivePersistedCooldown(t *testing.T) {
	target := SkydiveTarget{GroupID: 1005, AccountID: 9}
	offer := []byte(`{"session":{"type":"skydive"},"transport":{"type":"webrtc","sdp":"v=0"}}`)
	for _, tc := range []struct {
		name string
		edit func(*Account, *Group)
	}{
		{"omitted by query", nil}, {"present in snapshot", nil},
		{"wrong account", func(a *Account, _ *Group) { a.ID++ }},
		{"moved", func(a *Account, _ *Group) { a.AccountGroups[0].GroupID++ }},
		{"binding missing", func(a *Account, _ *Group) { a.AccountGroups = nil }},
		{"group inactive", func(_ *Account, g *Group) { g.Status = "disabled" }},
		{"live revoked", func(_ *Account, g *Group) { g.AllowLive = false }},
		{"model denied", func(_ *Account, g *Group) { g.ModelAllowlist.Models = nil }},
		{"subscription", func(_ *Account, g *Group) { g.SubscriptionType = SubscriptionTypeSubscription }},
		{"fallback", func(_ *Account, g *Group) { g.FallbackGroupID = &target.GroupID }},
		{"disabled", func(a *Account, _ *Group) { a.Schedulable = false }},
		{"overload", func(a *Account, _ *Group) { a.OverloadUntil = a.RateLimitResetAt }},
		{"missing token", func(a *Account, _ *Group) { delete(a.Credentials, "access_token") }},
		{"capability revoked", func(a *Account, _ *Group) { a.Extra = nil }},
		{"reset expired", func(a *Account, _ *Group) { past := time.Now().Add(-time.Minute); a.RateLimitResetAt = &past }},
		{"lookup failed", func(*Account, *Group) {}},
		{"runtime blocked", func(*Account, *Group) {}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reset := time.Now().Add(5 * time.Hour)
			group := skydiveTestBinding(target.AccountID, target.GroupID)[0].Group
			current := &Account{ID: target.AccountID, GroupIDs: []int64{group.ID}, Platform: PlatformOpenAI, Type: AccountTypeOAuth,
				AccountGroups: []AccountGroup{{GroupID: group.ID, AccountID: target.AccountID, Group: group}},
				Status:        StatusActive, Schedulable: true, Concurrency: 1, RateLimitResetAt: &reset,
				Extra: map[string]any{"skydive_enabled": true}, Credentials: map[string]any{"access_token": "fixture", "chatgpt_account_id": "workspace-fixture"}}
			repo := &skydiveCooldownRepo{current: current}
			other := current.CloneForRequest()
			other.ID++
			other.RateLimitResetAt = nil
			repo.accounts = []Account{*other}
			upstream := &skyStub{}
			s := &OpenAIGatewayService{cfg: &config.Config{}, accountRepo: repo, httpUpstream: upstream}
			switch tc.name {
			case "present in snapshot":
				repo.accounts = append(repo.accounts, *current)
			case "lookup failed":
				repo.getByIDErr = context.DeadlineExceeded
			case "runtime blocked":
				s.BlockAccountScheduling(current, reset.Add(time.Hour), "manual")
			}
			if tc.edit != nil {
				tc.edit(current, group)
			}
			original := current.RateLimitResetAt
			readyErr := s.SkydiveReady(t.Context(), target)
			result, leaseErr := s.ServeSkydiveLease(t.Context(), target, offer, nil)
			for _, err := range []error{readyErr, leaseErr} {
				if tc.edit != nil {
					require.ErrorIs(t, err, ErrLiveUnavailable)
					continue
				}
				var cooldown *OpenAI429CooldownError
				require.ErrorAs(t, err, &cooldown)
				require.Positive(t, cooldown.RetryAfter)
				require.InDelta(t, time.Until(reset).Seconds(), cooldown.RetryAfter.Seconds(), 1)
			}
			require.Equal(t, []int64{target.AccountID, target.AccountID}, repo.reads)
			require.Same(t, original, current.RateLimitResetAt)
			require.Zero(t, result)
			require.Nil(t, upstream.request)
		})
	}
}

// A subscription uses its OAuth bearer and workspace identity, never an API base.
func TestSkydiveSubscriptionLease(t *testing.T) {
	resetOpenAIAdvancedSchedulerSettingCacheForTest()
	group := int64(1005)
	a := Account{ID: 9, AccountGroups: skydiveTestBinding(9, group), GroupIDs: []int64{group}, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 50,
		Extra:       map[string]any{"skydive_enabled": true},
		Credentials: map[string]any{"access_token": "subscription-fixture", "chatgpt_account_id": "workspace-fixture", "base_url": "https://must-not-use.invalid"}}
	for _, code := range []int{201, 403, 429} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			var held, released []int64
			stub := &skyStub{code: code}
			svc := &OpenAIGatewayService{accountRepo: schedulerTestOpenAIAccountRepo{accounts: []Account{a}},
				cache: &schedulerTestGatewayCache{}, cfg: &config.Config{}, httpUpstream: stub,
				concurrencyService: NewConcurrencyService(skydiveRecoveryCache{schedulerTestConcurrencyCache{acquiredIDs: &held, releasedIDs: &released}})}
			require.NoError(t, svc.SkydiveReady(t.Context(), SkydiveTarget{GroupID: group, AccountID: a.ID}))
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			sent := false
			offer := []byte(`{"session":{"type":"skydive","context":"synthetic screen"},"transport":{"type":"webrtc","dcid":0,"sdp":"v=0"}}`)
			result, err := svc.ServeSkydiveLease(ctx, SkydiveTarget{GroupID: group, AccountID: a.ID}, offer, func(b []byte) error {
				sent = true
				require.Empty(t, released)
				require.NotContains(t, string(b), "subscription-fixture")
				cancel()
				return nil
			})
			require.Equal(t, code, result.UpstreamStatus)
			require.Equal(t, code == 201, sent)
			require.Equal(t, []int64{a.ID}, held)
			require.Equal(t, held, released)
			require.NotNil(t, stub.request)
			require.Equal(t, "https://chatgpt.com/realtime/sd", stub.request.URL.String())
			require.Equal(t, "Bearer subscription-fixture", stub.request.Header.Get("Authorization"))
			require.Equal(t, "workspace-fixture", stub.request.Header.Get("ChatGPT-Account-ID"))
			require.True(t, HTTPUpstreamRedirectsDisabled(stub.request.Context()))
			require.JSONEq(t, string(offer), string(stub.body))
			if code == 201 {
				require.ErrorIs(t, err, context.Canceled)
				require.Equal(t, "9f86d081884c7d659a2feaa0c55ad015", result.ProviderSessionRef)
			} else if code == 429 {
				var cooldown *OpenAI429CooldownError
				require.ErrorAs(t, err, &cooldown)
				require.Empty(t, result.ProviderSessionRef)
			} else {
				require.ErrorIs(t, err, ErrLiveUnavailable)
			}
		})
	}
}

func TestSkydiveGroupChangedAfterSnapshot(t *testing.T) {
	target := SkydiveTarget{GroupID: 1005, AccountID: 9}
	offer := []byte(`{"session":{"type":"skydive"},"transport":{"type":"webrtc","sdp":"v=0"}}`)
	for name, edit := range map[string]func(*Account, *Group){
		"subscription":        func(_ *Account, g *Group) { g.SubscriptionType = SubscriptionTypeSubscription },
		"shared":              func(_ *Account, g *Group) { g.IsExclusive = false },
		"unrestricted":        func(_ *Account, g *Group) { g.ModelAllowlist.Enabled = false },
		"multiple models":     func(_ *Account, g *Group) { g.ModelAllowlist.Models = []string{"skydive", "gpt-4"} },
		"fallback":            func(_ *Account, g *Group) { g.FallbackGroupID = &g.ID },
		"fallback on invalid": func(_ *Account, g *Group) { g.FallbackGroupIDOnInvalidRequest = &g.ID },
		"privacy":             func(_ *Account, g *Group) { g.RequirePrivacySet = true },
		"wrong group":         func(_ *Account, g *Group) { g.ID++ },
		"membership removed":  func(a *Account, _ *Group) { a.AccountGroups = nil },
		"opt-in revoked":      func(a *Account, _ *Group) { a.Extra = nil },
	} {
		t.Run(name, func(t *testing.T) {
			resetOpenAIAdvancedSchedulerSettingCacheForTest()
			a := Account{ID: target.AccountID, GroupIDs: []int64{target.GroupID}, AccountGroups: skydiveTestBinding(target.AccountID, target.GroupID), Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 1,
				Extra: map[string]any{"skydive_enabled": true}, Credentials: map[string]any{"access_token": "fixture", "chatgpt_account_id": "workspace-fixture"}}
			repo := &skydiveCooldownRepo{schedulerTestOpenAIAccountRepo: schedulerTestOpenAIAccountRepo{accounts: []Account{a}}, current: &a}
			upstream := &skyStub{}
			var held, released []int64
			s := &OpenAIGatewayService{cfg: &config.Config{}, accountRepo: repo, httpUpstream: upstream, cache: &schedulerTestGatewayCache{},
				concurrencyService: NewConcurrencyService(skydiveRecoveryCache{schedulerTestConcurrencyCache{acquiredIDs: &held, releasedIDs: &released}})}
			require.NoError(t, s.SkydiveReady(t.Context(), target))
			a.AccountGroups = skydiveTestBinding(target.AccountID, target.GroupID)
			edit(&a, a.AccountGroups[0].Group)
			require.ErrorIs(t, s.SkydiveReady(t.Context(), target), ErrLiveUnavailable)
			_, err := s.ServeSkydiveLease(t.Context(), target, offer, nil)
			require.Error(t, err)
			require.Nil(t, upstream.request)
			require.Equal(t, held, released)
		})
	}
}
