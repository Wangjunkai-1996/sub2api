package service

import (
	"context"
	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
	"io"
	"net/http"
	"strings"
	"testing"
)

func TestSkydiveCapability(t *testing.T) {
	a := &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Credentials: map[string]any{"base_url": "https://media.example.invalid"}, Concurrency: 1}
	require.False(t, a.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilitySkydive))
	a.Extra = map[string]any{"skydive_enabled": true}
	require.True(t, a.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilitySkydive))
	a.Concurrency = 2
	require.False(t, a.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilitySkydive))
	a.Concurrency = 1
	a.Type = AccountTypeOAuth
	require.False(t, a.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilitySkydive))
	require.True(t, a.SupportsOpenAIEndpointCapability(OpenAIEndpointCapabilityLive))
	require.False(t, ValidSkydiveOffer([]byte(`{"session":{"type":"other"},"transport":{"type":"webrtc","sdp":"v=0"}}`)))
	require.True(t, ValidSkydiveOffer([]byte(`{"session":{"type":"skydive"},"transport":{"type":"webrtc","sdp":"v=0"}}`)))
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
	oauth := Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Schedulable: true, Concurrency: 1, Priority: 1}
	eligible := Account{ID: 2, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, Priority: 10,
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
		err := svc.ServeSkydiveLease(ctx, &group, offer, func(msg []byte) error {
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
	a := Account{ID: 1, Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Status: StatusActive, Schedulable: true, Concurrency: 1, Extra: map[string]any{"skydive_enabled": true}, Credentials: map[string]any{"api_key": "fake", "base_url": "https://media.example.invalid"}}
	s := &OpenAIGatewayService{cfg: &config.Config{}, accountRepo: schedulerTestOpenAIAccountRepo{accounts: []Account{a}}}
	require.False(t, s.SkydiveReady(t.Context(), nil))
	require.True(t, s.SkydiveReady(t.Context(), &group))
	a.Extra["skydive_enabled"] = false
	require.False(t, s.SkydiveReady(t.Context(), &group))
	a.Extra["skydive_enabled"] = true
	a.Credentials["base_url"] = "https://media.example.invalid/?bad=1"
	require.False(t, s.SkydiveReady(t.Context(), &group))
	a.Credentials["base_url"] = "https://media.example.invalid"
	delete(a.Credentials, "api_key")
	require.False(t, s.SkydiveReady(t.Context(), &group))
}
