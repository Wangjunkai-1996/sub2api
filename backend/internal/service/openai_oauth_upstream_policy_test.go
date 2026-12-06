package service

import (
	"context"
	"errors"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/stretchr/testify/require"
)

type codexPolicySettingRepo struct {
	SettingRepository
	value string
	err   error
	reads int
}

func (r *codexPolicySettingRepo) GetValue(_ context.Context, key string) (string, error) {
	if key != SettingKeyOpenAIOAuthCodexUpstreamEnabled {
		panic("unexpected setting key")
	}
	r.reads++
	return r.value, r.err
}

func TestCodexOAuthUpstreamSetting(t *testing.T) {
	repo := &codexPolicySettingRepo{err: ErrSettingNotFound}
	first := &OpenAIGatewayService{settingService: &SettingService{settingRepo: repo}}
	second := &OpenAIGatewayService{settingService: &SettingService{settingRepo: repo}}
	ctx := context.Background()
	turn := first.WithCodexOAuthUpstreamSetting(ctx, true)
	require.True(t, CodexOAuthUpstreamEnabled(turn))
	require.False(t, CodexOAuthUpstreamEnabled(first.WithCodexOAuthUpstreamSetting(turn, false)))
	require.Equal(t, 1, repo.reads)
	repo.err, repo.value = nil, "false"
	require.False(t, CodexOAuthUpstreamEnabled(second.WithCodexOAuthUpstreamSetting(ctx, true)))
	require.True(t, CodexOAuthUpstreamEnabled(turn))
	for _, invalid := range []string{"", "TRUE", "1"} {
		repo.value = invalid
		failed := first.WithCodexOAuthUpstreamSetting(ctx, true)
		require.True(t, CodexOAuthUpstreamSettingUnavailable(failed))
		require.False(t, CodexOAuthUpstreamEnabled(failed))
	}
	repo.err, repo.value = errors.New("db unavailable"), "true"
	require.True(t, CodexOAuthUpstreamSettingUnavailable(first.WithCodexOAuthUpstreamSetting(ctx, true)))
	repo.err = nil
	require.True(t, CodexOAuthUpstreamEnabled(second.WithCodexOAuthUpstreamSetting(ctx, true)))
}

func TestCodexOAuthExistingSharedRelaysRequireExplicitEnable(t *testing.T) {
	cfg := &config.Config{}
	cfg.Gateway.NewAPIAttribution.SharedRelays = []config.NewAPISharedRelay{{Namespace: "shared"}}
	repo := &codexPolicySettingRepo{err: ErrSettingNotFound}
	settings := &SettingService{cfg: cfg, settingRepo: repo}
	gateway := &OpenAIGatewayService{cfg: cfg, settingService: settings}
	ctx := context.Background()
	require.False(t, CodexOAuthUpstreamEnabled(gateway.WithCodexOAuthUpstreamSetting(ctx, true)))
	require.False(t, settings.parseSettings(nil).OpenAIOAuthCodexUpstreamEnabled)
	repo.err, repo.value = nil, "true"
	require.True(t, CodexOAuthUpstreamEnabled(gateway.WithCodexOAuthUpstreamSetting(ctx, true)))
	require.True(t, settings.parseSettings(map[string]string{SettingKeyOpenAIOAuthCodexUpstreamEnabled: "true"}).OpenAIOAuthCodexUpstreamEnabled)
	repo.value = "false"
	require.False(t, CodexOAuthUpstreamEnabled(gateway.WithCodexOAuthUpstreamSetting(ctx, true)))
}

type codexPolicyAccountRepo struct {
	AccountRepository
	parent  *Account
	batches []int
	reads   int
}

func (r *codexPolicyAccountRepo) GetByID(context.Context, int64) (*Account, error) {
	r.reads++
	return r.parent, nil
}

func (r *codexPolicyAccountRepo) GetByIDs(_ context.Context, ids []int64) ([]*Account, error) {
	r.batches = append(r.batches, len(ids))
	return []*Account{r.parent}, nil
}

func TestCodexOAuthUpstreamPolicy(t *testing.T) {
	cfg := &config.Config{}
	cfg.Gateway.OpenAIWS = config.GatewayOpenAIWSConfig{Enabled: true, OAuthEnabled: true, ResponsesWebsocketsV2: true, ModeRouterV2Enabled: true}
	s := &OpenAIGatewayService{cfg: cfg, settingService: &SettingService{settingRepo: &codexPolicySettingRepo{value: "true"}}}
	ctx := s.WithCodexOAuthUpstreamSetting(context.Background(), true)
	base := Account{ID: 91, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Concurrency: 1, Extra: map[string]any{"openai_oauth_responses_websockets_v2_mode": OpenAIWSIngressModeOff}}
	require.True(t, s.CodexOAuthUpstreamEligible(ctx, &base))
	require.True(t, s.isOpenAIAccountTransportCompatible(ctx, &base, OpenAIUpstreamTransportResponsesWebsocketV2Ingress))
	require.False(t, s.isOpenAIAccountTransportCompatible(context.Background(), &base, OpenAIUpstreamTransportResponsesWebsocketV2Ingress))
	for _, tc := range []struct {
		name   string
		mutate func(*Account, *config.GatewayOpenAIWSConfig)
	}{
		{"API key", func(a *Account, _ *config.GatewayOpenAIWSConfig) { a.Type = AccountTypeAPIKey }},
		{"setup token", func(a *Account, _ *config.GatewayOpenAIWSConfig) { a.Type = AccountTypeSetupToken }},
		{"other platform", func(a *Account, _ *config.GatewayOpenAIWSConfig) { a.Platform = PlatformGrok }},
		{"PAT", func(a *Account, _ *config.GatewayOpenAIWSConfig) {
			a.Credentials = map[string]any{"auth_mode": OpenAIAuthModePersonalAccessToken}
		}},
		{"agent identity", func(a *Account, _ *config.GatewayOpenAIWSConfig) {
			a.Credentials = map[string]any{"auth_mode": OpenAIAuthModeAgentIdentity}
		}},
		{"account HTTP", func(a *Account, _ *config.GatewayOpenAIWSConfig) {
			a.Extra = map[string]any{"openai_ws_force_http": true}
		}},
		{"raw passthrough", func(a *Account, _ *config.GatewayOpenAIWSConfig) {
			a.Extra = map[string]any{"openai_passthrough": true}
		}},
		{"global HTTP", func(_ *Account, c *config.GatewayOpenAIWSConfig) { c.ForceHTTP = true }},
		{"global WS disabled", func(_ *Account, c *config.GatewayOpenAIWSConfig) { c.Enabled = false }},
		{"OAuth WS disabled", func(_ *Account, c *config.GatewayOpenAIWSConfig) { c.OAuthEnabled = false }},
		{"v2 disabled", func(_ *Account, c *config.GatewayOpenAIWSConfig) { c.ResponsesWebsocketsV2 = false }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			account := base
			conf := *cfg
			tc.mutate(&account, &conf.Gateway.OpenAIWS)
			gw := &OpenAIGatewayService{cfg: &conf}
			require.False(t, gw.CodexOAuthUpstreamEligible(ctx, &account))
		})
	}
	s.pluginManager = &PluginManager{}
	s.pluginManager.route.Store(&pluginRoute{rolloutPercent: 100, unavailable: "offline"})
	require.False(t, s.CodexOAuthUpstreamEligible(ctx, &base))
	s.pluginManager = nil

	parent := base
	shadow := base
	shadow.ParentAccountID = &parent.ID
	repo := &codexPolicyAccountRepo{parent: &parent}
	s.accountRepo = repo
	require.True(t, s.CodexOAuthUpstreamEligible(ctx, &shadow))
	parent.Credentials = map[string]any{"auth_mode": OpenAIAuthModePersonalAccessToken}
	require.False(t, s.CodexOAuthUpstreamEligible(ctx, &shadow))
	parent.Credentials["auth_mode"] = OpenAIAuthModeAgentIdentity
	require.False(t, s.CodexOAuthUpstreamEligible(ctx, &shadow))
	repo.parent = nil
	require.False(t, s.CodexOAuthUpstreamEligible(ctx, &shadow))

	parent.Credentials = nil
	repo.parent = &parent
	accounts := []Account{shadow, shadow}
	for i := range 129 {
		other := shadow
		id := int64(1000 + i)
		other.ParentAccountID = &id
		accounts = append(accounts, other)
	}
	snapshot := s.withCodexShadowCandidateParents(ctx, accounts)
	require.Equal(t, []int{128, 2}, repo.batches)
	before := repo.reads
	require.True(t, s.CodexOAuthUpstreamEligible(snapshot, &shadow))
	require.False(t, s.CodexOAuthUpstreamEligible(snapshot, &accounts[2]))
	require.Equal(t, before, repo.reads)
	fresh := base
	fresh.Extra = map[string]any{"openai_ws_force_http": true}
	repo.parent = &fresh
	require.False(t, s.CodexOAuthWSAdmissionCurrent(ctx, &base, true))
	require.True(t, s.CodexOAuthWSAdmissionCurrent(ctx, &base, false))
	fresh.Extra = nil
	require.False(t, s.CodexOAuthWSAdmissionCurrent(ctx, &base, false))
	fresh.Credentials = map[string]any{"chatgpt_account_id": "another"}
	require.False(t, s.CodexOAuthWSAdmissionCurrent(ctx, &base, true))

}
