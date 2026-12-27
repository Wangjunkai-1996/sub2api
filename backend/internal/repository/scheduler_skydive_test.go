package repository

import (
	"context"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/stretchr/testify/require"
)

func TestSkydiveSchedulingProjection(t *testing.T) {
	a := service.Account{ID: 1, Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey, Concurrency: 1, Credentials: map[string]any{"base_url": "https://media.example.invalid"}, Extra: map[string]any{"skydive_enabled": true}}
	projected := buildSchedulerMetadataAccount(a)
	require.True(t, projected.SupportsOpenAIEndpointCapability(service.OpenAIEndpointCapabilitySkydive))
	parent := int64(100)
	a.ParentAccountID = &parent
	shadow := buildSchedulerMetadataAccount(a)
	require.False(t, shadow.SupportsOpenAIEndpointCapability(service.OpenAIEndpointCapabilitySkydive))
}

type skydiveSnapshotCache struct {
	service.SchedulerCache
	candidates []service.Account
	full       service.Account
	reads      []int64
}

func (c *skydiveSnapshotCache) GetSnapshotValues(context.Context, service.SchedulerBucket) ([]service.Account, bool, error) {
	return append([]service.Account(nil), c.candidates...), true, nil
}

func (c *skydiveSnapshotCache) GetAccount(_ context.Context, id int64) (*service.Account, error) {
	c.reads = append(c.reads, id)
	return &c.full, nil
}

type skydiveCurrentAccount struct {
	service.AccountRepository
	current service.Account
}

func (r *skydiveCurrentAccount) GetByID(context.Context, int64) (*service.Account, error) {
	return &r.current, nil
}

func TestSkydiveReadinessWithSchedulerSnapshot(t *testing.T) {
	group := int64(33)
	account := service.Account{
		ID: 9, GroupIDs: []int64{group}, Platform: service.PlatformOpenAI, Type: service.AccountTypeOAuth,
		Status: service.StatusActive, Schedulable: true, Concurrency: 1, UpdatedAt: time.Now(),
		Extra:       map[string]any{"skydive_enabled": true},
		Credentials: map[string]any{"chatgpt_account_id": "fixture-workspace", "access_token": "fixture-only"},
	}
	projected := buildSchedulerMetadataAccount(account)
	require.NotContains(t, projected.Credentials, "access_token")
	require.True(t, projected.SupportsOpenAIEndpointCapability(service.OpenAIEndpointCapabilitySkydive))

	cfg := &config.Config{}
	cache := &skydiveSnapshotCache{candidates: []service.Account{account}, full: account}
	snapshot := service.NewSchedulerSnapshotService(cache, nil, nil, nil, cfg)
	repo := &skydiveCurrentAccount{current: account}
	repo.current.AccountGroups = []service.AccountGroup{{AccountID: account.ID, GroupID: group, Group: &service.Group{
		ID: group, Platform: service.PlatformOpenAI, Status: service.StatusActive, Hydrated: true, AllowLive: true, IsExclusive: true, SubscriptionType: service.SubscriptionTypeStandard,
		ModelAllowlist: service.GroupModelAllowlist{Enabled: true, Models: []string{"skydive"}},
	}}}
	gateway := service.NewOpenAIGatewayService(repo, nil, nil, nil, nil, nil, nil, cfg, snapshot,
		nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil, nil)
	require.NoError(t, gateway.SkydiveReady(t.Context(), service.SkydiveTarget{GroupID: group, AccountID: account.ID}))
	require.Empty(t, cache.reads, "a full database row needs no scheduler cache lookup")

	ineligible := projected
	ineligible.ID++
	ineligible.Extra = nil
	cache.candidates = []service.Account{ineligible, projected}
	require.NoError(t, gateway.SkydiveReady(t.Context(), service.SkydiveTarget{GroupID: group, AccountID: account.ID}))
	require.Equal(t, []int64{account.ID}, cache.reads, "only eligible projections need a full lookup")

	for name, change := range map[string]func(*service.Account){
		"revoked":  func(a *service.Account) { a.Extra = nil },
		"moved":    func(a *service.Account) { a.GroupIDs = []int64{group + 1} },
		"disabled": func(a *service.Account) { a.Schedulable = false },
		"wrong ID": func(a *service.Account) { a.ID++ },
		"no token": func(a *service.Account) { delete(a.Credentials, "access_token") },
		"model denied": func(a *service.Account) {
			a.Credentials["model_mapping"] = map[string]any{"another-model": "another-model"}
		},
	} {
		t.Run(name, func(t *testing.T) {
			cache.full = *account.CloneForRequest()
			change(&cache.full)
			require.Error(t, gateway.SkydiveReady(t.Context(), service.SkydiveTarget{GroupID: group, AccountID: account.ID}))
		})
	}
}
