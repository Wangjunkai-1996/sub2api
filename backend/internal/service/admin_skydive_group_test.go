//go:build unit

package service

import (
	"context"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/pkg/adminaccess"
	"github.com/stretchr/testify/require"
)

type appendSkydiveAccountRepo struct {
	AccountRepository
	calls int
}

func (r *appendSkydiveAccountRepo) AppendSkydiveGroup(_ context.Context, _, _ int64) (bool, error) {
	r.calls++
	return true, nil
}

func TestAppendSkydiveGroupScope(t *testing.T) {
	t.Setenv("KKAI_SKYDIVE_GROUP_ID", "23")
	t.Setenv("KKAI_SKYDIVE_ACCOUNT_ID", "17")
	repo := &appendSkydiveAccountRepo{}
	groups := &groupRepoStubForAdmin{getByIDByID: map[int64]*Group{23: {ID: 23, Platform: PlatformOpenAI}}}
	s := &adminServiceImpl{cfg: &config.Config{}, accountRepo: repo, groupRepo: groups}
	ctx := t.Context()
	_, err := s.AppendSkydiveGroup(adminaccess.WithPrincipal(ctx, &adminaccess.Principal{}), 17, 23)
	require.Error(t, err)
	for _, pair := range [][2]int64{{0, 23}, {17, 0}, {18, 23}, {17, 24}} {
		_, err = s.AppendSkydiveGroup(ctx, pair[0], pair[1])
		require.Error(t, err)
	}
	s.cfg.RunMode = config.RunModeSimple
	_, err = s.AppendSkydiveGroup(ctx, 17, 23)
	require.Error(t, err)
	s.cfg.SimpleMode.GroupIsolation = true
	groups.getByIDByID[23].Platform = PlatformComposite
	_, err = s.AppendSkydiveGroup(ctx, 17, 23)
	require.Error(t, err)
	groups.getByIDByID[23].Platform = PlatformOpenAI
	require.Zero(t, repo.calls)
	added, err := s.AppendSkydiveGroup(ctx, 17, 23)
	require.NoError(t, err)
	require.True(t, added)
	require.Equal(t, 1, repo.calls)
}

func TestAppendSkydiveGroupLockedPolicy(t *testing.T) {
	a := Account{ID: 17, Platform: PlatformOpenAI, Type: AccountTypeOAuth, Status: StatusActive, Concurrency: 1,
		Credentials: map[string]any{"chatgpt_account_id": "workspace-fixture"}, Extra: map[string]any{"skydive_enabled": true}}
	g := Group{ID: 23, Hydrated: true, Platform: PlatformOpenAI, Status: StatusActive, AllowLive: true, IsExclusive: true, SubscriptionType: SubscriptionTypeStandard,
		ModelAllowlist: GroupModelAllowlist{Enabled: true, Models: []string{"skydive"}}}
	require.NoError(t, ValidateSkydiveGroupBinding(&a, &g))
	for name, mutate := range map[string]func(*Account, *Group){
		"shadow":                 func(a *Account, _ *Group) { a.ParentAccountID = &g.ID },
		"wrong account platform": func(a *Account, _ *Group) { a.Platform = PlatformAnthropic },
		"other account type":     func(a *Account, _ *Group) { a.Type = AccountTypeAPIKey },
		"string opt-in":          func(a *Account, _ *Group) { a.Extra = map[string]any{"skydive_enabled": "true"} },
		"model blocked": func(a *Account, _ *Group) {
			a.Credentials = map[string]any{"chatgpt_account_id": "fixture", "model_mapping": map[string]any{"gpt-4": "gpt-4"}}
		},
		"disabled group":       func(_ *Account, g *Group) { g.Status = "inactive" },
		"other group platform": func(_ *Account, g *Group) { g.Platform = PlatformComposite },
		"subscription group":   func(_ *Account, g *Group) { g.SubscriptionType = SubscriptionTypeSubscription },
		"shared":               func(_ *Account, g *Group) { g.IsExclusive = false },
		"live disabled":        func(_ *Account, g *Group) { g.AllowLive = false },
		"wildcard":             func(_ *Account, g *Group) { g.ModelAllowlist.Models = []string{"*"} },
		"other model":          func(_ *Account, g *Group) { g.ModelAllowlist.Models = []string{"skydive", "gpt-4"} },
		"disabled allowlist":   func(_ *Account, g *Group) { g.ModelAllowlist.Enabled = false },
		"privacy":              func(_ *Account, g *Group) { g.RequirePrivacySet = true },
		"fallback":             func(_ *Account, g *Group) { g.FallbackGroupID = &a.ID },
	} {
		t.Run(name, func(t *testing.T) {
			account, group := a, g
			mutate(&account, &group)
			require.Error(t, ValidateSkydiveGroupBinding(&account, &group))
		})
	}
}
