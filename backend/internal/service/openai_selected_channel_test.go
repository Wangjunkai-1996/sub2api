//go:build unit

package service

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestSelectedChannelFollowsTransport(t *testing.T) {
	groupID := int64(10)
	gateway := &OpenAIGatewayService{channelService: newTestChannelService(makeStandardRepo(Channel{
		ID: 1, Status: StatusActive, GroupIDs: []int64{groupID}, RestrictModels: true,
		BillingModelSource: BillingModelSourceUpstream,
		ModelMapping:       map[string]map[string]string{PlatformOpenAI: {"public": "alias"}},
		ModelPricing:       []ChannelModelPricing{{Platform: PlatformOpenAI, Models: []string{"gpt-5.4"}}},
	}, map[int64]string{groupID: PlatformOpenAI}))}
	account := &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey, Extra: map[string]any{"openai_passthrough": true}, Credentials: map[string]any{"model_mapping": map[string]any{"alias": "gpt-5.4"}}}
	for _, passthrough := range []bool{false, true} {
		got, err := gateway.ResolveWSTurnChannel(t.Context(), &groupID, account, "public", passthrough)
		require.NoError(t, err)
		require.Equal(t, "alias", got.Mapping.MappedModel)
		require.Equal(t, passthrough, got.AccountRestricted)
	}
	for _, anthropic := range []bool{false, true} {
		ctx := WithTokenCountChannel(t.Context(), "public", anthropic, "")
		got, err := gateway.ResolveTokenCountChannel(ctx, &groupID, account)
		require.NoError(t, err)
		require.Equal(t, "alias", got.Mapping.MappedModel)
		require.False(t, got.AccountRestricted)
		require.False(t, gateway.isUpstreamModelRestrictedByChannel(ctx, groupID, account, "routing-alias", false))
	}
}

func TestSelectedChannelFailsClosedDuringBackoff(t *testing.T) {
	groupID := int64(10)
	gateway := &OpenAIGatewayService{channelService: newTestChannelService(&mockChannelRepository{
		listAllFn: func(context.Context) ([]Channel, error) { return nil, errors.New("offline") },
	})}
	ctx := WithTokenCountChannel(t.Context(), "gpt-5.4", false, "")
	_, err := gateway.ResolveWSTurnChannel(ctx, &groupID, &Account{}, "gpt-5.4", false)
	require.Error(t, err)
	_, err = gateway.ResolveTokenCountChannel(ctx, &groupID, &Account{})
	require.Error(t, err)
}
