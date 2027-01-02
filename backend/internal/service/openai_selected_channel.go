package service

import (
	"context"
	"errors"

	"github.com/Wei-Shaw/sub2api/internal/pkg/apicompat"
)

// OpenAISelectedChannel keeps the forwarding mapping and the admission decision
// on a single channel snapshot after the platform and account are known.
type OpenAISelectedChannel struct {
	Mapping            ChannelMappingResult
	PlatformRestricted bool
	AccountRestricted  bool
}

func (s *OpenAIGatewayService) selectedChannel(ctx context.Context, groupID *int64, model string, upstream func(string) string) (OpenAISelectedChannel, error) {
	decision := OpenAISelectedChannel{Mapping: ChannelMappingResult{MappedModel: model}}
	if groupID == nil || s.channelService == nil {
		return decision, nil
	}
	lk, err := s.channelService.lookupGroupChannelStrict(ctx, *groupID)
	if err != nil || lk == nil {
		return decision, err
	}
	decision.Mapping = resolveMapping(lk, *groupID, model)
	if !lk.channel.RestrictModels {
		return decision, nil
	}
	mapped := decision.Mapping.MappedModel
	if decision.Mapping.BillingModelSource == BillingModelSourceUpstream {
		decision.AccountRestricted = checkRestricted(lk, *groupID, upstream(mapped))
	} else {
		decision.PlatformRestricted = checkRestricted(lk, *groupID, billingModelForRestriction(decision.Mapping.BillingModelSource, model, mapped))
	}
	return decision, nil
}

// ResolveWSTurnChannel follows the active WS transport. Passthrough sends the
// channel model directly even when HTTP forwarding would apply account aliases.
func (s *OpenAIGatewayService) ResolveWSTurnChannel(ctx context.Context, groupID *int64, account *Account, model string, passthrough bool) (OpenAISelectedChannel, error) {
	return s.selectedChannel(ctx, groupID, model, func(mapped string) string {
		if passthrough {
			return mapped
		}
		return normalizeOpenAIModelForUpstream(account, account.GetMappedModel(mapped))
	})
}

type tokenCountChannelKey struct{}
type tokenCountChannel struct {
	model     string
	anthropic bool
	preferred string
}

// WithTokenCountChannel keeps the public model distinct from the scheduling
// alias. Token endpoints apply account mappings even on passthrough accounts.
func WithTokenCountChannel(ctx context.Context, model string, anthropic bool, preferred string) context.Context {
	return context.WithValue(ctx, tokenCountChannelKey{}, tokenCountChannel{model, anthropic, preferred})
}

// ResolveTokenCountChannel mirrors the two token counters' model preparation.
func (s *OpenAIGatewayService) ResolveTokenCountChannel(ctx context.Context, groupID *int64, account *Account) (OpenAISelectedChannel, error) {
	count, ok := ctx.Value(tokenCountChannelKey{}).(tokenCountChannel)
	if !ok {
		return OpenAISelectedChannel{}, errors.New("missing token count model")
	}
	return s.selectedChannel(ctx, groupID, count.model, func(mapped string) string {
		if count.anthropic {
			req := apicompat.AnthropicRequest{Model: mapped}
			applyOpenAICompatModelNormalization(&req)
			mapped = req.Model
		}
		return normalizeOpenAIModelForUpstream(account, resolveOpenAIForwardModel(account, mapped, count.preferred))
	})
}
