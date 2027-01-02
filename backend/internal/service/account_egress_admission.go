package service

import (
	"context"
	"errors"
	"strings"
)

func acquireAccountSlotForSelection(
	ctx context.Context,
	concurrency *ConcurrencyService,
	settings *SettingService,
	account *Account,
) (*AcquireResult, error) {
	return acquireAccountSlotForSelectionWithBinding(
		ctx,
		concurrency,
		settings,
		account,
		RequiredAccountEgressBindingFromContext(ctx),
	)
}

func acquireAccountSlotForSelectionWithBinding(
	ctx context.Context,
	concurrency *ConcurrencyService,
	settings *SettingService,
	account *Account,
	requiredBindingID string,
) (*AcquireResult, error) {
	if account == nil {
		return nil, ErrAccountEgressConfigStale
	}
	rollout := AccountEgressPoolRolloutOff
	if settings != nil {
		rollout = settings.GetAccountEgressPoolRolloutMode(ctx)
	}
	// Recheck at acquisition, including every required-binding wait poll.
	// A rollout change may never downgrade a bound pool request to a legacy slot.
	if ctx != nil && ctx.Value(boundResponsesPoolKey{}) != nil &&
		(!isBoundResponsesCandidate(ctx, account) || rollout != AccountEgressPoolRolloutEnforce) {
		return nil, ErrAccountEgressConfigStale
	}
	if !accountSupportsEgressPoolRuntime(account) || account.EgressMode != EgressModePool || rollout != AccountEgressPoolRolloutEnforce {
		if concurrency == nil {
			return &AcquireResult{Acquired: true, ReleaseFunc: func() {}, Account: account.CloneForRequest()}, nil
		}
		admissionCtx := ctx
		if accountUsesLegacyEgressMirror(concurrency, account, rollout) {
			if admission, resolveErr := resolveLegacyAccountEgressAdmission(account); resolveErr == nil {
				admissionCtx = contextWithLegacyAccountEgressAdmission(ctx, admission)
			}
		}
		result, err := concurrency.AcquireAccountSlot(admissionCtx, account.ID, account.Concurrency)
		if result != nil && result.Acquired {
			requestAccount := account.CloneForRequest()
			if result.LegacyEgressAdmission != nil {
				requestAccount.LegacyEgressAdmission = result.LegacyEgressAdmission
			}
			result.Account = requestAccount
		}
		return result, err
	}
	if concurrency == nil {
		return nil, ErrAccountEgressUnavailable
	}
	config, err := settings.schedulingPool(account)
	if err != nil {
		return nil, err
	}
	req := AccountEgressAcquireRequest{
		Config:             config,
		RequiredBindingID:  strings.TrimSpace(requiredBindingID),
		PreferredBindingID: PreferredAccountEgressBindingFromContext(ctx),
		ExcludedBindingIDs: excludedProxyBindings(ctx, account, requiredBindingID),
		ForcePool:          true,
	}
	req.routePreferences(ctx)
	resolved, err := concurrency.AcquireAccountEgress(ctx, req)
	if err != nil {
		return nil, err
	}
	requestAccount, err := withResolvedAccountEgressSelection(account, resolved)
	if err != nil {
		resolved.Lease.Release()
		return nil, err
	}
	return &AcquireResult{
		Acquired:    true,
		ReleaseFunc: resolved.Lease.Release,
		Account:     requestAccount,
		Egress:      resolved,
	}, nil
}

func (s *SettingService) schedulingPool(account *Account) (AccountEgressPoolConfig, error) {
	pool, err := AccountEgressPoolConfigForRuntime(account, 0)
	if err == nil && s != nil && s.cfg != nil {
		// Trial enrollment is supplemental. An explicitly assigned primary
		// must supply ordinary capacity for both ranking and slot acquisition.
		for _, candidate := range pool.Candidates {
			if !candidate.Primary && candidate.RouteID == s.cfg.Gateway.OpenAIResponsesTrialRouteID {
				pool.TrialRouteID = candidate.RouteID
				break
			}
		}
	}
	return pool, err
}

func accountUsesLegacyEgressMirror(
	concurrency *ConcurrencyService,
	account *Account,
	rollout AccountEgressPoolRolloutMode,
) bool {
	if concurrency == nil || concurrency.cache == nil || !accountSupportsEgressPoolRuntime(account) ||
		account.EgressMode != EgressModePool ||
		rollout != AccountEgressPoolRolloutOff {
		return false
	}
	_, supported := concurrency.cache.(AccountEgressLegacySlotCache)
	return supported
}

func isAccountEgressAdmissionError(err error) bool {
	var cooldown *OpenAI429CooldownError
	return errors.Is(err, ErrAccountEgressCapacityFull) ||
		errors.As(err, &cooldown) ||
		errors.Is(err, ErrOpenAI429RecoveryUnavailable) ||
		errors.Is(err, ErrAccountEgressUnavailable) ||
		errors.Is(err, ErrAccountEgressNoRoute) ||
		errors.Is(err, ErrAccountEgressConfigStale)
}

func accountUsesEnforcedEgressPool(ctx context.Context, settings *SettingService, account *Account) bool {
	return settings != nil && accountSupportsEgressPoolRuntime(account) && account.EgressMode == EgressModePool &&
		settings.GetAccountEgressPoolRolloutMode(ctx) == AccountEgressPoolRolloutEnforce
}

// getAccountLoadsForScheduling merges legacy counters with pool lease loads.
// Invalid or unreadable pool state is represented as saturated so a scheduler
// can still use healthy legacy accounts without ever failing a pool open.
func getAccountLoadsForScheduling(
	ctx context.Context,
	concurrency *ConcurrencyService,
	settings *SettingService,
	accounts []*Account,
	fresh bool,
) (map[int64]*AccountLoadInfo, error) {
	loads := make(map[int64]*AccountLoadInfo, len(accounts))
	if concurrency == nil || len(accounts) == 0 {
		return loads, nil
	}

	legacy := make([]AccountWithConcurrency, 0, len(accounts))
	poolConfigs := make([]AccountEgressPoolConfig, 0, len(accounts))
	for _, account := range accounts {
		if account == nil {
			continue
		}
		if !accountUsesEnforcedEgressPool(ctx, settings, account) {
			legacy = append(legacy, AccountWithConcurrency{
				ID:             account.ID,
				MaxConcurrency: account.EffectiveLoadFactor(),
			})
			continue
		}
		config, err := settings.schedulingPool(account)
		if err != nil {
			loads[account.ID] = &AccountLoadInfo{
				AccountID:    account.ID,
				LoadRate:     100,
				EgressStatus: AccountEgressStatusConfigStale,
			}
			continue
		}
		poolConfigs = append(poolConfigs, config)
	}

	var legacyErr error
	if len(legacy) > 0 {
		var legacyLoads map[int64]*AccountLoadInfo
		if fresh {
			legacyLoads, legacyErr = concurrency.GetAccountsLoadBatchFresh(ctx, legacy)
		} else {
			legacyLoads, legacyErr = concurrency.GetAccountsLoadBatch(ctx, legacy)
		}
		for accountID, load := range legacyLoads {
			loads[accountID] = load
		}
	}

	if len(poolConfigs) > 0 {
		poolLoads, err := concurrency.GetAccountEgressLoads(ctx, poolConfigs)
		if err != nil {
			for _, config := range poolConfigs {
				loads[config.AccountID] = &AccountLoadInfo{
					AccountID:    config.AccountID,
					LoadRate:     100,
					EgressStatus: AccountEgressStatusConfigUnavailable,
				}
			}
		} else {
			for _, config := range poolConfigs {
				load, ok := poolLoads[config.AccountID]
				if !ok {
					loads[config.AccountID] = &AccountLoadInfo{
						AccountID:    config.AccountID,
						LoadRate:     100,
						EgressStatus: AccountEgressStatusConfigUnavailable,
					}
					continue
				}
				loads[config.AccountID] = &AccountLoadInfo{
					AccountID:          config.AccountID,
					CurrentConcurrency: load.ActiveTotal,
					WaitingCount:       load.WaitingCount,
					LoadRate:           load.LoadRate,
					EgressStatus:       load.Status,
					EffectiveCapacity:  load.EffectiveCapacity,
				}
			}
		}
	}

	return loads, legacyErr
}

func selectionAccount(acquired *AcquireResult, fallback *Account) *Account {
	// A pool admission attaches the resolved transport to its request-local
	// account and must win. Legacy admission only mirrors the candidate that was
	// used to reserve a slot; prefer the later DB-rechecked account in fallback.
	if acquired != nil && acquired.Account != nil &&
		(acquired.Egress != nil || acquired.LegacyEgressAdmission != nil) {
		return acquired.Account
	}
	if fallback != nil {
		if acquired != nil && acquired.Account != nil && acquired.Account.OpenAI429Attempt != nil {
			requestAccount := *fallback
			requestAccount.OpenAI429Attempt = acquired.Account.OpenAI429Attempt
			return &requestAccount
		}
		return fallback
	}
	if acquired != nil {
		return acquired.Account
	}
	return fallback
}
