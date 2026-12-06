package service

import (
	"context"
	"errors"
	"log/slog"
	"slices"

	"github.com/Wei-Shaw/sub2api/internal/pkg/ctxkey"
)

type codexOAuthSettingKey struct{}
type codexOAuthSetting uint8

const (
	codexOAuthOff codexOAuthSetting = iota
	codexOAuthOn
	codexOAuthUnavailable
)

// WithCodexOAuthUpstreamSetting reads the shared setting once per logical turn.
// Existing shared relays collect signed receipts with legacy transport until
// the operator turns on OAuth forwarding. Fresh installs store true explicitly.
func (s *OpenAIGatewayService) WithCodexOAuthUpstreamSetting(ctx context.Context, standard bool) context.Context {
	setting := codexOAuthOff
	if standard {
		setting = codexOAuthUnavailable
		failure := "service_missing"
		if s != nil && s.settingService != nil && s.settingService.settingRepo != nil {
			raw, err := s.settingService.settingRepo.GetValue(ctx, SettingKeyOpenAIOAuthCodexUpstreamEnabled)
			switch {
			case errors.Is(err, ErrSettingNotFound):
				setting = codexOAuthOff
				if s.cfg == nil || len(s.cfg.Gateway.NewAPIAttribution.SharedRelays) == 0 {
					setting = codexOAuthOn
				}
			case err == nil && raw == "true":
				setting = codexOAuthOn
			case err == nil && raw == "false":
				setting = codexOAuthOff
			case err != nil:
				failure = "read_failed"
			default:
				failure = "invalid_value"
			}
		}
		if setting == codexOAuthUnavailable {
			requestID, _ := ctx.Value(ctxkey.RequestID).(string)
			slog.WarnContext(ctx, "openai.codex_upstream.setting_unavailable", "reason", failure, "request_id", requestID)
		}
	}
	return context.WithValue(ctx, codexOAuthSettingKey{}, setting)
}

func CodexOAuthUpstreamEnabled(ctx context.Context) bool {
	return ctx != nil && ctx.Value(codexOAuthSettingKey{}) == codexOAuthOn
}

func CodexOAuthUpstreamSettingUnavailable(ctx context.Context) bool {
	return ctx != nil && ctx.Value(codexOAuthSettingKey{}) == codexOAuthUnavailable
}

// CodexOAuthUpstreamEligible checks the selected account's transport constraints
// and actual credential source, including shadow accounts.
func (s *OpenAIGatewayService) CodexOAuthUpstreamEligible(ctx context.Context, account *Account) bool {
	return s.codexOAuthPolicyReason(ctx, account) == codexOAuthTransportReason
}

// Candidates need only the boolean. Log the bounded reason once when an
// account is actually selected for forwarding.
func (s *OpenAIGatewayService) codexOAuthSelectedForTransport(ctx context.Context, account *Account, ingress OpenAIClientTransport) bool {
	reason := s.codexOAuthPolicyReason(ctx, account)
	if account != nil && ctx != nil && ctx.Value(codexOAuthSettingKey{}) != nil {
		slog.DebugContext(ctx, "openai.codex_upstream.policy", "account_id", account.ID,
			"ingress", ingress, "enabled", CodexOAuthUpstreamEnabled(ctx), "reason", reason)
	}
	return reason == codexOAuthTransportReason
}

func (s *OpenAIGatewayService) codexOAuthPolicyReason(ctx context.Context, account *Account) string {
	switch {
	case CodexOAuthUpstreamSettingUnavailable(ctx):
		return "setting_unavailable"
	case !CodexOAuthUpstreamEnabled(ctx):
		return "setting_disabled"
	case s == nil || s.cfg == nil:
		return "config_missing"
	case account == nil || !account.IsOpenAIOAuth():
		return "account_not_openai_oauth"
	case s.pluginManager.ShouldRouteOpenAIOAuth(account):
		return "plugin"
	case account.IsOpenAIPassthroughEnabled():
		return "raw_http_passthrough"
	case account.IsOpenAIWSForceHTTPEnabled():
		return "account_force_http"
	case s.cfg.Gateway.OpenAIWS.ForceHTTP:
		return "global_force_http"
	case !s.cfg.Gateway.OpenAIWS.Enabled:
		return "global_disabled"
	case !s.cfg.Gateway.OpenAIWS.OAuthEnabled:
		return "oauth_disabled"
	case !s.cfg.Gateway.OpenAIWS.ResponsesWebsocketsV2:
		return "ws_v2_disabled"
	case account.Concurrency <= 0:
		return "account_concurrency_invalid"
	}
	credential := account
	if account.IsShadow() {
		if s.accountRepo == nil {
			return "shadow_parent_unavailable"
		}
		var err error
		credential, err = resolveCredentialAccount(ctx, s.accountRepo, account)
		if err != nil {
			return "shadow_parent_unavailable"
		}
	}
	if credential.IsOpenAIPersonalAccessToken() || credential.IsOpenAIAgentIdentity() {
		return "credential_not_chatgpt_oauth"
	}
	return codexOAuthTransportReason
}

// A native socket retains its originally selected account and egress. Before
// another turn, check the authority for changes to that account's transport
// eligibility instead of continuing on a stale handshake snapshot.
func (s *OpenAIGatewayService) CodexOAuthWSAdmissionCurrent(ctx context.Context, selected *Account, active bool) bool {
	if !CodexOAuthUpstreamEnabled(ctx) || selected == nil || !selected.IsOpenAIOAuth() {
		return !active
	}
	if s == nil || s.accountRepo == nil {
		return s.CodexOAuthUpstreamEligible(ctx, selected) == active
	}
	latest, err := s.accountRepo.GetByID(ctx, selected.ID)
	if err != nil || latest == nil {
		return false
	}
	if active && (latest.GetChatGPTAccountID() != selected.GetChatGPTAccountID() ||
		latest.EgressRevision != selected.EgressRevision ||
		latest.IsShadow() != selected.IsShadow() ||
		(latest.IsShadow() && *latest.ParentAccountID != *selected.ParentAccountID)) {
		return false
	}
	return s.CodexOAuthUpstreamEligible(ctx, latest) == active
}

type codexShadowCandidateParentsKey struct{}

// The bulk candidate filter shares parent lookups between health and transport
// checks. The final selected-account check uses the original context.
func (s *OpenAIGatewayService) withCodexShadowCandidateParents(ctx context.Context, accounts []Account) context.Context {
	if s.accountRepo == nil {
		return ctx
	}
	parents := make(map[int64]*Account)
	var ids []int64
	for i := range accounts {
		account := &accounts[i]
		if !account.IsShadow() || !account.IsOpenAIOAuth() {
			continue
		}
		id := *account.ParentAccountID
		if _, seen := parents[id]; !seen {
			parents[id] = nil
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		return ctx
	}
	for batch := range slices.Chunk(ids, 128) {
		rows, err := s.accountRepo.GetByIDs(ctx, batch)
		if err != nil {
			continue
		}
		for _, row := range rows {
			if row != nil {
				parents[row.ID] = row
			}
		}
	}
	return context.WithValue(ctx, codexShadowCandidateParentsKey{}, parents)
}
