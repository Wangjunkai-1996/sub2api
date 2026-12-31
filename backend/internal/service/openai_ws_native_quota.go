package service

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
)

func isOpenAIQuotaOAuthAccount(a *Account) bool {
	return a != nil && a.IsOpenAIOAuth() && !a.IsShadow()
}

// Only an authenticated native upstream can identify its own exhausted account.
// Never classify a client error, a policy failure or a free-form message by text.
func nativeWSQuotaPath(account *Account, model, event string, body []byte) string {
	if !isOpenAIQuotaOAuthAccount(account) || isCodexSparkModel(model) || !isOpenAIUsageLimitReachedError(body) {
		return ""
	}
	root := gjson.ParseBytes(body)
	if !root.IsObject() || root.Get("type").Str != event || hasDuplicateJSONObjectKeys(root) {
		return ""
	}
	path := "error"
	switch event {
	case "error":
		if gjson.GetBytes(body, "response.error").IsObject() {
			return ""
		}
	case "response.failed":
		response := root.Get("response")
		if root.Get("error").IsObject() || !response.IsObject() || hasDuplicateJSONObjectKeys(response) {
			return ""
		}
		if status := response.Get("status"); status.Exists() && status.Str != "failed" {
			return ""
		}
		path = "response.error"
	default:
		return ""
	}
	detail := root.Get(path)
	if !detail.IsObject() || hasDuplicateJSONObjectKeys(detail) {
		return ""
	}
	for _, field := range []string{"status", "status_code"} {
		for _, obj := range []gjson.Result{root, detail} {
			if v := obj.Get(field); v.Exists() && v.Type != gjson.Null && v.String() != "429" {
				return ""
			}
		}
	}
	matched := false
	for _, key := range []string{"type", "code"} {
		switch strings.ToLower(strings.TrimSpace(detail.Get(key).String())) {
		case "usage_limit_reached":
			matched = true
		case "", "rate_limit_error", "rate_limit_exceeded":
		default:
			return ""
		}
	}
	for _, key := range []string{"scope", "param", "model", "limit_scope"} {
		if detail.Get(key).String() != "" || root.Get(key).String() != "" && key != "model" {
			return ""
		}
	}
	if code := root.Get("code"); code.Exists() && code.Type != gjson.Null && code.String() != "usage_limit_reached" {
		return ""
	}
	if !matched || openAIStreamFailureStatus(body, "") != http.StatusTooManyRequests ||
		isOpenAIImageRateLimitError(http.StatusTooManyRequests, body) ||
		isOpenAIUpstreamSafetyRefusal(http.StatusTooManyRequests, body) || isOpenAISessionBlockedCyberPolicy(body) {
		return ""
	}
	return path
}

// Preserve correlation, terminal and usage fields. Drop the whole upstream error
// (including private reset times) and any duplicate public message fields.
func nativeWSClientQuota(body []byte, path string) []byte {
	const detail = `{"type":"upstream_error","code":"upstream_account_quota","message":"当前模型的一条上游线路额度已用尽。本步没有正常完成。请先核对上一步工具结果，避免重复执行。"}`
	out, err := sjson.SetRawBytes(body, path, []byte(detail))
	if err != nil {
		return body
	}
	for _, key := range []string{"message", "code", "resets_at", "resets_in_seconds"} {
		if gjson.GetBytes(out, key).Exists() {
			out, err = sjson.DeleteBytes(out, key)
			if err != nil {
				return body
			}
		}
	}
	return out
}

func (s *OpenAIGatewayService) nativeWSRuntimeBlocked(account *Account) bool {
	state := s.peekOpenAIAccountRuntimeBlock(account)
	return state.blocked || state.localBlocked || state.cyberPending
}

func (s *OpenAIGatewayService) nativeWSQuotaMode(a *Account) string {
	if s == nil || s.cfg == nil || s.accountRepo == nil || !isOpenAIQuotaOAuthAccount(a) {
		return ""
	}
	mode := s.cfg.Gateway.OpenAIWS.NativeQuotaCheck
	if mode == "observe" || mode == "enforce" {
		return mode
	}
	return ""
}

// Preserve the selected channel mapping. The account mapping must still yield
// the exact model about to be written, without applying it a second time.
func (s *OpenAIGatewayService) nativeWSWriteBlock(ctx context.Context, selected *Account, groupID int64, requested, upstream string) string {
	check, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	latest, err := s.accountRepo.GetByID(check, selected.ID)
	if err != nil || latest == nil || check.Err() != nil {
		return "read_failed"
	}
	if latest.ID != selected.ID || !isOpenAIQuotaOAuthAccount(latest) || latest.GetChatGPTAccountID() != selected.GetChatGPTAccountID() ||
		latest.IsOpenAIWSForceHTTPEnabled() {
		return "account_changed"
	}
	// A composite group can select a member of a different backing group.
	// Recheck a direct membership only when it was part of the original selection.
	if groupID > 0 && selected.matchesSchedulingGroup(&groupID) && !s.openAIAccountMatchesSchedulingGroup(latest, &groupID) {
		return "group_changed"
	}
	if selected.SelectedEgress != nil || selected.LegacyEgressAdmission != nil {
		if _, err := PreserveSelectedAccountEgress(latest, selected); err != nil {
			return "egress_changed"
		}
	}
	if latest.ResolveOpenAIResponsesWebSocketV2Mode(s.cfg.Gateway.OpenAIWS.IngressModeDefault) != selected.ResolveOpenAIResponsesWebSocketV2Mode(s.cfg.Gateway.OpenAIWS.IngressModeDefault) {
		return "transport_changed"
	}
	if upstream == "" || !openAISchedulingModelSupported(check, latest, requested, false) || normalizeOpenAIModelForUpstream(latest, latest.GetMappedModel(requested)) != upstream {
		return "mapping_changed"
	}
	check = context.WithValue(s.withOpenAIQuotaAutoPauseContext(check), skydiveReadOnlyKey{}, true)
	if !latest.IsSchedulableForModelWithContext(check, requested) || latest.getRateLimitRemainingForKey(upstream) > 0 {
		return "not_schedulable"
	}
	if paused, reason := shouldAutoPauseOpenAIAccountByQuota(check, latest); paused {
		return "quota_" + reason.window
	}
	if limits := s.rateLimitService; limits != nil && limits.settingService != nil {
		now := time.Now()
		decision := EvaluateAccountSchedulingThreshold(latest, limits.settingService.GetAccountSchedulingThresholds(check), now)
		if decision.ShouldPause && decision.Until != nil && decision.Until.After(now) {
			return "threshold"
		}
	}
	if check.Err() != nil {
		return "read_failed"
	}
	// A new local block may have been recorded while the read was in flight.
	// Do not clear it on the strength of the earlier snapshot.
	if s.nativeWSRuntimeBlocked(latest) || s.isOpenAIAccountModelRuntimeBlocked(latest, requested) {
		return "runtime_blocked"
	}
	return ""
}
