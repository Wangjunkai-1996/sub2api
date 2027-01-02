//go:build unit

package service

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
)

func TestClaudeInvalidPromptNeedsSafetyEvidence(t *testing.T) {
	for _, platform := range []string{PlatformAnthropic, PlatformOpenAI} {
		t.Run(platform, func(t *testing.T) {
			repo := &contentModerationTestRepo{}
			users := &contentModerationTestUserRepo{user: &User{ID: 501, Role: RoleUser, Status: StatusActive}}
			svc := NewContentModerationService(&contentModerationTestSettingRepo{values: map[string]string{
				SettingKeyRiskControlEnabled: "true", SettingKeyContentModerationConfig: `{"enabled":false,"mode":"off","all_groups":true,"auto_ban_enabled":true,"ban_threshold":1,"violation_window_hours":24}`,
			}}, repo, nil, nil, users, nil, nil, nil)
			t.Cleanup(svc.Stop)
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			account := &Account{Platform: platform, Type: AccountTypeAPIKey}
			const model = "claude-opus-4-6"
			payload := []byte(`{"error":{"code":"invalid_prompt","message":"Malformed input."}}`)
			if MarkClaudeSafeguardErrorForAccount(c, account, http.StatusBadRequest, payload, nil, model) {
				mark := GetOpsCyberPolicy(c)
				require.NotNil(t, mark)
				svc.RecordCyberPolicyEvent(t.Context(), CyberPolicyRecordInput{RequestID: "invalid", UserID: 501, Endpoint: "/v1/messages", Provider: mark.EffectiveProvider(platform), Action: mark.EffectiveAction(), Category: mark.EffectiveCategory(), Model: model, UpstreamStatus: 400, UpstreamMessage: mark.Message})
			}
			require.Equal(t, StatusActive, users.user.Status)
			require.Empty(t, repo.snapshotLogs())
			require.Nil(t, GetOpsCyberPolicy(c))
			require.True(t, MarkClaudeSafeguardErrorForAccount(c, account, 400, []byte(`{"error":{"code":"invalid_prompt","message":"Declined by frontier_llm safeguards."}}`), nil, model))
			require.NotNil(t, GetOpsCyberPolicy(c))
		})
	}
}

func TestClaudeRelayInvalidPromptKeepsOpenAIWarningLogOnly(t *testing.T) {
	account := &Account{Platform: PlatformOpenAI, Type: AccountTypeAPIKey}
	for name, body := range map[string]string{
		"explicit":      `{"error":{"type":"invalid_request_error","code":"invalid_prompt","message":"Invalid prompt: your prompt was flagged as potentially violating our usage policy."}}`,
		"missing_code":  `{"error":{"type":"invalid_request_error","message":"Invalid prompt: your prompt was flagged as potentially violating our usage policy."}}`,
		"relay_wrapped": `{"error":{"type":"new_api_error","code":"bad_request","message":"Invalid prompt: your prompt was flagged as potentially violating our usage policy. Please try again with a different prompt."}}`,
	} {
		t.Run(name, func(t *testing.T) {
			c, _ := gin.CreateTestContext(httptest.NewRecorder())
			payload := []byte(body)
			require.False(t, MarkClaudeSafeguardErrorForAccount(c, account, 400, payload, nil, "claude-opus-4-6"))
			require.True(t, MarkOpenAIUpstreamSafetyEvent(c, 400, payload, "relay"))
			require.Nil(t, GetOpsCyberPolicy(c))
			require.NotNil(t, GetOpsOpenAISafety(c))
		})
	}
	hit, category, _ := DetectClaudeSafeguardError(400, []byte(`{"error":{"code":"invalid_prompt","message":"Your prompt was flagged as potentially violating our usage policy.","details":{"category":"frontier_llm"}}}`))
	require.True(t, hit)
	require.Equal(t, ContentModerationActionClaudeSafeguard+":frontier_llm", category)
}
