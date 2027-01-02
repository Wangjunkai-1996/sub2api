//go:build unit

package handler

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/Wei-Shaw/sub2api/internal/config"
	"github.com/Wei-Shaw/sub2api/internal/model"
	"github.com/Wei-Shaw/sub2api/internal/service"
)

type fakeDiagnoser struct {
	calls []fakeDiagnoseCall
	resp  service.ModelAvailabilityDiagnosis
}

type fakeDiagnoseCall struct {
	GroupID  *int64
	Model    string
	Platform string
}

func (f *fakeDiagnoser) DiagnoseModelAvailabilityForPlatform(
	_ context.Context,
	groupID *int64,
	model, platform string,
) service.ModelAvailabilityDiagnosis {
	f.calls = append(f.calls, fakeDiagnoseCall{
		GroupID:  groupID,
		Model:    model,
		Platform: platform,
	})
	return f.resp
}

func ptrInt64(v int64) *int64 { return &v }

// newTestGinContextWithRequest wraps the bare newTestGinContext helper
// (defined in openai_gateway_cyber_test.go) by additionally attaching a stub
// *http.Request so the classifier can extract c.Request.Context().
func newTestGinContextWithRequest() *gin.Context {
	c := newTestGinContext()
	c.Request = httptest.NewRequest(http.MethodPost, "/test", nil)
	return c
}

func TestCompositeNoAccountRuleKeepsOtherClassifications(t *testing.T) {
	group := &service.Group{Platform: service.PlatformComposite}
	apiKey := &service.APIKey{Group: group}
	status := http.StatusBadRequest
	message := "No upstream account is currently available for this model."
	responses := service.NewErrorPassthroughService(&errorPassthroughRepoStub{rules: []*model.ErrorPassthroughRule{
		{Enabled: true, Priority: 1, MatchMode: model.MatchModeAll, ErrorCodes: []int{503}, ResponseCode: &status},
		{Enabled: true, Priority: 2, MatchMode: model.MatchModeAll, Keywords: []string{"composite_no_available_accounts"},
			Platforms: []string{service.PlatformZhipu}, ResponseCode: &status, CustomMessage: &message},
	}}, nil)

	for _, tt := range []struct {
		name         string
		selectionErr error
		status       int
		wantRewrite  bool
	}{
		{"candidate found in pool", service.ErrNoAvailableAccounts, http.StatusServiceUnavailable, true},
		{"scheduler lookup failure", fmt.Errorf("account store unavailable"), http.StatusServiceUnavailable, false},
		{"unsupported model", service.ErrNoAvailableAccounts, http.StatusNotFound, false},
		{"already classified as rate limited", service.ErrNoAvailableAccounts, http.StatusTooManyRequests, false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			c := newTestGinContextWithRequest()
			ctx := service.WithCompositeCandidatePlatforms(c.Request.Context(), []string{service.PlatformDeepseek, service.PlatformZhipu})
			c.Request = c.Request.WithContext(ctx)
			service.BindErrorPassthroughService(c, responses)
			original := noAccountErrorClassification{Status: tt.status, Message: "default message", RetryAfterSeconds: 30}
			original.applyRetryAfter(c)
			got := customizeCompositeNoAccountResponse(c, apiKey, tt.selectionErr, original)
			if tt.wantRewrite {
				require.Equal(t, status, got.Status)
				require.Equal(t, message, got.Message)
				require.Empty(t, c.Writer.Header().Get("Retry-After"))
				return
			}
			require.Equal(t, original, got)
		})
	}
}

func TestClassifyNoAccountError_NilDiagnoser_Falls503(t *testing.T) {
	c := newTestGinContextWithRequest()
	apiKey := &service.APIKey{GroupID: ptrInt64(7)}

	cls := classifyNoAccountErrorFromGin(c, nil, apiKey, "gpt-5", "gpt-5", service.PlatformOpenAI)

	require.Equal(t, http.StatusServiceUnavailable, cls.Status)
	require.Equal(t, "api_error", cls.ErrType)
	require.False(t, cls.ModelNotFound)
}

func TestClassifySelectionFailureError_RateLimitedPool(t *testing.T) {
	fallback := noAccountErrorClassification{Status: http.StatusServiceUnavailable, ErrType: "api_error", Message: "Service temporarily unavailable"}

	got := classifySelectionFailureError(
		fmt.Errorf("no available accounts supporting model: gpt-5.6-sol (total=3 eligible=0 model_rate_limited=3)"),
		fallback,
	)

	require.Equal(t, http.StatusTooManyRequests, got.Status)
	require.Equal(t, "rate_limit_error", got.ErrType)
	require.Contains(t, got.Message, "rate-limited")
	require.Equal(t, fallback, classifySelectionFailureError(fmt.Errorf("model_rate_limited=0"), fallback))
	require.Equal(t, fallback, classifySelectionFailureError(fmt.Errorf("no available accounts"), fallback))
}

func TestClassifySelectionFailureError_AccountEgressAdmission(t *testing.T) {
	fallback := noAccountErrorClassification{Status: http.StatusNotFound, ErrType: "model_not_found", Message: "fallback", ModelNotFound: true}

	full := classifySelectionFailureError(fmt.Errorf("wrapped: %w", service.ErrAccountEgressCapacityFull), fallback)
	require.Equal(t, http.StatusTooManyRequests, full.Status)
	require.Equal(t, "rate_limit_error", full.ErrType)
	require.Equal(t, "egress_capacity_exhausted", full.ErrCode)
	require.False(t, full.ModelNotFound)

	for _, admissionErr := range []error{
		service.ErrAccountEgressUnavailable,
		service.ErrAccountEgressNoRoute,
		service.ErrAccountEgressConfigStale,
	} {
		got := classifySelectionFailureError(fmt.Errorf("wrapped: %w", admissionErr), fallback)
		require.Equal(t, http.StatusServiceUnavailable, got.Status)
		require.Equal(t, "api_error", got.ErrType)
		require.False(t, got.ModelNotFound)
	}
}

func TestSelectionFailurePoolCodeRequiresPoolEvidence(t *testing.T) {
	fallback := classifyNoAccountError(context.Background(), nil, nil, "gpt-5", "gpt-5", service.PlatformOpenAI)
	exhausted := classifySelectionFailureError(fmt.Errorf("selection: %w", service.ErrNoAvailableAccounts), fallback)
	require.Equal(t, "account_pool_exhausted", exhausted.ErrCode)
	require.Zero(t, exhausted.RetryAfterSeconds)

	unexpected := classifySelectionFailureError(errors.New("scheduler repository unavailable"), fallback)
	require.Equal(t, http.StatusServiceUnavailable, unexpected.Status)
	require.Empty(t, unexpected.ErrCode)
	require.Zero(t, unexpected.RetryAfterSeconds)
}

func TestSelectionFailureResponseCarriesPoolCodeAndRetryAfter(t *testing.T) {
	for _, tc := range []struct {
		name       string
		err        error
		status     int
		code       string
		retryAfter string
	}{
		{name: "empty pool", err: service.ErrNoAvailableAccounts, status: http.StatusServiceUnavailable, code: "account_pool_exhausted"},
		{name: "full egress", err: service.ErrAccountEgressCapacityFull, status: http.StatusTooManyRequests, code: "egress_capacity_exhausted", retryAfter: "2"},
		{name: "shared rate limit", err: &service.OpenAI429CooldownError{RetryAfter: 1500 * time.Millisecond}, status: http.StatusTooManyRequests, code: "account_pool_rate_limited", retryAfter: "2"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, anthropic := range []bool{false, true} {
				recorder := httptest.NewRecorder()
				c, _ := gin.CreateTestContext(recorder)
				c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
				fallback := classifyNoAccountError(c.Request.Context(), nil, nil, "gpt-5", "gpt-5", service.PlatformOpenAI)
				classification := classifySelectionFailureError(tc.err, fallback)
				h := &OpenAIGatewayHandler{}
				if anthropic {
					h.handleAnthropicSelectionFailure(c, classification, false)
				} else {
					h.handleSelectionFailure(c, classification, false)
				}
				require.Equal(t, tc.status, recorder.Code)
				require.Equal(t, tc.retryAfter, recorder.Header().Get("Retry-After"))
				require.Equal(t, tc.code, gjson.Get(recorder.Body.String(), "error.code").String())
				if anthropic {
					require.Equal(t, "error", gjson.Get(recorder.Body.String(), "type").String())
				}
			}
		})
	}
}

func TestSelectionFailureAfterStreamStartPreservesHeadersAndEmitsOneTerminal(t *testing.T) {
	recorder := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(recorder)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
	c.Header("Content-Type", "text/event-stream")
	_, err := c.Writer.WriteString(": ping\n\n")
	require.NoError(t, err)
	c.Writer.Flush()
	headers := c.Writer.Header().Clone()
	classification := classifyNoAccountError(c.Request.Context(), nil, nil, "gpt-5", "gpt-5", service.PlatformOpenAI)

	(&OpenAIGatewayHandler{}).handleSelectionFailure(c, classification, true)

	require.Equal(t, http.StatusOK, recorder.Code)
	require.Equal(t, headers, c.Writer.Header())
	require.Equal(t, 1, strings.Count(recorder.Body.String(), "event: response.failed\n"))
	require.Contains(t, recorder.Body.String(), `"code":"account_pool_exhausted"`)
	require.NotContains(t, recorder.Body.String(), "event: error\n")
}

func TestOpenAI429SelectionWaitIsOnceAndRequiresKnownShortRecovery(t *testing.T) {
	c := newTestGinContextWithRequest()
	cooldown := &service.OpenAI429CooldownError{RetryAfter: time.Nanosecond}
	require.True(t, waitForOpenAI429Selection(c, cooldown, 0))
	require.False(t, waitForOpenAI429Selection(c, cooldown, 0), "one request cannot repeatedly wait for pool recovery")

	for _, tc := range []struct {
		name     string
		err      error
		excluded int
	}{
		{name: "empty pool", err: service.ErrNoAvailableAccounts},
		{name: "full egress", err: service.ErrAccountEgressCapacityFull},
		{name: "recovery cache unavailable", err: service.ErrOpenAI429RecoveryUnavailable},
		{name: "unknown recovery time", err: &service.OpenAI429CooldownError{}},
		{name: "long cooldown", err: &service.OpenAI429CooldownError{RetryAfter: 4 * time.Second}},
		{name: "already attempted account", err: cooldown, excluded: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.False(t, waitForOpenAI429Selection(newTestGinContextWithRequest(), tc.err, tc.excluded))
		})
	}
}

func TestOpenAI429SelectionWaitHonorsCancellationBudgetAndCommittedOutput(t *testing.T) {
	for _, tc := range []struct {
		name    string
		prepare func(*gin.Context)
	}{
		{name: "canceled", prepare: func(c *gin.Context) {
			ctx, cancel := context.WithCancel(c.Request.Context())
			cancel()
			c.Request = c.Request.WithContext(ctx)
		}},
		{name: "request budget", prepare: func(c *gin.Context) {
			c.Set(openAIRequestBudgetDeadlineKey, time.Now().Add(time.Second))
		}},
		{name: "semantic output", prepare: func(c *gin.Context) {
			_, err := c.Writer.WriteString("data: response content\n\n")
			require.NoError(t, err)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newTestGinContextWithRequest()
			tc.prepare(c)
			require.False(t, waitForOpenAI429Selection(c, &service.OpenAI429CooldownError{RetryAfter: 2 * time.Second}, 0))
		})
	}
}

func TestClassifyNoAccountError_NilAPIKey_Falls503(t *testing.T) {
	c := newTestGinContextWithRequest()
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: false}}

	cls := classifyNoAccountErrorFromGin(c, fd, nil, "gpt-5", "gpt-5", service.PlatformOpenAI)

	require.Equal(t, http.StatusServiceUnavailable, cls.Status)
	require.False(t, cls.ModelNotFound)
	require.Empty(t, fd.calls, "diagnoser must not be consulted when apiKey missing")
}

func TestClassifyNoAccountError_NilGroupID_Falls503(t *testing.T) {
	c := newTestGinContextWithRequest()
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: false}}
	apiKey := &service.APIKey{GroupID: nil}

	cls := classifyNoAccountErrorFromGin(c, fd, apiKey, "gpt-5", "gpt-5", service.PlatformOpenAI)

	require.Equal(t, http.StatusServiceUnavailable, cls.Status)
	require.False(t, cls.ModelNotFound)
	require.Empty(t, fd.calls, "diagnoser must not be consulted when group not bound")
}

func TestClassifyNoAccountError_EmptyModel_Falls503(t *testing.T) {
	c := newTestGinContextWithRequest()
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: false}}
	apiKey := &service.APIKey{GroupID: ptrInt64(7)}

	cls := classifyNoAccountErrorFromGin(c, fd, apiKey, "   ", "", service.PlatformOpenAI)

	require.Equal(t, http.StatusServiceUnavailable, cls.Status)
	require.False(t, cls.ModelNotFound)
	require.Empty(t, fd.calls)
}

func TestClassifyNoAccountError_ModelNotSupported_Returns404(t *testing.T) {
	c := newTestGinContextWithRequest()
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: false}}
	apiKey := &service.APIKey{GroupID: ptrInt64(42)}

	cls := classifyNoAccountErrorFromGin(c, fd, apiKey, "gpt-5.1-codex-mini", "gpt-5.1-codex-mini", service.PlatformOpenAI)

	require.Equal(t, http.StatusNotFound, cls.Status)
	require.Equal(t, "model_not_found", cls.ErrType)
	require.True(t, cls.ModelNotFound)
	require.Contains(t, cls.Message, "gpt-5.1-codex-mini", "message must surface the requested model")

	require.Len(t, fd.calls, 1)
	require.Equal(t, "gpt-5.1-codex-mini", fd.calls[0].Model)
	require.Equal(t, service.PlatformOpenAI, fd.calls[0].Platform)
	require.NotNil(t, fd.calls[0].GroupID)
	require.Equal(t, int64(42), *fd.calls[0].GroupID)
	require.True(t, service.HasOpsClientBusinessLimited(c))
	require.Equal(t, service.OpsClientBusinessLimitedReasonLocalModelConfiguration, service.OpsClientBusinessLimitedReason(c))
}

func TestClassifyOpenAICompatibleNoAccountError_GrokUsesGrokPlatform(t *testing.T) {
	c := newTestGinContextWithRequest()
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: false}}
	groupID := int64(43)
	apiKey := &service.APIKey{
		GroupID: &groupID,
		Group: &service.Group{
			ID:       groupID,
			Platform: service.PlatformGrok,
		},
	}

	cls := classifyOpenAICompatibleNoAccountErrorFromGin(c, fd, apiKey, "grok-4.5", "grok-4.5")

	require.Equal(t, http.StatusNotFound, cls.Status)
	require.Equal(t, "model_not_found", cls.ErrType)
	require.True(t, cls.ModelNotFound)
	require.Len(t, fd.calls, 1)
	require.Equal(t, service.PlatformGrok, fd.calls[0].Platform)
	require.True(t, service.HasOpsClientBusinessLimited(c))
	require.Equal(t, service.OpsClientBusinessLimitedReasonLocalModelConfiguration, service.OpsClientBusinessLimitedReason(c))

	logErr := openAICompatibleSelectionErrorForLog(
		fmt.Errorf("no available OpenAI accounts supporting model: grok-4.5"),
		service.PlatformGrok,
	)
	require.EqualError(t, logErr, "no available Grok accounts supporting model: grok-4.5")
}

func TestClassifyNoAccountError_PureClassifierDoesNotMarkGinContext(t *testing.T) {
	c := newTestGinContextWithRequest()
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: false}}
	apiKey := &service.APIKey{GroupID: ptrInt64(7)}

	cls := classifyNoAccountError(c.Request.Context(), fd, apiKey, "gpt-5", "gpt-5", service.PlatformOpenAI)

	require.True(t, cls.ModelNotFound)
	require.False(t, service.HasOpsClientBusinessLimited(c))
	require.Empty(t, service.OpsClientBusinessLimitedReason(c))
}

func TestClassifyNoAccountError_HasModelSupport_KeepsRoutingMessageGenerationToCaller(t *testing.T) {
	c := newTestGinContextWithRequest()
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: true}}
	apiKey := &service.APIKey{GroupID: ptrInt64(7)}

	cls := classifyNoAccountErrorFromGin(c, fd, apiKey, "gpt-5", "gpt-5", service.PlatformOpenAI)

	require.Equal(t, http.StatusServiceUnavailable, cls.Status, "model exists somewhere — caller stays on 503")
	require.Equal(t, "api_error", cls.ErrType)
	require.False(t, cls.ModelNotFound)
}

func TestClassifyNoAccountError_ModelSupportedOnlyByRateLimitedAccount_Returns503(t *testing.T) {
	c := newTestGinContextWithRequest()
	// The diagnoser's configured-state lookup still sees the model-supporting
	// account even though normal scheduling has excluded it during cooldown.
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: true}}
	apiKey := &service.APIKey{GroupID: ptrInt64(7)}

	cls := classifyNoAccountErrorFromGin(c, fd, apiKey, "claude-opus-4-8", "claude-opus-4-8", service.PlatformAnthropic)

	require.Equal(t, http.StatusServiceUnavailable, cls.Status)
	require.Equal(t, "api_error", cls.ErrType)
	require.False(t, cls.ModelNotFound, "temporary account cooldown must remain retryable")
}

func TestClassifyNoAccountError_NoAccountsInPool_Stays503(t *testing.T) {
	c := newTestGinContextWithRequest()
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{HasAccountsInPool: false, HasModelSupport: false}}
	apiKey := &service.APIKey{GroupID: ptrInt64(7)}

	cls := classifyNoAccountErrorFromGin(c, fd, apiKey, "gpt-5", "gpt-5", service.PlatformOpenAI)

	require.Equal(t, http.StatusServiceUnavailable, cls.Status, "empty pool is a service-availability issue, not a model issue")
	require.False(t, cls.ModelNotFound)
}

func TestClassifyNoAccountError_DisplayModelOverridesRoutingForMessage(t *testing.T) {
	c := newTestGinContextWithRequest()
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: false}}
	apiKey := &service.APIKey{GroupID: ptrInt64(7)}

	cls := classifyNoAccountErrorFromGin(c, fd, apiKey, "gpt-5", "claude-3-fancy", service.PlatformOpenAI)

	require.True(t, cls.ModelNotFound)
	require.Contains(t, cls.Message, "claude-3-fancy", "user-facing message must reference the model the user asked for, not the post-mapping routing model")
	require.Len(t, fd.calls, 1)
	require.Equal(t, "gpt-5", fd.calls[0].Model, "diagnosis must run against the routing model (post group dispatch mapping)")
}

func TestClassifyNoAccountError_FromGin_NilContextStillSafe(t *testing.T) {
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: false}}
	apiKey := &service.APIKey{GroupID: ptrInt64(7)}

	cls := classifyNoAccountErrorFromGin(nil, fd, apiKey, "gpt-5", "gpt-5", service.PlatformOpenAI)

	require.Equal(t, http.StatusNotFound, cls.Status, "even with a nil gin context the classifier must still run and yield a coherent response")
	require.True(t, cls.ModelNotFound)
	require.False(t, service.HasOpsClientBusinessLimited(nil))
	require.Empty(t, service.OpsClientBusinessLimitedReason(nil))
}

// 权威的 404 model_not_found 不能被"账号被限流"的 429 盖掉。
//
// 选号失败的错误串同时携带多种过滤原因，例如
// "pool=9, filtered: model_not_supported=8 model_rate_limited=1"：8 个账号根本不支持该模型，
// 剩下 1 个恰好处于模型级冷却。此时 classifyNoAccountError 已通过持久化判据确认整个分组
// 没有账号能服务该模型（ModelNotFound=true），改判成 429 "All available accounts are
// currently rate-limited" 是错误诊断——重试永远不会成功，而把 429 当限流的客户端会反复
// 重试并吞掉 body（Codex 只显示 "exceeded retry limit"），恰好丢掉唯一说明真实原因的信息。
func TestClassifySelectionFailureError_ModelNotFoundIsNotOverriddenByRateLimited(t *testing.T) {
	modelNotFound := noAccountErrorClassification{
		Status:        http.StatusNotFound,
		ErrType:       "model_not_found",
		Message:       `Model "gpt-5.3-codex" is not supported by any configured account in this group`,
		ModelNotFound: true,
	}

	got := classifySelectionFailureError(
		fmt.Errorf("no available OpenAI accounts supporting model: gpt-5.3-codex "+
			"(pool=9, filtered: model_not_supported=8 model_rate_limited=1)"),
		modelNotFound,
	)

	require.Equal(t, modelNotFound, got,
		"分组里没有任何账号能服务该模型时，模型级冷却不该把 404 改判成 429")
}

// 真实调用点的顺序：先 classifyNoAccountErrorFromGin，再 classifySelectionFailureError。
// 覆盖这条链路是为了同时锁住 ops 归因——调用点用 ModelNotFound 决定是否标记
// routing capacity limited，一旦 404 被改判成 429，同一个请求会既被标成
// local model configuration 又被标成容量问题，自相矛盾。
func TestClassifySelectionFailureError_CallSiteChainKeepsModelNotFoundAttribution(t *testing.T) {
	c := newTestGinContextWithRequest()
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: false}}
	apiKey := &service.APIKey{GroupID: ptrInt64(43)}

	cls := classifyNoAccountErrorFromGin(c, fd, apiKey, "gpt-5.3-codex", "gpt-5.3-codex", service.PlatformOpenAI)
	cls = classifySelectionFailureError(
		fmt.Errorf("no available OpenAI accounts supporting model: gpt-5.3-codex "+
			"(pool=9, filtered: model_not_supported=8 model_rate_limited=1)"),
		cls,
	)

	require.Equal(t, http.StatusNotFound, cls.Status)
	require.Equal(t, "model_not_found", cls.ErrType)
	require.True(t, cls.ModelNotFound)
	require.Contains(t, cls.Message, "gpt-5.3-codex")
	require.True(t, service.HasOpsClientBusinessLimited(c))
	require.Equal(t, service.OpsClientBusinessLimitedReasonLocalModelConfiguration, service.OpsClientBusinessLimitedReason(c))
}

// 池子里确实存在能服务该模型、只是全部在冷却的账号时，429 改判仍需保留：
// 这种情况 fallback 是 503（HasModelSupport=true），重试是有意义的。
func TestClassifySelectionFailureError_StillUpgradesNonModelNotFoundFallback(t *testing.T) {
	fallback := noAccountErrorClassification{
		Status:  http.StatusServiceUnavailable,
		ErrType: "api_error",
		Message: "Service temporarily unavailable",
	}

	got := classifySelectionFailureError(
		fmt.Errorf("no available accounts supporting model: gpt-5.6-sol (total=3 eligible=0 model_rate_limited=3)"),
		fallback,
	)

	require.Equal(t, http.StatusTooManyRequests, got.Status)
	require.Equal(t, "rate_limit_error", got.ErrType)
	require.False(t, got.ModelNotFound)
}

func TestClassifyNoAccountError_GPT55Retirement(t *testing.T) {
	groupID := int64(1)
	apiKey := &service.APIKey{GroupID: &groupID}
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasRetiredSubscriptionModel: true}}
	cls := classifyNoAccountError(context.Background(), fd, apiKey, "gpt-5.5", "legacy", service.PlatformOpenAI)
	require.Equal(t, http.StatusNotFound, cls.Status)
	require.Equal(t, "model_not_found", cls.ErrType)
	require.Contains(t, cls.Message, "retired")
	require.Contains(t, cls.Message, "API-key")
	fd.resp.HasModelSupport = true
	cls = classifyNoAccountError(context.Background(), fd, apiKey, "gpt-5.5", "legacy", service.PlatformOpenAI)
	require.Equal(t, http.StatusServiceUnavailable, cls.Status, "a temporarily unavailable API pool is not a retirement error")
}

func TestGPT55RetirementEmptyListingDoesNotUseDefaults(t *testing.T) {
	require.Empty(t, modelListingSource(service.PlatformOpenAI, []string{}, []string{"gpt-5.5"}))
	require.Equal(t, []string{"gpt-5.5"}, modelListingSource(service.PlatformOpenAI, nil, []string{"gpt-5.5"}))
}

// The scheduler publishes the earliest cooldown among model-capable accounts;
// the classifier must turn it into Retry-After on both the 503 fallback and the
// 429 rate-limit verdict.
func TestClassifyNoAccountError_RateLimitedPoolCarriesRetryAfter(t *testing.T) {
	c := newTestGinContextWithRequest()
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{
		HasAccountsInPool: true,
		HasModelSupport:   true,
		RetryAfterSeconds: 59,
	}}
	apiKey := &service.APIKey{GroupID: ptrInt64(7)}

	cls := classifyNoAccountErrorFromGin(c, fd, apiKey, "gpt-5.6-sol", "gpt-5.6-sol", service.PlatformOpenAI)
	require.Equal(t, http.StatusServiceUnavailable, cls.Status)
	require.Equal(t, 59, cls.RetryAfterSeconds)
	cls.applyRetryAfter(c)
	require.Equal(t, "59", c.Writer.Header().Get("Retry-After"))

	cls = classifySelectionFailureError(
		fmt.Errorf("no available OpenAI accounts supporting model: gpt-5.6-sol (pool=3, filtered: model_rate_limited=3)"),
		cls,
	)
	require.Equal(t, http.StatusTooManyRequests, cls.Status)
	require.Equal(t, "rate_limit_error", cls.ErrType)
	require.Equal(t, 59, cls.RetryAfterSeconds, "the 429 upgrade must keep the recovery hint")
	cls.applyRetryAfter(c)
	require.Equal(t, "59", c.Writer.Header().Get("Retry-After"))
}

func TestClassifyNoAccountError_UnknownRecoveryOmitsRetryAfter(t *testing.T) {
	c := newTestGinContextWithRequest()
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: true}}
	apiKey := &service.APIKey{GroupID: ptrInt64(7)}

	cls := classifyNoAccountErrorFromGin(c, fd, apiKey, "gpt-5", "gpt-5", service.PlatformOpenAI)

	require.Equal(t, http.StatusServiceUnavailable, cls.Status)
	require.Zero(t, cls.RetryAfterSeconds)
	require.Empty(t, c.Writer.Header().Get("Retry-After"),
		"an unknown recovery time must not be invented")
}

func TestClassifyNoAccountError_ModelNotFoundOmitsRetryAfter(t *testing.T) {
	c := newTestGinContextWithRequest()
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{
		HasAccountsInPool: true,
		HasModelSupport:   false,
		RetryAfterSeconds: 59,
	}}
	apiKey := &service.APIKey{GroupID: ptrInt64(7)}

	cls := classifyNoAccountErrorFromGin(c, fd, apiKey, "gpt-5.9-unknown", "gpt-5.9-unknown", service.PlatformOpenAI)

	require.Equal(t, http.StatusNotFound, cls.Status)
	require.True(t, cls.ModelNotFound)
	require.Zero(t, cls.RetryAfterSeconds)
	require.Empty(t, c.Writer.Header().Get("Retry-After"),
		"a permanent model configuration error has no recovery time")
}

// The scheduler now appends a model-cooldown reason breakdown to the legacy
// summary. The 429 upgrade must keep parsing the aggregate model_rate_limited
// count, and the breakdown keys must not be mistaken for it.
func TestClassifySelectionFailureError_NewReasonBreakdownStillUpgrades(t *testing.T) {
	fallback := noAccountErrorClassification{
		Status:  http.StatusServiceUnavailable,
		ErrType: "api_error",
		Message: "Service temporarily unavailable",
	}

	got := classifySelectionFailureError(
		fmt.Errorf("no available accounts supporting model: gpt-5.6-sol "+
			"(total=37 eligible=0 excluded=0 unschedulable=0 platform_filtered=0 model_unsupported=0 "+
			"model_rate_limited=36 model_rate_limited_reasons=other:2,upstream_404_model_not_found:34 profit_threshold=0 "+
			"profit_invalid_account_rate=0)"),
		fallback,
	)

	require.Equal(t, http.StatusTooManyRequests, got.Status)
	require.Equal(t, "rate_limit_error", got.ErrType)
	require.False(t, got.ModelNotFound)
}

func TestClassifySelectionFailureError_Upstream404OnlyCooldownDoesNotUpgradeTo429(t *testing.T) {
	fallback := noAccountErrorClassification{
		Status:  http.StatusServiceUnavailable,
		ErrType: "api_error",
		Message: "Service temporarily unavailable",
	}

	for _, tc := range []struct {
		name string
		msg  string
	}{
		{
			name: "legacy_summary_all_upstream_404",
			msg: "no available accounts supporting model: gpt-5.6-sol " +
				"(total=37 eligible=0 excluded=0 unschedulable=0 platform_filtered=0 model_unsupported=0 " +
				"model_rate_limited=34 profit_threshold=0 profit_invalid_account_rate=0 " +
				"model_rate_limited_reasons=upstream_404_model_not_found:34)",
		},
		{
			name: "openai_scheduler_summary_all_upstream_404",
			msg:  "no available OpenAI accounts supporting model: gpt-5.6-sol (pool=2, filtered: model_rate_limited=2, model_rate_limited_reasons=upstream_404_model_not_found:2)",
		},
		{
			name: "openai_scheduler_summary_with_trailing_extra",
			msg:  "no available OpenAI accounts supporting model: gpt-5.6-sol (pool=2, filtered: model_rate_limited=2, model_rate_limited_reasons=upstream_404_model_not_found:2, sticky_preserved=true)",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := classifySelectionFailureError(fmt.Errorf("%s", tc.msg), fallback)
			require.Equal(t, http.StatusServiceUnavailable, got.Status)
			require.Equal(t, "api_error", got.ErrType)
			require.Equal(t, fallback.Message, got.Message)
		})
	}
}

func TestClassifySelectionFailureError_AccountRateLimitWithUpstream404StillUpgrades(t *testing.T) {
	fallback := noAccountErrorClassification{
		Status:  http.StatusServiceUnavailable,
		ErrType: "api_error",
		Message: "Service temporarily unavailable",
	}

	got := classifySelectionFailureError(
		fmt.Errorf("no available OpenAI accounts supporting model: gpt-5.6-sol (pool=3, filtered: model_rate_limited=2 rate_limited=1, model_rate_limited_reasons=upstream_404_model_not_found:2)"),
		fallback,
	)
	require.Equal(t, http.StatusTooManyRequests, got.Status)
	require.Equal(t, "rate_limit_error", got.ErrType)
}

func TestClassifyNoAccountSelectionErrorFromGin_ChannelModelRestrictedReturns404(t *testing.T) {
	c := newTestGinContextWithRequest()
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{
		HasAccountsInPool: true,
		HasModelSupport:   true,
		RetryAfterSeconds: 45,
	}}
	apiKey := &service.APIKey{GroupID: ptrInt64(7)}
	selectionErr := fmt.Errorf("%w supporting model: gpt-5.6-sol (channel pricing restriction): %w", service.ErrNoAvailableAccounts, service.ErrChannelModelRestricted)

	cls := classifyNoAccountSelectionErrorFromGin(c, fd, apiKey, "gpt-5.6-sol", "gpt-5.6-sol", service.PlatformOpenAI, selectionErr)
	cls = classifySelectionFailureError(selectionErr, cls)

	require.Equal(t, http.StatusNotFound, cls.Status)
	require.Equal(t, "model_not_found", cls.ErrType)
	require.True(t, cls.ModelNotFound)
	require.Contains(t, cls.Message, "gpt-5.6-sol")
	require.Contains(t, cls.Message, "channel pricing restriction")
	require.Zero(t, cls.RetryAfterSeconds)
	require.Empty(t, c.Writer.Header().Get("Retry-After"))
	require.Empty(t, fd.calls, "deterministic channel restriction must not fall back to DB model diagnosis")
	require.Equal(t, service.OpsClientBusinessLimitedReasonLocalModelConfiguration, service.OpsClientBusinessLimitedReason(c))
}

func TestClassifySelectionFailureError_NonRateLimitCooldownReasonsAndModelNameSafety(t *testing.T) {
	fallback := noAccountErrorClassification{
		Status:  http.StatusServiceUnavailable,
		ErrType: "api_error",
		Message: "Service temporarily unavailable",
	}

	nonRateLimitReasons := []string{
		"upstream_404_model_not_found",
		"upstream_401_model_not_found",
		"upstream_400_codex_plan_gated_model",
		"openai_image_capability_lost",
		"temp_unschedulable",
		"cline_pass_unavailable",
	}
	for _, reason := range nonRateLimitReasons {
		t.Run("non_rate_limit_reason/"+reason, func(t *testing.T) {
			msg := fmt.Sprintf("no available OpenAI accounts supporting model: gpt-5.6-sol (pool=2, filtered: model_rate_limited=2, model_rate_limited_reasons=%s:2)", reason)
			got := classifySelectionFailureError(fmt.Errorf("%s", msg), fallback)
			require.Equal(t, http.StatusServiceUnavailable, got.Status)
			require.Equal(t, "api_error", got.ErrType)
		})
	}

	t.Run("mixed_non_rate_limit_reasons_only_stays_503", func(t *testing.T) {
		msg := "no available OpenAI accounts supporting model: gpt-5.6-sol (pool=2, filtered: model_rate_limited=2, model_rate_limited_reasons=upstream_404_model_not_found:1,temp_unschedulable:1)"
		got := classifySelectionFailureError(fmt.Errorf("%s", msg), fallback)
		require.Equal(t, http.StatusServiceUnavailable, got.Status)
	})

	t.Run("mixed_non_rate_limit_and_rate_limit_reason_upgrades_to_429", func(t *testing.T) {
		msg := "no available OpenAI accounts supporting model: gpt-5.6-sol (pool=2, filtered: model_rate_limited=2, model_rate_limited_reasons=upstream_404_model_not_found:1,upstream_429:1)"
		got := classifySelectionFailureError(fmt.Errorf("%s", msg), fallback)
		require.Equal(t, http.StatusTooManyRequests, got.Status)
		require.Equal(t, "rate_limit_error", got.ErrType)
	})

	t.Run("adversarial_model_name_with_rate_limited_token_does_not_false_429", func(t *testing.T) {
		msg := "no available OpenAI accounts supporting model: bad-rate_limited=1 (pool=1, filtered: excluded=1)"
		got := classifySelectionFailureError(fmt.Errorf("%s", msg), fallback)
		require.Equal(t, http.StatusServiceUnavailable, got.Status)
		require.Equal(t, "api_error", got.ErrType)

		unparenthesized := "no available OpenAI accounts supporting model: bad-rate_limited=1"
		got = classifySelectionFailureError(fmt.Errorf("%s", unparenthesized), fallback)
		require.Equal(t, http.StatusServiceUnavailable, got.Status)
		require.Equal(t, "api_error", got.ErrType)
	})
}

func TestClassifyNoAccountErrorWithContext_MarksLocalModelConfigurationOnCustomContext(t *testing.T) {
	c := newTestGinContextWithRequest()
	customCtx := service.WithCompositePoolDeniedPlatforms(context.Background(), []string{service.PlatformAnthropic})
	fd := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{
		HasAccountsInPool: true,
		HasModelSupport:   false,
	}}
	apiKey := &service.APIKey{GroupID: ptrInt64(7)}

	cls := classifyNoAccountErrorWithContext(c, customCtx, fd, apiKey, "gpt-5.6-sol", "gpt-5.6-sol", service.PlatformComposite)
	require.Equal(t, http.StatusNotFound, cls.Status)
	require.Equal(t, "model_not_found", cls.ErrType)
	require.True(t, cls.ModelNotFound)
	require.True(t, service.HasOpsClientBusinessLimited(c))
	require.Equal(t, service.OpsClientBusinessLimitedReasonLocalModelConfiguration, service.OpsClientBusinessLimitedReason(c))
}

func TestClassifyNoAccountSelectionErrorFromGin_ChannelRestrictionOpsAttribution(t *testing.T) {
	c := newTestGinContextWithRequest()
	// Simulate stale upstream markers from a previous failover attempt.
	c.Set(service.OpsUpstreamStatusCodeKey, http.StatusServiceUnavailable)
	c.Set(service.OpsUpstreamErrorsKey, []*service.OpsUpstreamErrorEvent{{
		Stage:              string(service.GatewayFailureStageAccountAuth),
		UpstreamStatusCode: http.StatusUnauthorized,
	}})

	apiKey := &service.APIKey{GroupID: ptrInt64(7)}
	selectionErr := fmt.Errorf("%w supporting model: gpt-5.6-sol (channel pricing restriction): %w", service.ErrNoAvailableAccounts, service.ErrChannelModelRestricted)

	cls := classifyNoAccountSelectionErrorFromGin(c, nil, apiKey, "gpt-5.6-sol", "gpt-5.6-sol", service.PlatformOpenAI, selectionErr)
	require.Equal(t, http.StatusNotFound, cls.Status)
	require.True(t, cls.ModelNotFound)

	phase, isBusinessLimited, errorOwner, errorSource := classifyOpsErrorLog(c, cls.ErrType, cls.Message, "", cls.Status)
	require.Equal(t, "routing", phase)
	require.True(t, isBusinessLimited)
	require.Equal(t, "platform", errorOwner)
	require.Equal(t, "gateway", errorSource)
}

func TestChannelRestrictionWinsOverQueuedCooldown(t *testing.T) {
	for _, anthropic := range []bool{false, true} {
		c := newTestGinContextWithRequest()
		c.Set(openAIDeferredSelectionKey, &service.OpenAI429CooldownError{RetryAfter: time.Second})
		h := &OpenAIGatewayHandler{}
		err := fmt.Errorf("%w: %w", service.ErrNoAvailableAccounts, service.ErrChannelModelRestricted)
		require.False(t, h.handleOpenAIDeferredSelection(c, err, false, anthropic))
		cls := classifyNoAccountSelectionErrorFromGin(c, nil, nil, "routed", "requested", service.PlatformOpenAI, err)
		cls = classifySelectionFailureError(err, cls)
		if anthropic {
			h.handleAnthropicSelectionFailure(c, cls, false)
		} else {
			h.handleSelectionFailure(c, cls, false)
		}
		require.Equal(t, http.StatusNotFound, c.Writer.Status())
		require.Empty(t, c.Writer.Header().Get("Retry-After"))
		require.Contains(t, cls.Message, "requested")
	}
}

func TestRemainingPoolCooldownAfterChannelDenial(t *testing.T) {
	cfg := &config.Config{}
	cfg.Gateway.RetryAfterMaxSeconds = 7
	h := &OpenAIGatewayHandler{cfg: cfg}
	key := &service.APIKey{GroupID: ptrInt64(7), Group: &service.Group{Platform: service.PlatformComposite}}
	prior := compositePoolAttemptPolicyFailure{ChannelRestricted: true}
	err := &service.OpenAI429CooldownError{RetryAfter: time.Minute}
	require.False(t, shouldRespondCompositePoolPolicyFailureOnSelectionError(prior, err))
	for _, anthropic := range []bool{false, true} {
		recorder := httptest.NewRecorder()
		c, _ := gin.CreateTestContext(recorder)
		c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", nil)
		ctx := service.WithCompositePoolDeniedPlatforms(c.Request.Context(), []string{service.PlatformOpenAI})
		diag := &fakeDiagnoser{resp: service.ModelAvailabilityDiagnosis{HasAccountsInPool: true, HasModelSupport: true, RetryAfterSeconds: 60}}
		cls := classifyRemainingPoolFailure(c, ctx, diag, key, "route", "client", service.PlatformOpenAI, err)
		require.Empty(t, recorder.Header().Get("Retry-After"))
		if anthropic {
			h.handleAnthropicSelectionFailure(c, cls, false)
		} else {
			h.handleSelectionFailure(c, cls, false)
		}
		require.Equal(t, http.StatusTooManyRequests, recorder.Code)
		require.Equal(t, "7", recorder.Header().Get("Retry-After"))
		require.Equal(t, "account_pool_rate_limited", gjson.Get(recorder.Body.String(), "error.code").String())
	}
}
