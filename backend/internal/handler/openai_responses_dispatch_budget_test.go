//go:build unit

package handler

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

const openAIResponsesDispatchBudgetSuccess = `{"id":"resp_dispatch_ok","object":"response","status":"completed","output":[{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}],"usage":{"input_tokens":1,"output_tokens":1}}`

type openAIResponsesDispatchBudgetUpstream struct {
	service.HTTPUpstream
	calls         []int64
	repairFirst   bool
	successID     int64
	onFirst       func()
	failureStatus int
	readErr       error
}

func (u *openAIResponsesDispatchBudgetUpstream) Do(req *http.Request, _ string, accountID int64, _ int) (*http.Response, error) {
	u.calls = append(u.calls, accountID)
	body, err := io.ReadAll(req.Body)
	if err != nil {
		u.readErr = err
		return nil, err
	}
	if len(u.calls) == 1 && u.onFirst != nil {
		u.onFirst()
	}
	status := u.failureStatus
	if status == 0 {
		status = http.StatusBadRequest
	}
	payload := `{"error":{"type":"server_error","message":"An error occurred while processing your request"}}`
	if u.repairFirst && accountID == 1 {
		for _, field := range []string{"max_output_tokens", "truncation"} {
			if gjson.GetBytes(body, field).Exists() {
				return openAIResponsesBudgetHTTPResponse(http.StatusBadRequest, fmt.Sprintf(`{"error":{"code":"unsupported_parameter","param":%q,"message":"Unsupported parameter"}}`, field)), nil
			}
		}
	}
	if accountID == u.successID {
		status = http.StatusOK
		payload = openAIResponsesDispatchBudgetSuccess
	}
	return openAIResponsesBudgetHTTPResponse(status, payload), nil
}

func openAIResponsesBudgetHTTPResponse(status int, payload string) *http.Response {
	return &http.Response{StatusCode: status, Header: http.Header{"Content-Type": []string{"application/json"}}, Body: io.NopCloser(strings.NewReader(payload))}
}

func newOpenAIResponsesDispatchBudgetAccounts(count int) []service.Account {
	accounts := make([]service.Account, count)
	for i := range accounts {
		accounts[i] = service.Account{
			ID: int64(i + 1), Name: fmt.Sprintf("dispatch-account-%d", i+1),
			Platform: service.PlatformOpenAI, Type: service.AccountTypeAPIKey,
			Status: service.StatusActive, Schedulable: true, Priority: i,
			Credentials: map[string]any{"api_key": "test", "base_url": "https://example.test", "pool_mode": true, "pool_mode_retry_count": 10},
			Extra:       map[string]any{"openai_passthrough": false},
		}
	}
	return accounts
}

func newOpenAIResponsesDispatchBudgetContext(t *testing.T, ctx context.Context) (*gin.Context, *httptest.ResponseRecorder) {
	c, recorder := newOpenAIResponsesFailoverTestContext(t, ctx)
	c.Request = httptest.NewRequest(http.MethodPost, "/v1/responses", strings.NewReader(`{"model":"gpt-5.1","stream":false,"input":"hello","max_output_tokens":32,"truncation":"auto"}`)).WithContext(c.Request.Context())
	c.Request.Header.Set("Content-Type", "application/json")
	return c, recorder
}

func TestOpenAIGatewayHandlerResponses_ConfiguredHTTPRetriesBeforeSwitching(t *testing.T) {
	for _, passthrough := range []bool{false, true} {
		for _, tc := range []struct {
			name        string
			retryCounts []int
			retryStatus int
			status      int
			failures    int
			errorCode   string
			retryAfter  string
			disablePool bool
			wantCalls   []int64
		}{
			{name: "single_account_recovers", retryCounts: []int{1}, retryStatus: http.StatusBadGateway, status: http.StatusBadGateway, failures: 1, retryAfter: "0.001", wantCalls: []int64{1, 1}},
			{name: "two_retries_then_next_account", retryCounts: []int{2, 1}, retryStatus: http.StatusBadGateway, status: http.StatusBadGateway, failures: 3, retryAfter: "0.001", wantCalls: []int64{1, 1, 1, 2}},
			{name: "each_account_gets_its_configured_retries", retryCounts: []int{1, 2}, retryStatus: http.StatusBadGateway, status: http.StatusBadGateway, failures: 4, retryAfter: "0.001", wantCalls: []int64{1, 1, 2, 2, 2}},
			{name: "request_timeout_retries", retryCounts: []int{1}, retryStatus: http.StatusRequestTimeout, status: http.StatusRequestTimeout, failures: 1, retryAfter: "0.001", wantCalls: []int64{1, 1}},
			{name: "gateway_timeout_retries", retryCounts: []int{1}, retryStatus: http.StatusGatewayTimeout, status: http.StatusGatewayTimeout, failures: 1, retryAfter: "0.001", wantCalls: []int64{1, 1}},
			{name: "zero_count_switches", retryCounts: []int{0, 1}, retryStatus: http.StatusBadGateway, status: http.StatusBadGateway, failures: 1, wantCalls: []int64{1, 2}},
			{name: "unlisted_status_switches", retryCounts: []int{2, 1}, retryStatus: http.StatusGatewayTimeout, status: http.StatusBadGateway, failures: 1, wantCalls: []int64{1, 2}},
			{name: "pool_disabled_switches", retryCounts: []int{2, 1}, retryStatus: http.StatusBadGateway, status: http.StatusBadGateway, failures: 1, disablePool: true, wantCalls: []int64{1, 2}},
			{name: "short_capacity_retry_after_retries", retryCounts: []int{1}, retryStatus: http.StatusTooManyRequests, status: http.StatusTooManyRequests, failures: 1, errorCode: "server_is_overloaded", retryAfter: "0.001", wantCalls: []int64{1, 1}},
			{name: "forbidden_switches", retryCounts: []int{2, 1}, retryStatus: http.StatusForbidden, status: http.StatusForbidden, failures: 1, errorCode: "token_revoked", wantCalls: []int64{1, 2}},
			{name: "configured_rate_limit_retries", retryCounts: []int{1}, retryStatus: http.StatusTooManyRequests, status: http.StatusTooManyRequests, failures: 1, retryAfter: "0.001", wantCalls: []int64{1, 1}},
			{name: "long_retry_after_switches", retryCounts: []int{2, 1}, retryStatus: http.StatusServiceUnavailable, status: http.StatusServiceUnavailable, failures: 1, retryAfter: "60", wantCalls: []int64{1, 2}},
		} {
			t.Run(fmt.Sprintf("passthrough_%t/%s", passthrough, tc.name), func(t *testing.T) {
				accounts := newOpenAIResponsesDispatchBudgetAccounts(len(tc.retryCounts))
				for i, retryCount := range tc.retryCounts {
					accounts[i].Extra["openai_passthrough"] = passthrough
					accounts[i].Credentials["pool_mode"] = !tc.disablePool
					accounts[i].Credentials["pool_mode_retry_count"] = retryCount
					accounts[i].Credentials["pool_mode_retry_status_codes"] = []any{tc.retryStatus}
					accounts[i].Credentials["api_key"] = fmt.Sprintf("test-%d", i)
				}
				var answers []*http.Response
				for range tc.failures {
					failure := openAIResponsesBudgetHTTPResponse(tc.status, fmt.Sprintf(`{"error":{"code":%q,"message":"Request failed"}}`, tc.errorCode))
					if tc.retryAfter != "" {
						failure.Header.Set("Retry-After", tc.retryAfter)
					}
					answers = append(answers, failure)
				}
				answers = append(answers, openAIResponsesBudgetHTTPResponse(http.StatusOK, openAIResponsesDispatchBudgetSuccess))
				upstream := newAstraProCapturedUpstream(answers...)
				handler := newOpenAIFailoverTestHandlerWithAccounts(t, upstream, accounts)
				c, rec := newOpenAIResponsesFailoverTestContext(t, context.Background())

				handler.Responses(c)

				_, accountIDs, bodies := upstream.snapshot()
				require.Equal(t, tc.wantCalls, accountIDs, rec.Body.String())
				for i := 1; i < len(accountIDs); i++ {
					if accountIDs[i] == accountIDs[i-1] {
						require.JSONEq(t, string(bodies[i-1]), string(bodies[i]))
					}
				}
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
				require.Equal(t, "resp_dispatch_ok", gjson.GetBytes(rec.Body.Bytes(), "id").String())
			})
		}
	}
}

func TestOpenAIGatewayHandlerResponses_DispatchBudgetFreshAccountsOnly(t *testing.T) {
	for _, successID := range []int64{0, 5} {
		t.Run(fmt.Sprintf("success_%d", successID), func(t *testing.T) {
			upstream := &openAIResponsesDispatchBudgetUpstream{successID: successID}
			handler := newOpenAIFailoverTestHandlerWithAccounts(t, upstream, newOpenAIResponsesDispatchBudgetAccounts(5))
			c, rec := newOpenAIResponsesDispatchBudgetContext(t, context.Background())
			handler.Responses(c)
			require.NoError(t, upstream.readErr)
			require.Equal(t, []int64{1, 2, 3, 4, 5}, upstream.calls, rec.Body.String())
			if successID > 0 {
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
				require.Contains(t, rec.Body.String(), "resp_dispatch_ok")
				require.Empty(t, rec.Header().Get("X-Sub2-Retry-Status"))
			} else {
				require.GreaterOrEqual(t, rec.Code, http.StatusBadRequest)
				require.Equal(t, "exhausted", rec.Header().Get("X-Sub2-Retry-Status"))
			}
		})
	}
}

func TestOpenAIGatewayHandlerResponses_DispatchBudgetRepairsThenFreshAccount(t *testing.T) {
	upstream := &openAIResponsesDispatchBudgetUpstream{repairFirst: true, successID: 2}
	handler := newOpenAIFailoverTestHandlerWithAccounts(t, upstream, newOpenAIResponsesDispatchBudgetAccounts(2))
	c, rec := newOpenAIResponsesDispatchBudgetContext(t, context.Background())
	handler.Responses(c)
	require.NoError(t, upstream.readErr)
	require.Equal(t, []int64{1, 1, 1, 2}, upstream.calls, rec.Body.String())
	require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
}

func TestOpenAIGatewayHandlerResponses_DispatchBudgetIncludesRepairs(t *testing.T) {
	for _, tc := range []struct {
		name      string
		retry     bool
		wantCalls []int64
	}{
		{name: "repairs", wantCalls: []int64{1, 1, 1, 2, 3, 4, 5, 6, 7, 8, 9}},
		{name: "repairs_and_configured_retries", retry: true, wantCalls: []int64{1, 1, 1, 1, 1, 2, 3, 4, 5, 6, 7}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			accounts := newOpenAIResponsesDispatchBudgetAccounts(12)
			if tc.retry {
				accounts[0].Credentials["pool_mode_retry_count"] = 2
				accounts[0].Credentials["pool_mode_retry_status_codes"] = []any{http.StatusBadGateway}
			}
			upstream := &openAIResponsesDispatchBudgetUpstream{repairFirst: true, failureStatus: http.StatusBadGateway}
			handler := newOpenAIFailoverTestHandlerWithAccounts(t, upstream, accounts)
			c, rec := newOpenAIResponsesDispatchBudgetContext(t, context.Background())
			handler.Responses(c)
			require.NoError(t, upstream.readErr)
			require.Equal(t, tc.wantCalls, upstream.calls, rec.Body.String())
			require.Equal(t, http.StatusBadGateway, rec.Code, rec.Body.String())
			require.Contains(t, rec.Body.String(), "model attempt limit")
			require.Equal(t, "exhausted", rec.Header().Get("X-Sub2-Retry-Status"))
		})
	}
}

func TestOpenAIGatewayHandlerResponses_DispatchBudgetCancelsCompatibilityRepair(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	upstream := &openAIResponsesDispatchBudgetUpstream{repairFirst: true, onFirst: cancel}
	handler := newOpenAIFailoverTestHandlerWithAccounts(t, upstream, newOpenAIResponsesDispatchBudgetAccounts(2))
	c, rec := newOpenAIResponsesDispatchBudgetContext(t, ctx)
	handler.Responses(c)
	require.NoError(t, upstream.readErr)
	require.Equal(t, []int64{1}, upstream.calls)
	require.Equal(t, statusClientClosedRequest, c.Writer.Status())
	require.Empty(t, rec.Body.String())
}

func TestOpenAIGatewayHandlerResponses_DispatchBudgetPassthroughRepairs(t *testing.T) {
	for _, outcome := range []string{"success", "exhausted", "canceled"} {
		t.Run(outcome, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			upstream := &openAIResponsesDispatchBudgetUpstream{repairFirst: true, failureStatus: http.StatusBadGateway}
			wantCalls := []int64{1, 1, 1, 2}
			if outcome == "success" {
				upstream.successID = 2
			} else if outcome == "canceled" {
				upstream.onFirst = cancel
				wantCalls = []int64{1}
			} else {
				wantCalls = []int64{1, 1, 1, 2, 3, 4, 5, 6, 7, 8, 9}
			}
			accounts := newOpenAIResponsesDispatchBudgetAccounts(12)
			for i := range accounts {
				accounts[i].Extra["openai_passthrough"] = true
			}
			handler := newOpenAIFailoverTestHandlerWithAccounts(t, upstream, accounts)
			c, rec := newOpenAIResponsesDispatchBudgetContext(t, ctx)
			handler.Responses(c)
			require.NoError(t, upstream.readErr)
			require.Equal(t, wantCalls, upstream.calls, rec.Body.String())
			switch outcome {
			case "success":
				require.Equal(t, http.StatusOK, rec.Code, rec.Body.String())
			case "exhausted":
				require.Equal(t, http.StatusBadGateway, rec.Code, rec.Body.String())
				require.Contains(t, rec.Body.String(), "model attempt limit")
			case "canceled":
				require.Equal(t, statusClientClosedRequest, c.Writer.Status())
				require.Empty(t, rec.Body.String())
			}
		})
	}
}
