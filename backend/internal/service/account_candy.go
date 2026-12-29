package service

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/tidwall/gjson"
)

const candyModel = "gpt-6.3-astra"
const candyHistoryLimit = 60

const candyPrompt = `在一个黑色的袋子里放有三种口味的糖果，每种糖果有两种不同的形状（圆形和五角星形，不同的形状靠手感可以分辨）。现已知不同口味的糖和不同形状的数量统计如下表。参赛者需要在活动前决定摸出的糖果数目，那么，最少取出多少个糖果才能保证手中同时拥有不同形状的苹果味和桃子味的糖？（同时手中有圆形苹果味匹配五角星桃子味糖果，或者有圆形桃子味匹配五角星苹果味糖果都满足要求）
形状 | 苹果味 | 桃子味 | 西瓜味
圆形 | 7 | 9 | 8
五角星形 | 7 | 6 | 4
不许联网，自己计算。只回答最少取出的糖果总数，使用一个整数，不要解释。`

// Accept the requested integer and common unambiguous unit/answer wrappers.
// A negation or a competing number is not evidence of recovery.
var candyCorrectAnswer = regexp.MustCompile(`^(?:答案(?:是|为|[：:])?\s*)?21(?:\s*(?:个|颗)(?:糖果)?)?[。.!！]?$`)
var candyNumericAnswer = regexp.MustCompile(`^[+−-]?[0-9]+(?:\.[0-9]+)?$`)
var candyInteger = regexp.MustCompile(`^[+-]?[0-9]+$`)

// CandyCheck contains only the final assistant answer, never upstream diagnostics.
type CandyCheck struct {
	singlePlus bool
	newReview  bool
	retryAt    int64
	retryAfter time.Duration
	quotaReset bool
	Preview    string `json:"preview,omitempty"`
	DurationMS int64  `json:"duration_ms,omitempty"`
	Exit       string `json:"exit,omitempty"`
	ExitName   string `json:"exit_name,omitempty"`
	State      string `json:"state,omitempty"`
	Previous   string `json:"previous,omitempty"`
	Manual     bool   `json:"manual,omitempty"`
	Diagnostic bool   `json:"diagnostic,omitempty"`
	At         int64  `json:"at"`
	Status     string `json:"status"`
	Reason     string `json:"reason,omitempty"`
	HTTPStatus int    `json:"http_status,omitempty"`
	Model      string `json:"model,omitempty"`
	Answer     string `json:"answer,omitempty"`
}

// Single-answer classification is independent of the protection streak.
func (c CandyCheck) answerResult() string {
	if !c.valid() {
		return ""
	}
	answer := strings.TrimSpace(c.Answer)
	if answer == "" {
		return "format"
	}
	switch {
	case c.Status == "passed":
		return "normal"
	case answer == "29":
		return "degraded"
	case candyNumericAnswer.MatchString(answer):
		return "suspect"
	default:
		return "format"
	}
}

// Keep list payloads bounded. Full answers are fetched only in the detail view.
func (c CandyCheck) summary() CandyCheck {
	text := strings.TrimSpace(c.Answer)
	if runes := []rune(text); len(runes) > 24 {
		text = string(runes[:24]) + "…"
	}
	return CandyCheck{At: c.At, Status: c.Status, Model: c.Model, DurationMS: c.DurationMS, Preview: text}
}

func (check *CandyCheck) readResponse(body io.Reader) {
	scanner := bufio.NewScanner(io.LimitReader(body, 2<<20))
	scanner.Buffer(nil, 1<<20)
	var deltas strings.Builder
	for scanner.Scan() {
		data, ok := extractOpenAISSEDataLine(scanner.Text())
		if !ok {
			continue
		}
		if !gjson.Valid(data) {
			return
		}
		event := gjson.Parse(data)
		switch event.Get("type").Str {
		case "error", "response.failed", "response.incomplete", "response.refusal.delta", "response.refusal.done":
			return
		case "response.output_text.delta":
			deltas.WriteString(event.Get("delta").Str)
		case "response.completed":
			response := event.Get("response")
			if response.Get("status").Str != "completed" || response.Get("error").Value() != nil || response.Get("incomplete_details").Value() != nil {
				return
			}
			output := response.Get("output")
			var answer strings.Builder
			if !output.Exists() {
				answer.WriteString(deltas.String())
			}
			for _, item := range output.Array() {
				if item.Get("type").Str != "message" || item.Get("role").Str != "assistant" {
					continue
				}
				if status := item.Get("status").Str; status != "" && status != "completed" {
					return
				}
				for _, part := range item.Get("content").Array() {
					switch part.Get("type").Str {
					case "refusal":
						return
					case "output_text":
						answer.WriteString(part.Get("text").Str)
					}
				}
			}
			check.grade(answer.String())
			return
		}
	}
}

func (check *CandyCheck) grade(text string) {
	trimmed := strings.TrimSpace(text)
	if trimmed == "" || len(text) > 16<<10 {
		return
	}
	check.Answer = text
	check.Status = "format"
	if candyCorrectAnswer.MatchString(trimmed) {
		check.Status = "passed"
		return
	}
	if candyInteger.MatchString(trimmed) && strings.TrimLeft(strings.TrimPrefix(trimmed, "+"), "0") != "21" {
		check.Status = "calculation"
	}
}

// Chat Completions streams may end with usage after the stop chunk.
// Never grade a truncated response, tool output or reasoning.
func (check *CandyCheck) readChat(body io.Reader) {
	scanner := bufio.NewScanner(io.LimitReader(body, 2<<20))
	scanner.Buffer(nil, 1<<20)
	var answer strings.Builder
	for scanner.Scan() {
		line := scanner.Text()
		data, ok := extractOpenAISSEDataLine(line)
		if !ok {
			if !strings.HasPrefix(strings.TrimSpace(line), "{") {
				continue
			}
			data = line
		}
		if !gjson.Valid(data) {
			return
		}
		event := gjson.Parse(data)
		choice := event.Get("choices.0")
		if event.Get("error").Value() != nil || choice.Get("delta.refusal").Str != "" || choice.Get("message.refusal").Str != "" {
			return
		}
		answer.WriteString(choice.Get("delta.content").Str)
		if finish := choice.Get("finish_reason").Str; finish != "" {
			if finish == "stop" {
				if message := choice.Get("message.content"); message.Exists() {
					check.grade(message.Str)
				} else {
					check.grade(answer.String())
				}
			}
			return
		}
	}
}

func candyDiagnosticOnly(a *Account) bool {
	return !a.Schedulable || a.getExtraBool(candyAutoStoppedKey)
}

func candySkipReason(a *Account, diagnostic bool) string {
	switch {
	case !diagnostic && a.getExtraBool(candyAutoStoppedKey):
		return "stopped"
	case !a.IsActive():
		return "inactive"
	case !a.Schedulable && !diagnostic:
		return "paused"
	case a.AutoPauseOnExpired && a.ExpiresAt != nil && !time.Now().Before(*a.ExpiresAt):
		return "expired"
	case a.IsRateLimited():
		return "limited"
	case a.OverloadUntil != nil && time.Now().Before(*a.OverloadUntil):
		return "overload"
	case a.TempUnschedulableUntil != nil && time.Now().Before(*a.TempUnschedulableUntil):
		return "temporary"
	case a.SupportsAccountQuota() && a.IsQuotaExceeded():
		return "quota"
	}
	return ""
}

func candyHistoryKey(id int64) string {
	return fmt.Sprintf("account:candy:history:%d", id)
}

func (s *AccountTestService) checkCandy(ctx context.Context, candidate *Account, manual bool) CandyCheck {
	start := time.Now()
	result := CandyCheck{At: start.Unix(), Status: "skipped", Diagnostic: manual && candyDiagnosticOnly(candidate)}
	if result.Reason = candySkipReason(candidate, result.Diagnostic); result.Reason != "" {
		return result
	}
	probeCtx, cancel := context.WithTimeout(ctx, 50*time.Second)
	defer cancel()
	gateway := s.openaiGatewayService
	concurrency := gateway.concurrencyService
	var recoveryAttempt *OpenAI429Attempt
	// A background probe has no user session to select a pool route.
	// Pin it to the primary binding instead of rotating to a spare exit.
	var bindingID string
	if accountSupportsEgressPoolRuntime(candidate) && candidate.EgressMode == EgressModePool {
		for _, binding := range candidate.EgressBindings {
			if binding.IsPrimary {
				bindingID = binding.BindingID
				break
			}
		}
		if bindingID == "" {
			result.Reason = "egress"
			return result
		}
	}
	slot, err := acquireAccountSlotForSelectionWithBinding(probeCtx, concurrency, s.settingService, candidate, bindingID)
	if err != nil || slot == nil || !slot.Acquired {
		result.Reason = "busy"
		if err != nil && !errors.Is(err, ErrAccountEgressCapacityFull) {
			result.Reason = "egress"
		}
		return result
	}
	defer slot.ReleaseFunc()
	// Recheck before sending: credentials or scheduling may change during the round.
	account, err := s.accountRepo.GetByID(probeCtx, candidate.ID)
	if err != nil || account == nil || !supportsOpenAITextProbe(account, candyModel) {
		result.Reason = "changed"
		return result
	}
	// A pause seen at either read makes this check observation-only, even if
	// scheduling resumes while the upstream request is in flight.
	result.Diagnostic = result.Diagnostic || (manual && candyDiagnosticOnly(account))
	if result.Reason = candySkipReason(account, result.Diagnostic); result.Reason != "" {
		return result
	}
	account, err = PreserveSelectedAccountEgress(account, slot.Account)
	if err != nil || account.ProxyFallbackOriginID != nil || gateway.isOpenAIProxyStreamQuarantined(probeCtx, account) {
		result.Reason = "egress"
		return result
	}
	if result.Diagnostic {
		// Read the recovery gate without claiming or completing a recovery probe.
		statuses, err := concurrency.readOpenAI429Statuses(probeCtx, []int64{account.ID})
		if err != nil || statuses[account.ID] != nil {
			result.Reason = "recovery"
			return result
		}
	} else if account.IsOpenAIOAuthLike() && !account.IsShadow() {
		// The lease is authoritative for cooldown, early probes, active
		// probes and ramp pacing. A status snapshot cannot grant admission.
		var delay time.Duration
		recoveryAttempt, delay, err = concurrency.BeginOpenAI429Attempt(probeCtx, account.ID, "")
		if err != nil || recoveryAttempt == nil {
			result.Reason = "recovery"
			if delay > 0 {
				result.retryAt = time.Now().Add(delay).Unix() + 1
			}
			return result
		}
		defer recoveryAttempt.Release()
		probeCtx = recoveryAttempt.Context()
	}
	if recoveryAttempt != nil {
		account.OpenAI429Attempt = recoveryAttempt
	}
	if id, proxy := account.ProxyID, account.Proxy; id != nil && (proxy == nil || proxy.ID != *id || !proxy.IsActive() || proxy.IsExpired(time.Now())) {
		result.Reason = "egress"
		return result
	}
	probeCtx = ContextWithSelectedAccountEgress(probeCtx, account)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = (&http.Request{}).WithContext(probeCtx)
	c.Set(accountTestBackgroundKey, true)
	initAccountTestLogger(c, account.ID, candyModel, AccountTestModeDefault)
	bindAccountTestPlatform(c, account)
	result.Exit, result.ExitName = candyExit(account)
	result.Status = "failed"
	result.Reason = "invalid"
	if err := s.runOpenAIAccountTest(c, account, candyModel, candyPrompt, AccountTestModeDefault, &result); err != nil {
		result.Reason = "request"
	}
	if recoveryAttempt != nil {
		switch {
		case recoveryAttempt.Probe() && result.valid():
			if applied, err := recoveryAttempt.Accepted(probeCtx); err != nil || !applied {
				result.Status, result.Reason, result.Answer = "failed", "recovery", ""
			}
		case result.HTTPStatus == http.StatusTooManyRequests && !result.quotaReset:
			if applied, err := recoveryAttempt.RateLimited(probeCtx, result.retryAfter); err == nil && applied {
				// Let the next shared admission return the authoritative delay,
				// including any early probe permitted by the existing limiter.
				result.retryAt = time.Now().Unix() + 1
			}
		}
	}
	if result.Status != "failed" {
		result.Reason = ""
	} else if probeCtx.Err() != nil {
		result.Reason = "timeout"
	}
	result.DurationMS = time.Since(start).Milliseconds()
	return result
}

func candyExit(a *Account) (string, string) {
	if e := a.SelectedEgress; e != nil && e.RouteID > 0 {
		for _, b := range a.EgressBindings {
			if b.RouteID == e.RouteID && b.Route != nil && b.Route.Proxy != nil {
				return fmt.Sprintf("route:%d", e.RouteID), b.Route.Proxy.Name
			}
		}
		return fmt.Sprintf("route:%d", e.RouteID), ""
	}
	if a.ProxyID != nil && a.Proxy != nil {
		return fmt.Sprintf("proxy:%d", *a.ProxyID), a.Proxy.Name
	}
	return "direct", ""
}

// Extract timing only. Never persist upstream headers or error bodies in
// candy history or turn a diagnostic check into an account mutation.
func (c *CandyCheck) httpFailure(resp *http.Response) {
	c.Reason = "http"
	c.HTTPStatus = resp.StatusCode
	if c.HTTPStatus != http.StatusTooManyRequests || c.Diagnostic {
		return
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	kind, reset := classifyOpenAIOAuth429(resp.Header, body)
	now := time.Now()
	c.quotaReset = kind != openAIOAuth429Transient
	if hint := parseRetryAfterResetTime(resp.Header, now); hint != nil && hint.After(now) {
		c.retryAfter = hint.Sub(now)
		if reset == nil || hint.After(*reset) {
			reset = hint
		}
	}
	if reset != nil && reset.After(now) {
		c.retryAt = reset.Unix() + 1
	}
}
