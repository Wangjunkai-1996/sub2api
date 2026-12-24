package service

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/tidwall/gjson"
)

const candyModel = "gpt-6.3-astra"
const candyHistoryLimit = 60

const candyPrompt = `在一个黑色的袋子里放有三种口味的糖果，每种糖果有两种不同的形状（圆形和五角星形，不同的形状靠手感可以分辨）。现已知不同口味的糖和不同形状的数量统计如下表。参赛者需要在活动前决定摸出的糖果数目，那么，最少取出多少个糖果才能保证手中同时拥有不同形状的苹果味和桃子味的糖？（同时手中有圆形苹果味匹配五角星桃子味糖果，或者有圆形桃子味匹配五角星苹果味糖果都满足要求）
形状 | 苹果味 | 桃子味 | 西瓜味
圆形 | 7 | 9 | 8
五角星形 | 7 | 6 | 4
不许联网，自己计算。只回答最少取出的糖果总数，使用一个整数，不要解释。`

// Match a whole number even next to words or units, never part of 121, -21 or 21.5.
var candyNumber = regexp.MustCompile(`[-−]?[0-9]+(?:\.[0-9]+)?`)
var candyInteger = regexp.MustCompile(`^[+-]?[0-9]+$`)

// CandyCheck contains only the final assistant answer, never upstream diagnostics.
type CandyCheck struct {
	At         int64  `json:"at"`
	Status     string `json:"status"`
	Reason     string `json:"reason,omitempty"`
	HTTPStatus int    `json:"http_status,omitempty"`
	Model      string `json:"model,omitempty"`
	Answer     string `json:"answer,omitempty"`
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
	for _, number := range candyNumber.FindAllString(trimmed, -1) {
		if number == "21" {
			check.Status = "passed"
			return
		}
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

// The previous release uses SETNX with value 1. Reserve its key ahead of
// the tick so rollback replicas cannot steal a round. Any current replica
// can consume the reservation, even if the reserving process exited.
func (s *AccountTestService) reserveCandyRound(now time.Time) {
	if s == nil || s.candyRedis == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := s.candyRedis.SetNX(ctx, fmt.Sprintf("account:candy:round:%d", now.Unix()/180+1), "reserved", 90*time.Second).Err(); err != nil {
		logger.LegacyPrintf("service.account_candy", "reserve round failed: %v", err)
	}
}

var claimCandyRound = redis.NewScript(`
local v=redis.call('GET',KEYS[1])
if v and v~='reserved' then return 0 end
redis.call('SET',KEYS[1],'running','EX',360)
return 1`)

func candySkipReason(a *Account) string {
	switch {
	case !a.IsActive():
		return "inactive"
	case !a.Schedulable:
		return "paused"
	case a.AutoPauseOnExpired && a.ExpiresAt != nil && !time.Now().Before(*a.ExpiresAt):
		return "expired"
	case a.IsRateLimited():
		return "limited"
	case a.OverloadUntil != nil && time.Now().Before(*a.OverloadUntil):
		return "overload"
	case a.TempUnschedulableUntil != nil && time.Now().Before(*a.TempUnschedulableUntil):
		return "temporary"
	case !a.IsSchedulable():
		return "quota"
	}
	return ""
}

// The scheduler runs every three minutes. Six rounds is the longest
// interval below twenty minutes, leaving room for the two-minute spread.
func candyFrequencyReason(a *Account, history []CandyCheck, now time.Time) string {
	if len(history) == 0 {
		return ""
	}
	lastUse := a.CreatedAt
	if a.LastUsedAt != nil {
		lastUse = *a.LastUsedAt
	}
	if !lastUse.IsZero() && now.Sub(lastUse) >= time.Hour {
		return "idle"
	}
	var streak string
	var lastRound int64
	count := 0
	for i := len(history) - 1; i >= 0; i-- {
		c := history[i]
		if c.Status == "skipped" {
			if c.Reason == "frequency" {
				continue
			}
			break // Resume promptly after idle, limits or unavailable capacity.
		}
		status := c.Status
		if status == "format" {
			status = "calculation"
		}
		if count == 0 {
			streak, lastRound = status, c.At/180
		} else if status != streak {
			break
		}
		count++
	}
	if count < 3 {
		return ""
	}
	// Any stable three-result streak, including wrong answers, uses the
	// same adaptive interval as successful answers. Six rounds reach 18 minutes.
	rounds := int64(5)
	if count >= 6 {
		rounds = 6
	}
	if now.Unix()/180-lastRound < rounds {
		return "frequency"
	}
	return ""
}

func (s *AccountTestService) runCandyChecks(now time.Time) {
	if s == nil || s.candyRedis == nil || s.openaiGatewayService == nil || s.openaiGatewayService.concurrencyService == nil {
		return
	}
	ctx, cancel := context.WithDeadline(context.Background(), now.Truncate(3*time.Minute).Add(175*time.Second))
	defer cancel()
	// Keep the round claim until expiry so a later replica cannot repeat a fast round.
	key := fmt.Sprintf("account:candy:round:%d", now.Unix()/180)
	won, err := claimCandyRound.Run(ctx, s.candyRedis, []string{key}).Int()
	if err != nil {
		logger.LegacyPrintf("service.account_candy", "round claim failed: %v", err)
	}
	if won != 1 {
		return
	}
	accounts, err := s.accountRepo.ListAllWithFilters(ctx, PlatformOpenAI, "", "", "", 0, "")
	if err != nil {
		logger.LegacyPrintf("service.account_candy", "cannot list accounts: %v", err)
		return
	}
	var active []Account
	for i := range accounts {
		a := &accounts[i]
		if !supportsOpenAITextProbe(a, candyModel) {
			continue
		}
		if reason := candySkipReason(a); reason != "" {
			s.saveCandy(ctx, a.ID, CandyCheck{At: now.Unix(), Status: "skipped", Reason: reason})
		} else {
			active = append(active, *a)
		}
	}
	history := s.CandyHistory(ctx, active)
	var targets []*Account
	for i := range active {
		a := &active[i]
		if reason := candyFrequencyReason(a, history[a.ID], now); reason != "" {
			s.saveCandy(ctx, a.ID, CandyCheck{At: now.Unix(), Status: "skipped", Reason: reason})
			continue
		}
		targets = append(targets, a)
	}
	if len(targets) == 0 {
		return
	}
	// Keep start times stable across rounds and reserve the last minute for responses.
	sort.Slice(targets, func(i, j int) bool { return targets[i].ID < targets[j].ID })
	interval := 2 * time.Minute / time.Duration(len(targets))
	slots := make(chan struct{}, 30)
	var workers sync.WaitGroup
	defer workers.Wait()
	for i, candidate := range targets {
		if ctx.Err() != nil {
			s.saveCandy(ctx, candidate.ID, CandyCheck{At: now.Unix(), Status: "skipped", Reason: "budget"})
			continue
		}
		if i > 0 {
			select {
			case <-ctx.Done():
			case <-time.After(time.Until(now.Add(time.Duration(i) * interval))):
			}
		}
		select {
		case <-ctx.Done():
			s.saveCandy(ctx, candidate.ID, CandyCheck{At: now.Unix(), Status: "skipped", Reason: "budget"})
			continue
		case slots <- struct{}{}:
		}
		workers.Go(func() {
			defer func() { <-slots }()
			s.checkCandy(ctx, candidate)
		})
	}
}

func candyHistoryKey(id int64) string {
	return fmt.Sprintf("account:candy:history:%d", id)
}

func (s *AccountTestService) checkCandy(ctx context.Context, candidate *Account) {
	result := CandyCheck{At: time.Now().Unix(), Status: "skipped"}
	defer func() { s.saveCandy(ctx, candidate.ID, result) }()
	probeCtx, cancel := context.WithTimeout(ctx, 50*time.Second)
	defer cancel()
	// Use the normal concurrency and egress limits, without claiming a 429 recovery probe.
	gateway := s.openaiGatewayService
	concurrency := gateway.concurrencyService
	if concurrency.OpenAI429Statuses(probeCtx, []Account{*candidate})[candidate.ID] != nil {
		result.Reason = "recovery"
		return
	}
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
			return
		}
	}
	slot, err := acquireAccountSlotForSelectionWithBinding(probeCtx, concurrency, s.settingService, candidate, bindingID)
	if err != nil || slot == nil || !slot.Acquired {
		result.Reason = "busy"
		if err != nil && !errors.Is(err, ErrAccountEgressCapacityFull) {
			result.Reason = "egress"
		}
		return
	}
	defer slot.ReleaseFunc()
	// Recheck before sending: credentials or scheduling may change during the round.
	account, err := s.accountRepo.GetByID(probeCtx, candidate.ID)
	if err != nil || account == nil || !supportsOpenAITextProbe(account, candyModel) {
		result.Reason = "changed"
		return
	}
	if result.Reason = candySkipReason(account); result.Reason != "" {
		return
	}
	account, err = PreserveSelectedAccountEgress(account, slot.Account)
	if err != nil || account.ProxyFallbackOriginID != nil || gateway.isOpenAIProxyStreamQuarantined(probeCtx, account) {
		result.Reason = "egress"
		return
	}
	if id, proxy := account.ProxyID, account.Proxy; id != nil && (proxy == nil || proxy.ID != *id || !proxy.IsActive() || proxy.IsExpired(time.Now())) {
		result.Reason = "egress"
		return
	}
	probeCtx = ContextWithSelectedAccountEgress(probeCtx, account)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = (&http.Request{}).WithContext(probeCtx)
	c.Set(accountTestBackgroundKey, true)
	initAccountTestLogger(c, account.ID, candyModel, AccountTestModeDefault)
	bindAccountTestPlatform(c, account)
	result.Status = "failed"
	result.Reason = "invalid"
	if err := s.runOpenAIAccountTest(c, account, candyModel, candyPrompt, AccountTestModeDefault, &result); err != nil {
		result.Reason = "request"
	}
	if result.Status != "failed" {
		result.Reason = ""
	} else if probeCtx.Err() != nil {
		result.Reason = "timeout"
	}
}

func (s *AccountTestService) saveCandy(parent context.Context, id int64, result CandyCheck) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(parent), 3*time.Second)
	defer cancel()
	key := candyHistoryKey(id)
	data, err := json.Marshal(result)
	if err != nil {
		return
	}
	_, err = s.candyRedis.TxPipelined(ctx, func(pipe redis.Pipeliner) error {
		pipe.RPush(ctx, key, data)
		pipe.LTrim(ctx, key, -candyHistoryLimit, -1)
		pipe.Expire(ctx, key, 7*24*time.Hour)
		return nil
	})
	if err != nil {
		logger.LegacyPrintf("service.account_candy", "account=%d history write failed: %v", id, err)
	}
}

// CandyHistory fetches one page in a single pipeline, oldest first.
// Only wrong answers need their text and model in the list response.
func (s *AccountTestService) CandyHistory(ctx context.Context, accounts []Account) map[int64][]CandyCheck {
	if s == nil || s.candyRedis == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	pipe := s.candyRedis.Pipeline()
	reads := make(map[int64]*redis.StringSliceCmd)
	for i := range accounts {
		a := &accounts[i]
		if supportsOpenAITextProbe(a, candyModel) {
			reads[a.ID] = pipe.LRange(ctx, candyHistoryKey(a.ID), -candyHistoryLimit, -1)
		}
	}
	if len(reads) == 0 {
		return nil
	}
	if _, err := pipe.Exec(ctx); err != nil {
		return nil
	}
	history := make(map[int64][]CandyCheck, len(reads))
	for id, cmd := range reads {
		history[id] = make([]CandyCheck, 0, len(cmd.Val()))
		for _, data := range cmd.Val() {
			var check CandyCheck
			if json.Unmarshal([]byte(data), &check) != nil {
				continue
			}
			if check.Status == "passed" || check.Status == "failed" {
				check.Answer = ""
				check.Model = ""
			}
			history[id] = append(history[id], check)
		}
	}
	return history
}
