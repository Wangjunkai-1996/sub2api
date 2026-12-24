package service

import (
	"bufio"
	"context"
	"encoding/json"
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
	At     int64  `json:"at"`
	Status string `json:"status"`
	Model  string `json:"model,omitempty"`
	Answer string `json:"answer,omitempty"`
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
			trimmed := strings.TrimSpace(answer.String())
			if trimmed == "" || answer.Len() > 16<<10 {
				return
			}
			check.Answer = answer.String()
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
			return
		}
	}
}

func (s *AccountTestService) runCandyChecks(now time.Time) {
	if s == nil || s.candyRedis == nil || s.openaiGatewayService == nil || s.openaiGatewayService.concurrencyService == nil {
		return
	}
	ctx, cancel := context.WithDeadline(context.Background(), now.Truncate(3*time.Minute).Add(175*time.Second))
	defer cancel()
	// Keep the round claim until expiry so a later replica cannot repeat a fast round.
	key := fmt.Sprintf("account:candy:round:%d", now.Unix()/180)
	won, err := s.candyRedis.SetNX(ctx, key, 1, 6*time.Minute).Result()
	if err != nil {
		logger.LegacyPrintf("service.account_candy", "round claim failed: %v", err)
	}
	if !won {
		return
	}
	accounts, err := s.accountRepo.ListSchedulableByPlatform(ctx, PlatformOpenAI)
	if err != nil {
		logger.LegacyPrintf("service.account_candy", "cannot list accounts: %v", err)
		return
	}
	var targets []*Account
	for i := range accounts {
		a := &accounts[i]
		if a.IsSchedulable() && supportsOpenAITextProbe(a, candyModel) {
			targets = append(targets, a)
		}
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
		if i > 0 {
			select {
			case <-ctx.Done():
				return
			case <-time.After(time.Until(now.Add(time.Duration(i) * interval))):
			}
		}
		select {
		case <-ctx.Done():
			return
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
	probeCtx, cancel := context.WithTimeout(ctx, 50*time.Second)
	defer cancel()
	// Use the normal concurrency and egress limits, without claiming a 429 recovery probe.
	gateway := s.openaiGatewayService
	concurrency := gateway.concurrencyService
	if concurrency.OpenAI429Statuses(probeCtx, []Account{*candidate})[candidate.ID] != nil {
		return
	}
	slot, err := acquireAccountSlotForSelection(probeCtx, concurrency, s.settingService, candidate)
	if err != nil || slot == nil || !slot.Acquired {
		return
	}
	defer slot.ReleaseFunc()
	// Recheck before sending: credentials or scheduling may change during the round.
	account, err := s.accountRepo.GetByID(probeCtx, candidate.ID)
	if err != nil || account == nil || !account.IsSchedulable() || !supportsOpenAITextProbe(account, candyModel) {
		return
	}
	account, err = PreserveSelectedAccountEgress(account, slot.Account)
	if err != nil || gateway.isOpenAIProxyStreamQuarantined(probeCtx, account) || (account.ProxyID != nil && account.Proxy == nil) {
		return
	}
	probeCtx = ContextWithSelectedAccountEgress(probeCtx, account)
	c, _ := gin.CreateTestContext(httptest.NewRecorder())
	c.Request = (&http.Request{}).WithContext(probeCtx)
	c.Set(accountTestBackgroundKey, true)
	initAccountTestLogger(c, account.ID, candyModel, AccountTestModeDefault)
	bindAccountTestPlatform(c, account)
	result := CandyCheck{At: time.Now().Unix(), Status: "failed"}
	_ = s.runOpenAIAccountTest(c, account, candyModel, "", AccountTestModeDefault, &result)
	key := candyHistoryKey(account.ID)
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
		logger.LegacyPrintf("service.account_candy", "account=%d history write failed: %v", account.ID, err)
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
