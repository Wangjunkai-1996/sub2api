package service

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
)

const candySettingsKey = "openai_candy_settings"
const candyLifetime = 7 * 24 * time.Hour
const candyWindow = 30 * 60
const candyLegacyInterval = 30 * 60

type CandySettings struct {
	GroupRouting    CandyGroupRouting `json:"group_routing"`
	Enabled         bool              `json:"enabled"`
	Mode            string            `json:"mode"`
	Wrong           int               `json:"wrong"`
	Recovery        int               `json:"recovery"`
	NormalMinutes   int               `json:"normal_minutes"`
	MaxMinutes      int               `json:"max_minutes"`
	RetrySeconds    int               `json:"retry_seconds"`
	DegradedMinutes int               `json:"degraded_minutes"`
	IdleMinutes     int               `json:"idle_minutes"`
	MaxPercent      int               `json:"max_percent"`
	MinAvailable    int               `json:"min_available"`
	BurstGuard      bool              `json:"burst_guard"`
}

type storedCandySettings struct {
	CandySettings
	CadenceVersion int `json:"cadence_version"`
}

func defaultCandySettings() CandySettings {
	return CandySettings{
		// GPT - Plus. Empty lists leave the current memberships untouched.
		GroupRouting: CandyGroupRouting{Enabled: true, Normal: []int64{}, Suspect: []int64{}, Degraded: []int64{13}},
		Enabled:      true, Mode: "monitor", Wrong: 3, Recovery: 3,
		NormalMinutes: 1, MaxMinutes: 5, RetrySeconds: 30, DegradedMinutes: 5, IdleMinutes: 60,
		MaxPercent: 30, MinAvailable: 1, BurstGuard: true,
	}
}

func (p CandySettings) validate() error {
	if (p.Mode != "monitor" && p.Mode != "demote" && p.Mode != "isolate") ||
		p.Wrong < 2 || p.Wrong > 10 || p.Recovery < 1 || p.Recovery > 10 ||
		p.NormalMinutes < 1 || p.NormalMinutes > 10 || p.MaxMinutes < p.NormalMinutes || p.MaxMinutes > 25 ||
		p.RetrySeconds < 10 || p.RetrySeconds > 120 || p.DegradedMinutes < 1 || p.DegradedMinutes > 10 ||
		p.IdleMinutes < 30 || p.IdleMinutes > 1440 || p.MaxPercent < 1 || p.MaxPercent > 100 || p.MinAvailable < 1 || p.MinAvailable > 10000 {
		return infraerrors.BadRequest("INVALID_CANDY_SETTINGS", "Invalid candy check settings")
	}
	return nil
}

func (s *AccountTestService) CandySettings(ctx context.Context) (CandySettings, error) {
	p := defaultCandySettings()
	if s.settingService == nil || s.settingService.settingRepo == nil {
		return p, nil
	}
	raw, err := s.settingService.settingRepo.GetValue(ctx, candySettingsKey)
	if errors.Is(err, ErrSettingNotFound) {
		return p, nil
	}
	if err != nil {
		return p, err
	}
	if strings.TrimSpace(raw) == "" {
		return p, nil
	}
	stored := storedCandySettings{CandySettings: p}
	if err = json.Unmarshal([]byte(raw), &stored); err != nil {
		return p, err
	}
	p = stored.CandySettings
	// Migrate the previous default pair without overwriting custom intervals.
	if stored.CadenceVersion == 0 && p.NormalMinutes == 3 && p.MaxMinutes == 18 {
		p.NormalMinutes, p.MaxMinutes = 1, 5
	}
	return p, p.validate()
}

func (s *AccountTestService) UpdateCandySettings(ctx context.Context, p CandySettings) error {
	if err := p.validate(); err != nil {
		return err
	}
	if s.settingService == nil || s.settingService.settingRepo == nil {
		return errCandyUnavailable
	}
	if err := s.validateCandyGroups(ctx, p.GroupRouting); err != nil {
		return err
	}
	data, err := json.Marshal(storedCandySettings{CandySettings: p, CadenceVersion: 1})
	if err != nil {
		return err
	}
	if err = s.settingService.settingRepo.Set(ctx, candySettingsKey, string(data)); err != nil {
		return err
	}
	if s.candyRedis != nil {
		if err = s.syncCandyAdmission(ctx, p); err != nil {
			return err
		}
	}
	return s.invalidateCandyPolicy(ctx)
}

// State tracks reasoning independently of transport errors. Skips don't extend
// evidence lifetimes or change the consecutive-answer window.
type CandyState struct {
	PlusLateness int   `json:"plus_lateness,omitempty"`
	PlusHeldAt   int64 `json:"plus_held_at,omitempty"`
	// ReviewID binds recovery progress to one rate-limit incident. The Redis
	// marker is read before probing and compared again at commit.
	ReviewID       string `json:"review_id,omitempty"`
	ReviewPending  bool   `json:"review_pending,omitempty"`
	review         string
	AutoStopped    bool    `json:"auto_stopped,omitempty"`
	LastResult     string  `json:"last_result,omitempty"`
	Status         string  `json:"status"`
	Passed         int     `json:"passed"`
	Wrong          int     `json:"wrong"`
	Failures       int     `json:"failures"`
	LastAt         int64   `json:"last_at"`
	ValidAt        int64   `json:"valid_at"`
	NextAt         int64   `json:"next_at"`
	Since          int64   `json:"since"`
	Model          string  `json:"model,omitempty"`
	Exit           string  `json:"exit,omitempty"`
	ExitName       string  `json:"exit_name,omitempty"`
	Idle           bool    `json:"idle,omitempty"`
	Streak         []int64 `json:"streak,omitempty"`
	Protection     string  `json:"protection,omitempty"`
	ProtectedAt    int64   `json:"protected_at,omitempty"`
	RecoveryTarget int     `json:"recovery_target,omitempty"`
}

func (c CandyCheck) valid() bool {
	return c.Status == "passed" || c.Status == "calculation" || c.Status == "format"
}

func (st CandyState) displayStatus() string {
	if st.Failures >= 3 {
		return "error"
	}
	return st.Status
}

func (st *CandyState) expire(now int64) {
	if st.Status == "" {
		st.Status = "unknown"
	}
	if st.ValidAt > 0 && now-st.ValidAt >= int64(candyLifetime/time.Second) {
		st.Since = 0
		st.Status = "unknown"
		st.ValidAt = 0
		st.PlusHeldAt = 0
		st.LastResult = ""
		st.Wrong = 0
		st.Passed = 0
		st.Streak = nil
	}
	if st.Since != 0 && st.Status == "recovering" && now-st.ValidAt > candyWindow {
		st.Status = "degraded"
		st.Passed = 0
		st.Streak = nil
	}
	if st.Since == 0 && (st.Idle || (st.ValidAt > 0 && now-st.ValidAt > candyWindow)) {
		st.Status = "unknown"
		st.Wrong = 0
		st.Passed = 0
		st.Streak = nil
	}
}

func (st *CandyState) advance(c CandyCheck, p CandySettings, now int64) {
	st.expire(now)
	previousDue := st.NextAt
	st.NextAt = now + int64(p.NormalMinutes)*60
	// An inconclusive manual check must not undo persistent-error backoff.
	// An actual rate limit has its own higher-priority retry deadline.
	if c.Manual && st.LastResult == "degraded" && (c.Status == "failed" || c.Status == "skipped") && !c.newReview && c.retryAt == 0 {
		defer func() {
			if st.NextAt < previousDue {
				st.NextAt = previousDue
			}
		}()
	}
	if c.Status == "released" {
		*st = CandyState{Status: "unknown", NextAt: now + 30, LastAt: st.LastAt, Model: st.Model, Exit: st.Exit, ExitName: st.ExitName}
		return
	}
	if c.Status == "skipped" {
		if c.Reason == "idle" {
			st.Idle = true
			st.Failures = 0
			st.NextAt = 0
			st.expire(now)
		}
		if c.Reason == "busy" || c.Reason == "budget" {
			st.NextAt = now + 30
		}
		if c.retryAt > 0 {
			st.NextAt = c.retryAt
		}
		return
	}
	st.Idle = false
	st.LastAt = c.At
	if !c.valid() {
		st.Failures++
		if st.Failures < 3 {
			st.NextAt = now + 60
		} else {
			st.NextAt = now + int64(p.MaxMinutes)*60
		}
		if c.retryAt > 0 {
			st.NextAt = c.retryAt
		}
		return
	}
	if st.Model != "" && st.Model != c.Model {
		st.Since = 0
		st.Streak = nil
		st.Passed = 0
		st.Wrong = 0
	}
	st.Failures = 0
	st.ValidAt = c.At
	st.LastResult = c.answerResult()
	st.Model = c.Model
	st.Exit = c.Exit
	st.ExitName = c.ExitName
	if (c.Status == "passed" && st.Wrong > 0) || (c.Status != "passed" && st.Passed > 0) {
		st.Streak = nil
	}
	// Enforce the window across the whole sequence, not just adjacent answers.
	window := int64(candyWindow)
	if c.Status == "passed" {
		// Custom intervals must still permit the configured streak. Allow
		// one extra minute per answer for probe time and dispatch jitter.
		if span := int64(p.Recovery * (p.NormalMinutes + 1) * 60); span > window {
			window = span
		}
	}
	for len(st.Streak) > 0 && c.At-st.Streak[0] > window {
		st.Streak = st.Streak[1:]
	}
	st.Streak = append(st.Streak, c.At)
	if len(st.Streak) > 10 {
		st.Streak = st.Streak[len(st.Streak)-10:]
	}
	if c.Status == "passed" {
		st.Wrong = 0
		// Stable accounts stay stable even when the oldest sample leaves the
		// window. A new or interrupted streak must fit inside the window.
		if st.Status == "normal" && st.Passed >= p.Recovery && st.Since == 0 {
			st.Passed++
		} else {
			st.Passed = len(st.Streak)
		}
		if st.Passed < p.Recovery {
			st.Status = "recovering"
			return
		}
		st.Since = 0
		st.Status = "normal"
		st.NextAt = now + int64(p.MaxMinutes)*60
		return
	}
	st.Passed = 0
	if st.Since == 0 {
		st.Wrong = len(st.Streak)
	} else {
		st.Wrong++
	}
	// 29 is strong evidence immediately. Keep checking quickly until the
	// ordinary wrong-answer threshold is reached, then back off.
	if st.Since == 0 && (st.Wrong >= p.Wrong || st.LastResult == "degraded") {
		st.Since = c.At
	}
	if st.Since == 0 {
		st.Status = "suspect"
		st.NextAt = now + 60
		if st.Wrong == 1 {
			st.NextAt = now + int64(p.RetrySeconds)
		}
		return
	}
	st.Status = "degraded"
	switch {
	case st.Wrong < p.Wrong:
		st.NextAt = now + 60
	case st.Wrong == p.Wrong:
		st.NextAt = now + int64(p.DegradedMinutes)*60
	case st.Wrong == p.Wrong+1:
		st.NextAt = now + 600
	default:
		st.NextAt = now + 1800
	}
}

// Older states recorded the last valid time but not its result. Only use an
// exact sample at that time to repair the schedule, never to assign groups.
func (st *CandyState) restoreCandyInterval(samples []CandyCheck) {
	if st.LastResult != "" || st.Wrong == 0 || st.NextAt == 0 || len(samples) == 0 {
		return
	}
	c := samples[len(samples)-1]
	if c.At != st.ValidAt {
		return
	}
	if c.Answer == "" {
		c.Answer = c.Preview
	}
	st.LastResult = c.answerResult()
	if st.LastResult == "degraded" && st.NextAt < st.ValidAt+candyLegacyInterval {
		st.NextAt = st.ValidAt + candyLegacyInterval
	}
}
