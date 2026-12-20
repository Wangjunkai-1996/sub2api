package service

import (
	"context"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"time"
)

// Preferences only. The ordinary scheduler still owns every admission and lease.
type OpenAIPlusAffinityCache interface {
	LoadOpenAIPlusAffinity(ctx context.Context, groupID int64, session string, ids []int64) (OpenAIPlusAffinity, error)
	RememberOpenAIPlusAccount(ctx context.Context, session string, accountID int64) error
	PauseOpenAIPlusProtection(ctx context.Context, groupID int64) error
}

type OpenAIPlusAffinity struct {
	Recent    []int64
	Protected map[int64]bool
}

type openAIPlusSessionKey struct{}

const plusAffinityTimeout = 100 * time.Millisecond

// WithOpenAIPlusSession opts ordinary text turns into subscription preferences.
// Without an explicit session, respect other turns' protection but never claim it.
func WithOpenAIPlusSession(ctx context.Context, key *APIKey, model, sessionID string) context.Context {
	session := ""
	if key != nil && key.ID > 0 && sessionID != "" && model != "" {
		seed := fmt.Sprintf("%d:%d:%s\x00%s", derefGroupID(key.GroupID), key.ID, model, sessionID)
		session = fmt.Sprintf("%x", sha256.Sum256([]byte(seed)))
	}
	return context.WithValue(ctx, openAIPlusSessionKey{}, session)
}

func singleSlotPlus(a *Account) bool {
	return a != nil && a.Concurrency == 1 && a.IsOpenAIOAuth() && !a.IsShadow() &&
		strings.EqualFold(strings.TrimSpace(a.GetCredential("plan_type")), "plus")
}

func (s *defaultOpenAIAccountScheduler) loadPlusAffinity(ctx context.Context, req *OpenAIAccountScheduleRequest, subscriptions []*Account) OpenAIPlusAffinityCache {
	cache, ok := s.service.cache.(OpenAIPlusAffinityCache)
	if !ok || req.plusSession == nil {
		return nil
	}
	var ids []int64
	for _, a := range subscriptions {
		if singleSlotPlus(a) {
			ids = append(ids, a.ID)
		}
	}
	if len(ids) == 0 {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, plusAffinityTimeout)
	defer cancel()
	prefs, err := cache.LoadOpenAIPlusAffinity(ctx, derefGroupID(req.GroupID), *req.plusSession, ids)
	if err != nil {
		return nil
	}
	req.plusAffinity = prefs
	return cache
}

// Partition before Top-K so a high-scoring protected account cannot hide an
// idle alternative. Keep the protected tail available for same-request spill.
func (p OpenAIPlusAffinity) order(pool []openAIAccountCandidateScore, rank func([]openAIAccountCandidateScore) []openAIAccountCandidateScore) []openAIAccountCandidateScore {
	if len(pool) < 2 || len(p.Recent)+len(p.Protected) == 0 {
		return rank(pool)
	}
	recent := make([]openAIAccountCandidateScore, len(p.Recent))
	normal := make([]openAIAccountCandidateScore, 0, len(pool))
	var held []openAIAccountCandidateScore
	for _, c := range pool {
		id := c.account.ID
		if p.Protected[id] {
			held = append(held, c)
		} else if pos := slices.Index(p.Recent, id); pos >= 0 && singleSlotPlus(c.account) {
			recent[pos] = c
		} else {
			normal = append(normal, c)
		}
	}
	ordered := recent[:0]
	for _, c := range recent {
		if c.account != nil {
			ordered = append(ordered, c)
		}
	}
	ordered = append(ordered, rank(normal)...)
	return append(ordered, rank(held)...)
}

// A capacity spill suspends protection in this group, without deleting history.
func pausePlusProtection(ctx context.Context, cache OpenAIPlusAffinityCache, groupID int64) {
	ctx, cancel := context.WithTimeout(ctx, plusAffinityTimeout)
	defer cancel()
	_ = cache.PauseOpenAIPlusProtection(ctx, groupID)
}

// RecordOpenAIPlusTurn runs after releasing the slot. A failed attempt or
// temporary API-key fallback must never become the last successful Plus turn.
func (s *OpenAIGatewayService) RecordOpenAIPlusTurn(ctx context.Context, d OpenAIAccountScheduleDecision, a *Account, result *OpenAIForwardResult, err error) {
	if d.plusSession == "" || err != nil || ctx.Err() != nil || result == nil || result.ClientDisconnect ||
		result.ImageCount > 0 || !result.SucceededForScheduling() || !singleSlotPlus(a) || d.SelectedAccountID != a.ID {
		return
	}
	if cache, ok := s.cache.(OpenAIPlusAffinityCache); ok {
		ctx, cancel := context.WithTimeout(ctx, plusAffinityTimeout)
		defer cancel()
		_ = cache.RememberOpenAIPlusAccount(ctx, d.plusSession, a.ID)
	}
}
