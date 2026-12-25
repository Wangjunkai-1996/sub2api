package service

import (
	"context"
	"encoding/json"
	"sort"
	"strconv"
	"time"

	infraerrors "github.com/Wei-Shaw/sub2api/internal/pkg/errors"
	"github.com/redis/go-redis/v9"
)

// One final valid result per account, egress and actual model per UTC hour.
// Contains neither credentials nor answer text. Read the historical route,
// never the current account assignment, even if the account later moves.
type candyPoint struct {
	ID                        int64
	At                        int64
	Model, Exit, Name, Status string
}

func candyHourKey(hour int64) string { return "account:candy:hour:" + strconv.FormatInt(hour, 10) }

func writeCandyHour(ctx context.Context, q redis.Pipeliner, id int64, c CandyCheck) {
	if c.Exit == "" {
		return
	}
	hour := c.At / 3600
	key := candyHourKey(hour)
	data, _ := json.Marshal(candyPoint{id, c.At, c.Model, c.Exit, c.ExitName, c.State})
	q.HSet(ctx, key, strconv.FormatInt(id, 10)+":"+c.Exit+":"+c.Model, data)
	q.ExpireAt(ctx, key, time.Unix((hour+169)*3600, 0))
}

type CandyCounts struct {
	Total      int `json:"total"`
	Normal     int `json:"normal"`
	Suspect    int `json:"suspect"`
	Degraded   int `json:"degraded"`
	Recovering int `json:"recovering"`
	Unknown    int `json:"unknown"`
	Error      int `json:"error"`
}

func (a *CandyCounts) add(status string) {
	a.Total++
	switch status {
	case "normal":
		a.Normal++
	case "suspect":
		a.Suspect++
	case "degraded":
		a.Degraded++
	case "recovering":
		a.Recovering++
	case "error":
		a.Error++
	default:
		a.Unknown++
	}
}

type CandyExit struct {
	CandyCounts
	Exit string `json:"exit"`
	Name string `json:"name"`
}
type CandyHour struct {
	CandyCounts
	At int64 `json:"at"`
}
type CandyStats struct {
	Counts  CandyCounts `json:"counts"`
	Alerts  []int64     `json:"alerts"`
	Models  []string    `json:"models"`
	Exits   []CandyExit `json:"exits"`
	Hours   []CandyHour `json:"hours"`
	members map[string]map[int64]candyPoint
}

func (s *AccountTestService) CandyStats(ctx context.Context, hours int, model string) (CandyStats, error) {
	stats, err := s.candyHours(ctx, hours, model)
	if err != nil {
		return stats, err
	}
	accounts, err := s.accountRepo.ListAllWithFilters(ctx, PlatformOpenAI, "", "", "", 0, "")
	if err != nil {
		return stats, err
	}
	states, err := s.readCandyStates(ctx, accounts)
	if err != nil {
		return stats, err
	}
	for _, st := range states {
		if model != "" && st.Model != model {
			continue
		}
		if st.Failures >= 3 {
			stats.Counts.add("error")
		} else {
			stats.Counts.add(st.Status)
		}
	}
	if policy := s.loadCandyPolicy(ctx); policy != nil {
		stats.Alerts = policy.Alerts
	}
	return stats, nil
}

func (s *AccountTestService) candyHours(ctx context.Context, hours int, model string) (CandyStats, error) {
	stats := CandyStats{members: map[string]map[int64]candyPoint{}, Models: []string{}, Exits: []CandyExit{}}
	if hours != 1 && hours != 6 && hours != 24 && hours != 168 {
		return stats, infraerrors.BadRequest("INVALID_CANDY_WINDOW", "Invalid window")
	}
	if s == nil || s.candyRedis == nil {
		return stats, errCandyUnavailable
	}
	now := time.Now().Unix()
	start := now - int64(hours)*3600
	models := map[string]bool{}
	for hour := start / 3600; hour <= now/3600; {
		// Bound the response bytes retained in a single Redis pipeline.
		q := s.candyRedis.Pipeline()
		var reads []*redis.StringSliceCmd
		for i := int64(0); i < 8 && hour+i <= now/3600; i++ {
			reads = append(reads, q.HVals(ctx, candyHourKey(hour+i)))
		}
		if _, err := q.Exec(ctx); err != nil {
			return stats, err
		}
		for _, read := range reads {
			point := CandyHour{At: hour * 3600}
			unique := map[int64]candyPoint{}
			for _, v := range read.Val() {
				var sample candyPoint
				if json.Unmarshal([]byte(v), &sample) != nil || sample.At < start {
					continue
				}
				models[sample.Model] = true
				if model != "" && sample.Model != model {
					continue
				}
				members := stats.members[sample.Exit]
				if members == nil {
					members = map[int64]candyPoint{}
					stats.members[sample.Exit] = members
				}
				if sample.At > members[sample.ID].At {
					members[sample.ID] = sample
				}
				if sample.At > unique[sample.ID].At {
					unique[sample.ID] = sample
				}
			}
			for _, p := range unique {
				point.add(p.Status)
			}
			stats.Hours = append(stats.Hours, point)
			hour++
		}
	}
	for name := range models {
		stats.Models = append(stats.Models, name)
	}
	sort.Strings(stats.Models)
	for exit, members := range stats.members {
		row := CandyExit{Exit: exit}
		var at int64
		for _, p := range members {
			row.add(p.Status)
			if p.At > at {
				row.Name = p.Name
				at = p.At
			}
		}
		stats.Exits = append(stats.Exits, row)
	}
	sort.Slice(stats.Exits, func(i, j int) bool { return stats.Exits[i].Exit < stats.Exits[j].Exit })
	return stats, nil
}
