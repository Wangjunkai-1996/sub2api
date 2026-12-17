package service

import (
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/pkg/logger"
	"go.uber.org/zap"
)

var privateImageHTTP privateImageHTTPStats

type privateImageHTTPStats struct {
	mu     sync.Mutex
	totals map[string]uint64
}

func (s *privateImageHTTPStats) increment(key string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.totals == nil {
		s.totals = make(map[string]uint64)
	}
	s.totals[key]++
}

func (s *privateImageHTTPStats) snapshot() map[string]uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make(map[string]uint64, len(s.totals))
	maps.Copy(out, s.totals)
	return out
}

// Count each HTTP client call before it can block. Its result describes response
// headers or a send error only. Body delivery and billing are checked separately.
func (s *privateImageHTTPStats) begin(req *http.Request, source string) func(*http.Response, error) {
	ignore := func(*http.Response, error) {}
	if req == nil || req.URL == nil || !strings.EqualFold(req.URL.Host, "kkai-chatgpt-web-image:8080") {
		return ignore
	}
	switch source {
	case "forward", "catalog", "sync", "self_test":
	default:
		return ignore
	}
	version, path, _ := strings.Cut(strings.TrimPrefix(req.URL.Path, "/"), "/")
	if version != "v1" && version != "v2" {
		return ignore
	}
	operation := "other"
	switch strings.TrimRight(path, "/") {
	case "models":
		operation = "models"
	case "images/generations":
		operation = "generate"
	case "images/edits":
		operation = "edit"
	}
	key := source + "." + version + "." + operation + "."
	s.increment(key + "attempt")
	return func(resp *http.Response, err error) {
		result := "other"
		switch {
		case err != nil || resp == nil:
			result = "send_error"
		case resp.StatusCode == http.StatusNotFound:
			result = "404"
		case resp.StatusCode >= 100 && resp.StatusCode < 600:
			result = strconv.Itoa(resp.StatusCode/100) + "xx"
		}
		s.increment(key + result)
	}
}

// StartPrivateImageHTTPStats emits cumulative snapshots even on idle gateways.
// Compare consecutive samples within one process and mark sequence gaps unknown.
func StartPrivateImageHTTPStats() func() {
	return privateImageHTTP.start(logger.L)
}

func (s *privateImageHTTPStats) start(currentLogger func() *zap.Logger) func() {
	started := time.Now().UnixMilli()
	stop, done := make(chan struct{}), make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(time.Minute)
		defer ticker.Stop()
		sequence := 0
		report := func() {
			sequence++
			currentLogger().Info("openai.images.private_http", zap.Int64("started_ms", started),
				zap.Int64("snapshot_ms", time.Now().UnixMilli()), zap.Int("sequence", sequence),
				zap.Any("totals", s.snapshot()))
		}
		report()
		for {
			select {
			case <-ticker.C:
				report()
			case <-stop:
				report()
				return
			}
		}
	}()
	return func() {
		close(stop)
		<-done
	}
}
