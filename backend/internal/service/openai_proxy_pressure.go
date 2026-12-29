package service

import (
	"encoding/json"
	"io"
	"net"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// The optional local, read-only file aggregates all listeners of each physical
// gateway. Neither an account ID nor a public exit IP identifies that resource.
type gatewayPressure struct {
	path       string
	next       atomic.Int64
	refreshing atomic.Bool
	latest     atomic.Pointer[pressureSnapshot]
}

type pressureSnapshot struct {
	timestamp int64
	endpoints map[string]bool
}

func (p *gatewayPressure) active(now time.Time) map[string]bool {
	if p.path == "" {
		return nil
	}
	if now.Unix() >= p.next.Load() && p.refreshing.CompareAndSwap(false, true) {
		p.next.Store(now.Unix() + 3)
		// No disk, Docker or network I/O on the scheduler's critical path.
		go func() {
			defer p.refreshing.Store(false)
			p.latest.Store(readGatewayPressure(p.path))
		}()
	}
	s := p.latest.Load()
	if s == nil || s.timestamp > now.Unix() || now.Unix()-s.timestamp > 30 {
		return nil
	}
	return s.endpoints
}

func readGatewayPressure(path string) *pressureSnapshot {
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() > 65536 {
		return nil
	}
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	data, err := io.ReadAll(io.LimitReader(f, 65537))
	if err != nil || len(data) > 65536 {
		return nil
	}
	var sample struct {
		Version   int   `json:"version"`
		Timestamp int64 `json:"timestamp"`
		Gateways  []struct {
			Host     string `json:"host"`
			Ports    []int  `json:"ports"`
			Pressure bool   `json:"pressure"`
		} `json:"gateways"`
	}
	if json.Unmarshal(data, &sample) != nil || sample.Version != 1 {
		return nil
	}
	endpoints := make(map[string]bool)
	for _, g := range sample.Gateways {
		if !g.Pressure {
			continue
		}
		if g.Host == "" || len(g.Ports) == 0 {
			return nil
		}
		for _, port := range g.Ports {
			if port < 1 || port > 65535 {
				return nil
			}
			endpoints[net.JoinHostPort(strings.ToLower(g.Host), strconv.Itoa(port))] = true
		}
	}
	return &pressureSnapshot{timestamp: sample.Timestamp, endpoints: endpoints}
}

func (p *proxySelection) pressured(proxy *Proxy) bool {
	return proxy != nil && len(p.pressure) > 0 && p.pressure[net.JoinHostPort(strings.ToLower(proxy.Host), strconv.Itoa(proxy.Port))]
}
