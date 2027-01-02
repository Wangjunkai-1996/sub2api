//go:build unit

package service

import (
	"context"
	"time"
)

// Keep the simulated owner separate from the durable route so the normal
// preemption release and refresh methods can exercise both lifetimes.
type wsRouteTestCache struct {
	openAIWSSessionPreemptCacheStub
	route OpenAIWSSessionRoute
}

func (c *wsRouteTestCache) ReadOpenAIWSSessionRoute(_ context.Context, group int64, keys OpenAIWSSessionRouteKeys) (OpenAIWSSessionRoute, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r := c.route
	r.Owner = string(c.owners[c.key(group, keys.OwnerWindow)])
	return r, nil
}

func (c *wsRouteTestCache) CompareAndSwapOpenAIWSSessionRoute(_ context.Context, group int64, keys OpenAIWSSessionRouteKeys, old, next OpenAIWSSessionRoute, _ time.Duration) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	key := c.key(group, keys.OwnerWindow)
	cur := c.route
	cur.Owner = string(c.owners[key])
	if cur != old {
		return false, nil
	}
	if keys.OwnerWindow != "" {
		if c.owners == nil {
			c.owners = make(map[string][]byte)
		}
		c.owners[key] = []byte(next.Owner)
	}
	next.Owner = ""
	c.route = next
	return true, nil
}

const wsResumeFull = `{"type":"response.create","model":"gpt-5.1","store":false,"instructions":"do this","input":[{"role":"user","content":"test"},{"role":"assistant","content":"done"},{"role":"user","content":"next"}]}`

const wsPinnedReason = `{"type":"reasoning","id":"rs_a","summary":[{"type":"summary_text","text":"summary"}],"encrypted_content":"opaque","content":null}`
const wsPinnedTool = `{"type":"function_call","call_id":"old","name":"edit","arguments":"{}"}`
const wsPinnedFinal = `{"role":"assistant","phase":"final_answer","content":"done"}`
const wsPinnedHistoryFrame = `{"type":"response.create","model":"gpt-5.1","store":false,"instructions":"do this","client_metadata":{"x-codex-turn-metadata":"{\"request_kind\":\"turn\",\"turn_id\":\"second\"}"},"input":[{"role":"user","content":"test"},` + wsPinnedReason + `,` + wsPinnedTool + `,{"type":"function_call_output","call_id":"old","output":"saved"},` + wsPinnedFinal + `,{"role":"user","content":"next"}]}`
