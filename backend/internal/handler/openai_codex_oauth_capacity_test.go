//go:build unit

package handler

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Wei-Shaw/sub2api/internal/repository"
	"github.com/Wei-Shaw/sub2api/internal/server/middleware"
	"github.com/Wei-Shaw/sub2api/internal/service"
	"github.com/alicebob/miniredis/v2"
	coderws "github.com/coder/websocket"
	"github.com/gin-gonic/gin"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

type codexCapacityHTTP struct {
	service.HTTPUpstream
	target *url.URL
	client *http.Client
}

func (l codexCapacityHTTP) Do(req *http.Request, _ string, _ int64, _ int) (*http.Response, error) {
	clone := req.Clone(req.Context())
	clone.URL.Host = l.target.Host
	clone.URL.Scheme = l.target.Scheme
	clone.Host = l.target.Host
	return l.client.Do(clone)
}

func TestCodexOAuthLoopbackCapacity(t *testing.T) {
	for _, mode := range []string{"old_http", "new_ws"} {
		t.Run(mode, func(t *testing.T) {
			const item = `{"type":"message","role":"assistant","content":[{"type":"output_text","text":"ok"}]}`
			var creates, warm, connCount, requests atomic.Int32
			held, release := make(chan struct{}), make(chan struct{})
			var startHold, endHold sync.Once
			var holdNext atomic.Bool
			releaseHold := func() { endHold.Do(func() { close(release) }) }
			defer releaseHold()
			serve := func(ctx context.Context, p []byte, send func(string) error) error {
				if b := gjson.GetBytes(p, "generate"); b.Exists() && !b.Bool() {
					id := warm.Add(1)
					return send(fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_warm_%d","status":"completed","output":[],"usage":{"input_tokens":1,"output_tokens":0}}}`, id))
				}
				n := creates.Add(1)
				if holdNext.Swap(false) {
					startHold.Do(func() { close(held) })
					select {
					case <-release:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				if err := send(`{"type":"response.output_text.delta","output_index":0,"content_index":0,"delta":"ok"}`); err != nil {
					return err
				}
				if err := send(`{"type":"response.output_item.done","output_index":0,"item":` + item + `}`); err != nil {
					return err
				}
				return send(fmt.Sprintf(`{"type":"response.completed","response":{"id":"resp_capacity_%d","status":"completed","output":[%s],"usage":{"input_tokens":3,"output_tokens":1}}}`, n, item))
			}
			mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodGet {
					ws, err := coderws.Accept(w, r, nil)
					if err != nil {
						return
					}
					connCount.Add(1)
					defer ws.CloseNow()
					ws.SetReadLimit(8 << 20)
					for {
						_, p, err := ws.Read(r.Context())
						if err != nil {
							return
						}
						if serve(r.Context(), p, func(x string) error { return ws.Write(r.Context(), coderws.MessageText, []byte(x)) }) != nil {
							return
						}
					}
				}
				requests.Add(1)
				p, err := io.ReadAll(r.Body)
				if err != nil {
					return
				}
				w.Header().Set("Content-Type", "text/event-stream")
				_ = serve(r.Context(), p, func(x string) error {
					_, err := fmt.Fprintf(w, "data: %s\n\n", x)
					w.(http.Flusher).Flush()
					return err
				})
			}))
			t.Cleanup(mock.Close)
			target, err := url.Parse(mock.URL)
			require.NoError(t, err)
			saved := http.DefaultClient
			http.DefaultClient = &http.Client{Transport: codexRouteLoopback{target: target, transport: mock.Client().Transport}}
			t.Cleanup(func() { http.DefaultClient = saved })
			srv := miniredis.RunT(t)
			rdb := redis.NewClient(&redis.Options{Addr: srv.Addr()})
			t.Cleanup(func() { _ = rdb.Close() })
			settings := &codexRouteSettings{}
			settings.disabled.Store(mode == "old_http")
			account := service.Account{ID: 91, Type: service.AccountTypeOAuth, Platform: service.PlatformOpenAI, Status: service.StatusActive, Schedulable: true, Concurrency: 8, Credentials: map[string]any{"access_token": "synthetic", "chatgpt_account_id": "synthetic"}}
			h, _ := continuationTestGatewayWithSettings(t, account, codexCapacityHTTP{target: target, client: mock.Client()}, rdb, settings)
			group := int64(42)
			h.cfg.Gateway.NewAPIAttribution.DirectGroupIDs = []int64{group}
			key := &service.APIKey{ID: 101, UserID: 1, GroupID: &group, Group: &service.Group{ID: group, Status: service.StatusActive, Platform: service.PlatformOpenAI}, User: &service.User{ID: 1, Status: service.StatusActive}}
			router := gin.New()
			router.Use(func(c *gin.Context) {
				c.Set(string(middleware.ContextKeyAPIKey), key)
				c.Set(string(middleware.ContextKeyUser), middleware.AuthSubject{UserID: 1, Concurrency: 8})
				c.Next()
			})
			router.POST("/v1/responses", h.Responses)
			host := httptest.NewServer(router)
			t.Cleanup(host.Close)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()
			run := func(reqCtx context.Context, session, input string) (time.Duration, error) {
				start := time.Now()
				body := `{"model":"gpt-5.1","stream":true,"input":` + input + `}`
				req, err := http.NewRequestWithContext(reqCtx, "POST", host.URL+"/v1/responses", strings.NewReader(body))
				if err != nil {
					return 0, err
				}
				req.Header.Set("Content-Type", "application/json")
				req.Header.Set("Thread-Id", session)
				resp, err := host.Client().Do(req)
				if err != nil {
					return 0, err
				}
				defer resp.Body.Close()
				if resp.StatusCode != 200 {
					raw, _ := io.ReadAll(resp.Body)
					return 0, fmt.Errorf("%d: %s", resp.StatusCode, raw)
				}
				scanner := bufio.NewScanner(resp.Body)
				var first time.Duration
				complete := false
				for scanner.Scan() {
					data, ok := strings.CutPrefix(scanner.Text(), "data: ")
					if !ok {
						continue
					}
					kind := gjson.Get(data, "type").String()
					if first == 0 && kind == "response.output_text.delta" {
						first = time.Since(start)
					}
					if kind == "response.completed" {
						complete = true
					}
				}
				if scanner.Err() != nil {
					return 0, scanner.Err()
				}
				if !complete || first == 0 {
					return 0, fmt.Errorf("missing output or completion")
				}
				return first, nil
			}
			one := `[{"role":"user","content":"one"}]`
			history := `[{"role":"user","content":"one"},` + item + `,{"role":"user","content":"next"}]`
			tool, _ := json.Marshal(strings.Repeat("x", 1<<20))
			large := `[{"type":"function_call","name":"tool","call_id":"c","arguments":"{}"},{"type":"function_call_output","call_id":"c","output":` + string(tool) + `}]`
			var prev runtime.MemStats
			measure := func(name string, count int, call func(int) (time.Duration, error)) {
				t.Helper()
				runtime.ReadMemStats(&prev)
				r0 := srv.CommandCount()
				s0, w0, b0, c0, p0 := settings.reads.Load(), warm.Load(), creates.Load(), connCount.Load(), requests.Load()
				var wg sync.WaitGroup
				durations := make([]time.Duration, count)
				errs := make([]error, count)
				for i := 0; i < count; i++ {
					wg.Add(1)
					go func(i int) { defer wg.Done(); durations[i], errs[i] = call(i) }(i)
				}
				wg.Wait()
				var current runtime.MemStats
				runtime.ReadMemStats(&current)
				for _, e := range errs {
					require.NoError(t, e)
				}
				slices.Sort(durations)
				median := (durations[(count-1)/2] + durations[count/2]) / 2
				t.Logf("%s n=%d first_median_us=%d allocated_bytes=%d redis_commands=%d setting_reads=%d warm=%d business=%d ws_open=%d http_posts=%d", name, count, median.Microseconds(), current.TotalAlloc-prev.TotalAlloc, srv.CommandCount()-r0, settings.reads.Load()-s0, warm.Load()-w0, creates.Load()-b0, connCount.Load()-c0, requests.Load()-p0)
			}
			measure("first", 1, func(int) (time.Duration, error) { return run(ctx, "thread", one) })
			measure("followup", 1, func(int) (time.Duration, error) { return run(ctx, "thread", history) })
			measure("four_threads", 4, func(i int) (time.Duration, error) { return run(ctx, fmt.Sprintf("parallel-%d", i), one) })
			measure("large_tool", 1, func(int) (time.Duration, error) { return run(ctx, "large", large) })
			cc := repository.NewConcurrencyCache(rdb, 15, 120)
			holdNext.Store(true)
			requestCtx, stop := context.WithCancel(ctx)
			defer stop()
			done := make(chan struct{})
			go func() {
				defer close(done)
				_, _ = run(requestCtx, "cancel", `[{"role":"user","content":"hold_smoke"}]`)
			}()
			select {
			case <-held:
			case <-ctx.Done():
				t.Fatal("cancel probe did not reach upstream")
			}
			start := time.Now()
			stop()
			releaseHold()
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal("cancel probe did not exit")
			}
			require.Eventually(t, func() bool {
				u, e1 := cc.GetUserConcurrency(ctx, 1)
				a, e2 := cc.GetAccountConcurrency(ctx, 91)
				return e1 == nil && e2 == nil && u == 0 && a == 0
			}, 3*time.Second, 5*time.Millisecond)
			t.Logf("after_cancel user_slots=0 account_slots=0 observed_us=%d", time.Since(start).Microseconds())
		})
	}
}
