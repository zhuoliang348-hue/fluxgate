package integration

import (
	"context"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/cache"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/mockllm"
	"github.com/fluxgate/fluxgate/internal/proxy"
	"go.uber.org/goleak"
)

const (
	plainBody  = `{"model":"mock-gpt","messages":[{"role":"user","content":"hello"}]}`
	cachedBody = `{"model":"mock-gpt","messages":[{"role":"user","content":"hello"}],"temperature":0}`
)

// Faults are injected independently on each real upstream connection.
type backend struct {
	calls, status, delayMS atomic.Int32
	handler                http.Handler
}

func (b *backend) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	b.calls.Add(1)
	if b.handler != nil {
		b.handler.ServeHTTP(w, r)
		return
	}
	mockllm.New(mockllm.Config{Status: int(b.status.Load()), TTFT: time.Duration(b.delayMS.Load()) * time.Millisecond}).ServeHTTP(w, r)
}

func resilience(t *testing.T, a, b *backend, opts proxy.Options, edit func(*config.Config)) *fixture {
	t.Helper()
	t.Cleanup(func() {
		goleak.VerifyNone(t)
		if !t.Failed() {
			t.Log("goleak: no unexpected goroutines")
		}
	})
	t.Setenv("FLUXGATE_LISTEN_ADDR", "127.0.0.1:8080")
	t.Setenv("FLUXGATE_LOG_LEVEL", "info")
	cfg, err := config.Load("../../configs/gateway.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	cfg.Upstreams[0].Name = "primary"
	for i, h := range []*backend{a, b} {
		srv := httptest.NewServer(h)
		t.Cleanup(srv.Close)
		cfg.Upstreams[i].BaseURL = srv.URL + "/v1"
	}
	if edit != nil {
		edit(cfg)
	}
	gw, err := proxy.NewServerWithOptions(cfg, slog.New(slog.DiscardHandler), opts)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(gw)
	client := server.Client()
	client.Timeout = 15 * time.Second
	t.Cleanup(func() {
		client.CloseIdleConnections()
		server.Close()
		if err := gw.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
	})
	return &fixture{gateway: gw, url: server.URL, client: client}
}

type reply struct {
	status                          int
	upstream, attempts, cache, body string
	err                             error
}

func request(f *fixture, ctx context.Context, body string, h map[string]string) reply {
	r, err := f.post(ctx, body, h)
	if err != nil {
		return reply{err: err}
	}
	defer r.Body.Close()
	data, err := io.ReadAll(r.Body)
	return reply{r.StatusCode, r.Header.Get("X-FluxGate-Upstream"), r.Header.Get("X-FluxGate-Attempts"), r.Header.Get("X-FluxGate-Cache"), string(data), err}
}

func (r reply) check(t *testing.T, status int, upstream, attempts, cacheStatus string) {
	t.Helper()
	if r.err != nil || r.status != status || r.upstream != upstream || r.attempts != attempts || r.cache != cacheStatus {
		t.Fatalf("response %+v", r)
	}
}

func TestM2Failover(t *testing.T) {
	for _, code := range []int{500, 429} {
		for kind, body := range map[string]string{"json": plainBody, "sse": streamBody} {
			t.Run(kind+"-"+strconv.Itoa(code), func(t *testing.T) {
				a, b := new(backend), new(backend)
				a.status.Store(int32(code))
				f := resilience(t, a, b, proxy.Options{}, nil)
				r := request(f, t.Context(), body, nil)
				r.check(t, 200, "backup", "2", "BYPASS")
				if !strings.Contains(r.body, "hello") || (kind == "sse" && !strings.HasSuffix(r.body, "data: [DONE]\n\n")) || a.calls.Load() != 1 || b.calls.Load() != 1 {
					t.Fatal(r)
				}
				t.Logf("injected=%d HTTP=%d upstream=%s attempts=%s", code, r.status, r.upstream, r.attempts)
			})
		}
	}
}

func TestM2FirstFrameFailover(t *testing.T) {
	for _, payload := range []string{"", "data: [DONE]\n\n", "data: {}\n\n"} {
		t.Run(fmt.Sprintf("bytes-%d", len(payload)), func(t *testing.T) {
			a, b := new(backend), new(backend)
			a.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "text/event-stream")
				_ = http.NewResponseController(w).Flush()
				_, _ = io.WriteString(w, payload)
			})
			f := resilience(t, a, b, proxy.Options{}, nil)
			r := request(f, t.Context(), streamBody, nil)
			r.check(t, 200, "backup", "2", "BYPASS")
			if strings.Contains(r.body, `"error"`) || strings.Count(r.body, "[DONE]") != 1 || a.calls.Load() != 1 || b.calls.Load() != 1 {
				t.Fatal(r)
			}
		})
	}
}

func TestM2OpenHalfOpenRecovery(t *testing.T) {
	var elapsed atomic.Int64
	now := func() time.Time { return time.Unix(0, elapsed.Load()) }
	a, b := new(backend), new(backend)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	entered := make(chan struct{}, 2)
	var hold atomic.Bool
	a.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if hold.Load() {
			select {
			case entered <- struct{}{}:
			default:
			}
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		mockllm.New(mockllm.Config{Status: int(a.status.Load())}).ServeHTTP(w, r)
	})
	f := resilience(t, a, b, proxy.Options{Clock: now}, func(c *config.Config) {
		c.CircuitBreaker.ConsecutiveFailures = 2
		c.CircuitBreaker.OpenTimeout = time.Second
		c.CircuitBreaker.HalfOpenMaxProbes = 2
		c.CircuitBreaker.HalfOpenSuccessThreshold = 2
	})
	defer unblock()
	a.status.Store(500)
	for range 2 {
		request(f, t.Context(), plainBody, nil).check(t, 200, "backup", "2", "BYPASS")
	}
	for range 5 {
		request(f, t.Context(), plainBody, nil).check(t, 200, "backup", "1", "BYPASS")
	}
	if a.calls.Load() != 2 {
		t.Fatal("open breaker probed primary", a.calls.Load())
	}
	elapsed.Add(int64(time.Second + 1))
	a.status.Store(200)
	hold.Store(true)
	done := make(chan reply, 2)
	for range 2 {
		go func() { done <- request(f, t.Context(), plainBody, nil) }()
	}
	for range 2 {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("expected two probes")
		}
	}
	for range 8 {
		request(f, t.Context(), plainBody, nil).check(t, 200, "backup", "1", "BYPASS")
	}
	if a.calls.Load() != 4 {
		t.Fatal("probe limit exceeded", a.calls.Load())
	}
	unblock()
	for range 2 {
		(<-done).check(t, 200, "primary", "1", "BYPASS")
	}
	// A single new failure would reopen HalfOpen, but stays below the
	// Closed threshold of two. The next request must still hit primary.
	a.status.Store(500)
	request(f, t.Context(), plainBody, nil).check(t, 200, "backup", "2", "BYPASS")
	a.status.Store(200)
	request(f, t.Context(), plainBody, nil).check(t, 200, "primary", "1", "BYPASS")
	t.Log("2 failures opened primary, 5 bypasses, 2 probes in flight, 8 overflow requests routed to backup, primary closed and reused")
}

func tripOnce(c *config.Config) { c.CircuitBreaker.ConsecutiveFailures = 1 }

func TestM2ClientErrors(t *testing.T) {
	a, b := new(backend), new(backend)
	f := resilience(t, a, b, proxy.Options{}, tripOnce)
	for _, code := range []int{400, 401, 403, 404} {
		a.status.Store(int32(code))
		for range 3 {
			for _, body := range []string{plainBody, streamBody} {
				r := request(f, t.Context(), body, nil)
				r.check(t, code, "primary", "1", "BYPASS")
				if !strings.Contains(r.body, `"retryable":false`) {
					t.Fatal(r)
				}
			}
		}
	}
	if a.calls.Load() != 24 || b.calls.Load() != 0 {
		t.Fatal(a.calls.Load(), b.calls.Load())
	}
	t.Log("24 non-retryable client errors, no retry or trip")
}

func TestM2AllOpen(t *testing.T) {
	a, b := new(backend), new(backend)
	a.status.Store(429)
	b.status.Store(500)
	f := resilience(t, a, b, proxy.Options{}, tripOnce)
	request(f, t.Context(), plainBody, nil).check(t, 500, "backup", "2", "BYPASS")
	for _, body := range []string{plainBody, streamBody} {
		r := request(f, t.Context(), body, nil)
		r.check(t, 503, "", "0", "BYPASS")
		if !strings.Contains(r.body, `"code":"all_upstreams_unavailable"`) {
			t.Fatal(r)
		}
	}
	if a.calls.Load() != 1 || b.calls.Load() != 1 {
		t.Fatal(a.calls.Load(), b.calls.Load())
	}
	t.Log("HTTP 503 all_upstreams_unavailable, 0 additional upstream requests")
}

func TestM2CommittedDrop(t *testing.T) {
	a, b := new(backend), new(backend)
	f := resilience(t, a, b, proxy.Options{}, tripOnce)
	r := request(f, t.Context(), streamBody, map[string]string{"X-Mock-Drop-After-Chunks": "2"})
	r.check(t, 200, "primary", "1", "BYPASS")
	if strings.Count(r.body, `"delta"`) != 2 || !strings.Contains(r.body, `"error"`) || strings.Contains(r.body, "[DONE]") || b.calls.Load() != 0 {
		t.Fatal(r)
	}
	request(f, t.Context(), plainBody, nil).check(t, 200, "backup", "1", "BYPASS")
	t.Log("2 deltas then in-band error, no DONE or retry, next request avoided primary")
}

func TestM2EWMALatencyReversal(t *testing.T) {
	a, b := new(backend), new(backend)
	f := resilience(t, a, b, proxy.Options{}, func(c *config.Config) { c.Upstreams[1].Priority = 0 })
	measure := func(n int) int32 {
		before := a.calls.Load()
		for range n {
			r := request(f, t.Context(), plainBody, nil)
			if r.status != 200 || r.attempts != "1" {
				t.Fatal(r)
			}
		}
		return a.calls.Load() - before
	}
	a.delayMS.Store(5)
	b.delayMS.Store(120)
	first := measure(50)
	a.delayMS.Store(120)
	b.delayMS.Store(5)
	warmup := measure(20)
	second := measure(50)
	t.Logf("A/B 5/120ms: %d/%d, transition: %d/%d, 120/5ms: %d/%d", first, 50-first, warmup, 20-warmup, second, 50-second)
	if first < 40 || second > 10 || first == 50 {
		t.Fatal("unexpected EWMA distribution")
	}
}

func TestM2NoMockHeaders(t *testing.T) {
	a, b := new(backend), new(backend)
	check := func(status int) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Header.Get("X-Mock-Status") != "" || r.Header.Get("X-Mock-Other") != "" || r.Header.Get("X-Request-ID") != "test-id" {
				t.Error(r.Header)
			}
			mockllm.New(mockllm.Config{Status: status}).ServeHTTP(w, r)
		})
	}
	a.handler, b.handler = check(429), check(200)
	f := resilience(t, a, b, proxy.Options{}, func(c *config.Config) { c.Proxy.AllowMockHeaders = new(false) })
	h := map[string]string{"X-Mock-Status": "500", "X-Mock-Other": "secret", "X-Request-ID": "test-id"}
	request(f, t.Context(), plainBody, h).check(t, 200, "backup", "2", "BYPASS")
	if a.calls.Load() != 1 || b.calls.Load() != 1 {
		t.Fatal("expected both hops")
	}
	t.Log("both upstreams received the request ID and no mock headers")
}

func TestM2SingleFlight100(t *testing.T)         { runShared(t, 100, 0) }
func TestM2SingleFlightCancel5Of20(t *testing.T) { runShared(t, 20, 5) }

func runShared(t *testing.T, n, cancelCount int) {
	a, b := new(backend), new(backend)
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	a.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-release:
			mockllm.New(mockllm.Config{}).ServeHTTP(w, r)
		case <-r.Context().Done():
			t.Error("shared upstream canceled early")
		}
	})
	c := cache.New(cache.NewLRU(10, 1<<20, nil), time.Minute)
	f := resilience(t, a, b, proxy.Options{Cache: c}, nil)
	defer unblock()
	var req adapter.ChatRequest
	if err := json.Unmarshal([]byte(cachedBody), &req); err != nil {
		t.Fatal(err)
	}
	key := cache.Key(&req)
	await := func(want int) {
		t.Helper()
		deadline := time.Now().Add(8 * time.Second)
		for c.Waiters(key) != want || a.calls.Load() == 0 {
			if time.Now().After(deadline) {
				t.Fatalf("waiters=%d want=%d, upstream calls=%d", c.Waiters(key), want, a.calls.Load())
			}
			time.Sleep(time.Millisecond)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	stopped, completed := make(chan reply, n), make(chan reply, n)
	for i := range n {
		go func() {
			if i < cancelCount {
				stopped <- request(f, ctx, cachedBody, nil)
			} else {
				completed <- request(f, t.Context(), cachedBody, nil)
			}
		}()
		if i == 0 && cancelCount > 0 {
			await(1)
		} // Cancel the initiating caller too.
	}
	await(n)
	start := time.Now()
	cancel()
	for range cancelCount {
		select {
		case r := <-stopped:
			if !errors.Is(r.err, context.Canceled) {
				t.Fatal(r)
			}
		case <-time.After(time.Second):
			t.Fatal("waiter blocked behind upstream")
		}
	}
	await(n - cancelCount)
	elapsed := time.Since(start)
	unblock()
	attempts := 0
	for range n - cancelCount {
		r := <-completed
		r.check(t, 200, "primary", r.attempts, "MISS")
		if r.attempts == "1" {
			attempts++
		} else if r.attempts != "0" {
			t.Fatal(r)
		}
		if !strings.Contains(r.body, "hello") {
			t.Fatal(r)
		}
	}
	if (cancelCount == 0 && attempts != 1) || (cancelCount > 0 && attempts != 0) {
		t.Fatal(attempts)
	}
	request(f, t.Context(), cachedBody, nil).check(t, 200, "cache", "0", "HIT")
	if a.calls.Load() != 1 || b.calls.Load() != 0 {
		t.Fatal(a.calls.Load(), b.calls.Load())
	}
	t.Logf("concurrent=%d canceled=%d cancellation barrier=%s successes=%d upstream=1 follow-up=HIT attempts=0", n, cancelCount, elapsed, n-cancelCount)
}

func TestM2TimeoutBeforeCommit(t *testing.T) {
	for _, body := range []string{plainBody, streamBody} {
		t.Run(fmt.Sprintf("bytes-%d", len(body)), func(t *testing.T) {
			a, b := new(backend), new(backend)
			a.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				if body == streamBody {
					_ = http.NewResponseController(w).Flush()
				}
				select {
				case <-r.Context().Done():
				case <-time.After(3 * time.Second):
					t.Error("timed-out upstream was not closed")
				}
			})
			f := resilience(t, a, b, proxy.Options{}, func(c *config.Config) {
				tripOnce(c)
				c.Upstreams[0].Timeout = 80 * time.Millisecond
			})
			request(f, t.Context(), body, nil).check(t, 200, "backup", "2", "BYPASS")
			request(f, t.Context(), body, nil).check(t, 200, "backup", "1", "BYPASS")
			if a.calls.Load() != 1 || b.calls.Load() != 2 {
				t.Fatal(a.calls.Load(), b.calls.Load())
			}
		})
	}
}

func TestM2LastWaiterDisconnect(t *testing.T) {
	a, b := new(backend), new(backend)
	started, canceled := make(chan struct{}), make(chan struct{})
	a.handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if a.calls.Load() != 1 {
			mockllm.New(mockllm.Config{}).ServeHTTP(w, r)
			return
		}
		_, _ = io.Copy(io.Discard, r.Body)
		close(started)
		select {
		case <-r.Context().Done():
			close(canceled)
		case <-time.After(5 * time.Second):
			t.Error("shared load not canceled")
		}
	})
	f := resilience(t, a, b, proxy.Options{}, tripOnce)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	result := make(chan reply, 1)
	go func() { result <- request(f, ctx, cachedBody, nil) }()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("no upstream request")
	}
	cancel()
	if err := (<-result).err; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	select {
	case <-canceled:
	case <-time.After(3 * time.Second):
		t.Fatal("upstream cancellation missing")
	}
	request(f, t.Context(), cachedBody, nil).check(t, 200, "primary", "1", "MISS")
	request(f, t.Context(), plainBody, nil).check(t, 200, "primary", "1", "BYPASS")
	if a.calls.Load() != 3 || b.calls.Load() != 0 {
		t.Fatal(a.calls.Load(), b.calls.Load())
	}
	t.Log("last waiter canceled the upstream, same key loaded afresh, breaker stayed closed")
}
