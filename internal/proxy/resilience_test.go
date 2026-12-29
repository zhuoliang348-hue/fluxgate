package proxy

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/cache"
	cb "github.com/fluxgate/fluxgate/internal/circuitbreaker"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/mockllm"
	"github.com/fluxgate/fluxgate/internal/observability"
	"github.com/fluxgate/fluxgate/internal/router"
)

const zeroTemp = `{"model":"mock-gpt","messages":[{"role":"user","content":"hello"}],"temperature":0}`

func TestCacheHeadersUsageAndClock(t *testing.T) {
	var logs bytes.Buffer
	log := observability.NewLogger(&logs, config.LoggingConfig{Level: "info", Format: "json"})
	var calls atomic.Int32
	mock := mockllm.New(mockllm.Config{})
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		mock.ServeHTTP(w, r)
	}))
	defer up.Close()
	cfg := testConfig(t)
	cfg.Upstreams[0].BaseURL = up.URL + "/v1"
	now := time.Now()
	s, err := NewServerWithOptions(cfg, log, Options{Clock: func() time.Time { return now }})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(t.Context())
	check := func(body string, headers map[string]string, status string) string {
		t.Helper()
		logs.Reset()
		w := call(s, "POST", chatPath, body, headers)
		var entry map[string]any
		if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
			t.Fatal(err)
		}
		attempts, upstream := 1, "local-mock"
		if status == "HIT" {
			attempts, upstream = 0, "cache"
		}
		h := w.Result().Header
		if w.Code != 200 || h.Get("X-FluxGate-Cache") != status || h.Get("X-FluxGate-Attempts") != fmt.Sprint(attempts) || h.Get("X-FluxGate-Upstream") != upstream || entry["cache_status"] != status || entry["attempts"] != float64(attempts) || entry["upstream"] != upstream || entry["total_tokens"] != float64(4) {
			t.Fatal(h, entry, w.Body)
		}
		return w.Body.String()
	}
	first := check(zeroTemp, nil, "MISS")
	if check(`{"temperature":0,"messages":[{"content":"hello","role":"user"}],"model":"mock-gpt"}`, nil, "HIT") != first {
		t.Fatal("changed cached response")
	}
	check(zeroTemp, map[string]string{"Cache-Control": "private, no-cache"}, "BYPASS")
	check(zeroTemp, map[string]string{"X-FluxGate-Cache": "bypass"}, "BYPASS")
	now = now.Add(cfg.Cache.DefaultTTL)
	check(zeroTemp, nil, "MISS")
	check(normalRequest, nil, "BYPASS")
	check(normalRequest, map[string]string{"X-FluxGate-Cache": "enable"}, "MISS")
	check(normalRequest, map[string]string{"X-FluxGate-Cache": "enable"}, "HIT")
	if calls.Load() != 6 {
		t.Fatal(calls.Load())
	}
}

func TestCacheNeverStoresFailures(t *testing.T) {
	s := gateway(t, mockllm.New(mockllm.Config{}), slog.New(slog.DiscardHandler))
	for _, code := range []int{429, 500, 400} {
		w := call(s, "POST", chatPath, zeroTemp, map[string]string{"X-Mock-Status": fmt.Sprint(code)})
		if w.Code != code || w.Header().Get("X-FluxGate-Cache") != "MISS" || w.Header().Get("X-FluxGate-Attempts") != "1" {
			t.Fatal(w)
		}
	}
	for _, status := range []string{"MISS", "HIT"} {
		w := call(s, "POST", chatPath, zeroTemp, nil)
		if w.Code != 200 || w.Header().Get("X-FluxGate-Cache") != status {
			t.Fatal(w)
		}
	}
}

func TestDistinctAttemptsAndCap(t *testing.T) {
	for _, limit := range []int{1, 2, 3, 9} {
		cfg := testConfig(t)
		cfg.Routing.MaxAttempts = limit
		cfg.Cache.Enabled = false
		template := cfg.Upstreams[0]
		cfg.Upstreams = nil
		var calls [3]atomic.Int32
		for i := range calls {
			up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls[i].Add(1)
				http.Error(w, "failed", 500+i)
			}))
			defer up.Close()
			u := template
			u.Name, u.BaseURL, u.Priority = fmt.Sprintf("node%d", i), up.URL, i
			cfg.Upstreams = append(cfg.Upstreams, u)
		}
		s, err := NewServer(cfg, slog.New(slog.DiscardHandler))
		if err != nil {
			t.Fatal(err)
		}
		defer s.Shutdown(t.Context())
		count := min(limit, 3)
		for _, body := range []string{zeroTemp, streamRequest} {
			w := call(s, "POST", chatPath, body, nil)
			if w.Code != 499+count || w.Header().Get("X-FluxGate-Attempts") != fmt.Sprint(count) || w.Header().Get("X-FluxGate-Upstream") != fmt.Sprint("node", count-1) || w.Header().Get("X-FluxGate-Cache") != "BYPASS" {
				t.Fatal(limit, w)
			}
		}
		for i := range calls {
			if (i < count && calls[i].Load() != 2) || (i >= count && calls[i].Load() != 0) {
				t.Fatal(i, calls[i].Load())
			}
		}
	}
}

func TestCanceledAttemptCannotTripOrRetry(t *testing.T) {
	cfg := config.Defaults()
	cfg.CircuitBreaker.ConsecutiveFailures = 1
	a := &router.Upstream{Config: config.UpstreamConfig{Name: "a", Models: []string{"m"}, Weight: 1}, Breaker: cb.New(cfg.CircuitBreaker, nil)}
	b := &router.Upstream{Config: config.UpstreamConfig{Name: "b", Models: []string{"m"}, Weight: 1}, Breaker: cb.New(cfg.CircuitBreaker, nil)}
	s := routerSnapshot{maxAttempts: 2, router: router.New(cfg.Routing, []*router.Upstream{a, b})}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	run := func() {
		result, err := s.attempts(ctx, &adapter.ChatRequest{Model: "m"}, func(*router.Lease, cache.Result) error {
			cancel()
			return adapter.NewError(502, "server_error", "bad", "failed")
		})
		if err != context.Canceled || result.Attempts > 1 || a.Breaker.Snapshot().WindowRequests != 0 || b.Breaker.Snapshot().WindowRequests != 0 {
			t.Fatal(result, err)
		}
	}
	run()
	run()
}

func TestStreamLatencyUsesFirstFrame(t *testing.T) {
	var logs bytes.Buffer
	logger := observability.NewLogger(&logs, config.LoggingConfig{Level: "info", Format: "json"})
	s := gateway(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, "data: {\"choices\":[]}\n\n")
		_ = http.NewResponseController(w).Flush()
		time.Sleep(10 * time.Millisecond)
		_, _ = io.WriteString(w, "data: {\"usage\":{\"total_tokens\":3}}\n\ndata: [DONE]\n\n")
	}), logger)
	w := call(s, "POST", chatPath, streamRequest, nil)
	var entry struct {
		TTFT   float64 `json:"ttft_ms"`
		Total  float64 `json:"total_ms"`
		Tokens int     `json:"total_tokens"`
	}
	if err := json.Unmarshal(logs.Bytes(), &entry); err != nil {
		t.Fatal(err)
	}
	l, err := s.snapshot.Load().router.Select("mock-gpt", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer l.Finish(cb.OutcomeIgnored, 0)
	ms, ok := l.Upstream.EWMA()
	// The access log starts before selecting a provider. Its TTFT is an
	// upper bound on the provider-only sample, even on a slow machine.
	if !ok || ms > entry.TTFT || entry.TTFT >= entry.Total || entry.Tokens != 3 || !strings.Contains(w.Body.String(), `"total_tokens":3`) {
		t.Fatal(ms, entry, w.Body)
	}
}
