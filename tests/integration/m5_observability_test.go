package integration

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/fluxgate/fluxgate/internal/auth"
	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/control"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/mockllm"
	"github.com/fluxgate/fluxgate/internal/observability"
	"github.com/fluxgate/fluxgate/internal/proxy"
	"github.com/fluxgate/fluxgate/internal/queue"
	"github.com/redis/go-redis/v9"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.uber.org/goleak"
)

func m5Config(t *testing.T) *config.Config {
	t.Helper()
	c, err := config.Load("../../configs/gateway.example.yaml")
	mustM3(t, err)
	c.Upstreams = c.Upstreams[:1]
	return c
}

func TestM5Metrics(t *testing.T) {
	t.Cleanup(func() { goleak.VerifyNone(t) })
	db := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: db.Addr(), MaxRetries: -1})
	t.Cleanup(func() { client.Close() })
	q := queue.New(client, queue.Options{})
	mock := httptest.NewServer(mockllm.New(mockllm.Config{ChunkCount: 2}))
	t.Cleanup(mock.Close)
	c := m5Config(t)
	c.Auth.Enabled = true
	c.Batch.Enabled = true
	c.Upstreams[0].BaseURL = mock.URL + "/v1"
	c.CircuitBreaker.ConsecutiveFailures = 1
	store := ledger.NewMemStore()
	for _, k := range []ledger.Key{{TenantID: "a", KeyID: "a", BalanceMicros: 100000, RPMLimit: 4}, {TenantID: "b", KeyID: "b", BalanceMicros: 100000, TPMLimit: 1}} {
		mustM3(t, store.SeedKey(t.Context(), auth.HashKey(k.KeyID), k))
	}
	gw, err := proxy.NewServerWithOptions(c, slog.New(slog.DiscardHandler), proxy.Options{Store: store, Queue: q, BatchStore: batch.NewMemStore(), Clock: func() time.Time { return time.Unix(1000, 0) }})
	mustM3(t, err)
	t.Cleanup(func() { mustM3(t, gw.Shutdown(context.Background())) })
	call := func(body, key string, fail bool, want int) string {
		method, path := "POST", "/v1/chat/completions"
		if body == "" {
			method, path = "GET", "/metrics"
		}
		r := httptest.NewRequest(method, path, strings.NewReader(body))
		if key != "" {
			r.Header.Set("Authorization", "Bearer "+key)
		}
		if fail {
			r.Header.Set("X-Mock-Status", "500")
		}
		w := httptest.NewRecorder()
		gw.ServeHTTP(w, r)
		if w.Code != want {
			t.Fatal(w.Code, w.Body)
		}
		return w.Body.String()
	}
	scrape := func(lines ...string) {
		t.Helper()
		got := "\n" + call("", "", false, 200)
		for _, line := range lines {
			if !strings.Contains(got, "\n"+line+"\n") {
				t.Fatalf("missing %s in %s", line, got)
			}
		}
	}
	call(paidBody, "", false, 401)
	scrape(`fluxgate_circuit_breaker_state{upstream="local-mock"} 0`, `fluxgate_queue_depth{queue="high"} 0`)
	for _, p := range []string{"dead", "claimed", "high", "default", "low", "delayed"} {
		priority, delay := "high", time.Duration(0)
		if queue.ValidPriority(p) {
			priority = p
		}
		if p == "delayed" {
			delay = time.Minute
		}
		_, err := q.Enqueue(t.Context(), queue.Task{ID: p, Priority: priority, MaxRetries: 1}, delay)
		mustM3(t, err)
	}
	_, lease, err := q.Claim(t.Context(), "w", time.Minute)
	mustM3(t, err)
	_, err = q.Nack(t.Context(), lease, "terminal", false, 0)
	mustM3(t, err)
	_, _, err = q.Claim(t.Context(), "w", time.Minute)
	mustM3(t, err)
	call(cachedBody, "a", false, 200)
	call(cachedBody, "a", false, 200)
	call(streamBody, "a", false, 200)
	call(paidBody, "a", true, 500)
	call(paidBody, "a", false, 429)
	call(paidBody, "b", false, 429)
	scrape(
		`fluxgate_http_requests_total{cache_status="MISS",method="POST",model="mock-gpt",path="/v1/chat/completions",status="200",upstream="local-mock"} 1`,
		`fluxgate_http_request_duration_seconds_count{path="/v1/chat/completions",stream="true"} 1`,
		`fluxgate_llm_ttft_seconds_count{model="mock-gpt",upstream="local-mock"} 1`,
		`fluxgate_llm_tokens_total{kind="prompt",model="mock-gpt",upstream="local-mock"} 6`,
		`fluxgate_llm_tokens_total{kind="completion",model="mock-gpt",upstream="local-mock"} 3`,
		`fluxgate_circuit_breaker_state{upstream="local-mock"} 2`,
		`fluxgate_cache_events_total{outcome="hit"} 1`,
		`fluxgate_cache_events_total{outcome="miss"} 1`,
		`fluxgate_cache_events_total{outcome="bypass"} 4`,
		`fluxgate_ratelimit_rejections_total{reason="rpm"} 1`,
		`fluxgate_ratelimit_rejections_total{reason="tpm"} 1`,
		`fluxgate_billing_cost_micros_total{model="mock-gpt"} 12`)
	var depths []string
	for _, name := range []string{"high", "default", "low", "delayed", "inflight", "dlq"} {
		depths = append(depths, fmt.Sprintf(`fluxgate_queue_depth{queue="%s"} 1`, name))
	}
	scrape(depths...)
	// A fail-closed deployment with no reachable Redis must distinguish
	// backend failure from exhausted tenant tokens.
	closed := *c
	closed.RateLimit.DegradeMode = "fail_closed"
	denied, err := proxy.NewServerWithOptions(&closed, slog.New(slog.DiscardHandler), proxy.Options{Store: store, Queue: q, BatchStore: batch.NewMemStore()})
	mustM3(t, err)
	defer denied.Shutdown(context.Background())
	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(paidBody))
	req.Header.Set("Authorization", "Bearer a")
	w := httptest.NewRecorder()
	denied.ServeHTTP(w, req)
	if w.Code != 429 {
		t.Fatal(w.Code)
	}
	w = httptest.NewRecorder()
	denied.ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), `fluxgate_ratelimit_rejections_total{reason="redis"} 1`) {
		t.Fatal(w.Body)
	}
	t.Log("anonymous scrape, closed -> open, 6+3 tokens, cost=12 micros, six live queue depths, rpm/tpm/redis")

}

func TestM5DistributedTrace(t *testing.T) {
	for _, tc := range []struct {
		name, body, terminal string
		code                 int
	}{{"miss", cachedBody, "Settle", 200}, {"sse", streamBody, "Settle", 200}, {"refund", paidBody, "Refund", 500}} {
		t.Run(tc.name, func(t *testing.T) {
			defer goleak.VerifyNone(t)
			const tid = "123456789012345678901234567890ab"
			const pid = "1234567890abcdef"
			c := m5Config(t)
			c.Auth.Enabled = true
			c.Tracing.Enabled = true
			rec := tracetest.NewSpanRecorder()
			controlTrace, err := observability.NewTracing(t.Context(), c.Tracing, rec)
			mustM3(t, err)
			defer controlTrace.Shutdown(context.Background())
			store := ledger.NewMemStore()
			mustM3(t, store.SeedKey(t.Context(), auth.HashKey("key"), ledger.Key{TenantID: "tenant", KeyID: "key", BalanceMicros: 100000}))
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			mustM3(t, err)
			server := control.NewTracedServer(store, controlTrace)
			done := make(chan error, 1)
			go func() { done <- server.Serve(ln) }()
			defer func() { control.Stop(context.Background(), server); mustM3(t, <-done) }()
			c.Control.Addr = ln.Addr().String()
			parent := make(chan string, 1)
			mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				parent <- r.Header.Get("traceparent")
				mockllm.New(mockllm.Config{Status: tc.code}).ServeHTTP(w, r)
			}))
			defer mock.Close()
			c.Upstreams[0].BaseURL = mock.URL + "/v1"
			var logs bytes.Buffer
			gw, err := proxy.NewServerWithOptions(c, observability.NewLogger(&logs, c.Logging), proxy.Options{SpanProcessor: rec})
			mustM3(t, err)
			defer gw.Shutdown(context.Background())
			httpServer := httptest.NewServer(gw)
			defer httpServer.Close()
			r, err := http.NewRequestWithContext(t.Context(), "POST", httpServer.URL+"/v1/chat/completions", strings.NewReader(tc.body))
			mustM3(t, err)
			r.Header.Set("Authorization", "Bearer key")
			r.Header.Set("traceparent", "00-"+tid+"-"+pid+"-01")
			resp, err := httpServer.Client().Do(r)
			mustM3(t, err)
			_, err = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
			mustM3(t, err)
			httpServer.Close()
			if resp.StatusCode != tc.code || resp.Header.Get("X-Trace-ID") != tid {
				t.Fatal(resp.StatusCode, resp.Header)
			}
			mustM3(t, gw.Shutdown(t.Context()))
			var log map[string]any
			mustM3(t, json.Unmarshal(logs.Bytes(), &log))
			if log["trace_id"] != tid {
				t.Fatal(log)
			}
			spans := map[string]sdktrace.ReadOnlySpan{}
			for _, s := range rec.Ended() {
				if s.SpanContext().TraceID().String() == tid {
					spans[s.Name()] = s
				}
			}
			check := func(name, parentID string) string {
				t.Helper()
				s := spans[name]
				if s == nil || s.Parent().SpanID().String() != parentID {
					t.Fatalf("missing span or wrong parent for %s, want %s, spans %v", name, parentID, spans)
				}
				return s.SpanContext().SpanID().String()
			}
			root := check("gateway.http", pid)
			for _, op := range []string{"ValidateAPIKey", "ReserveQuota", tc.terminal + "Quota"} {
				client := check("grpc.client."+op, root)
				srv := check("grpc.server."+op, client)
				if op != "ValidateAPIKey" {
					check("ledger."+strings.ToLower(strings.TrimSuffix(op, "Quota")), srv)
				}
			}
			upstream := check("proxy.upstream", root)
			select {
			case got := <-parent:
				if got != "00-"+tid+"-"+upstream+"-01" {
					t.Fatal(got)
				}
			default:
				t.Fatal("unreached provider")
			}
			t.Logf("trace_id=%s %d spans verified including %s", tid, len(spans), tc.terminal)
		})
	}
}

func TestM5WorkerTrace(t *testing.T) {
	f := newM4(t, func(w http.ResponseWriter, r *http.Request) {
		if len(r.Header.Get("traceparent")) != 55 {
			t.Error("missing traceparent")
		}
		io.WriteString(w, okM4)
	})
	c := config.Defaults().Tracing
	c.Enabled = true
	rec := tracetest.NewSpanRecorder()
	tr, err := observability.NewTracing(t.Context(), c, rec)
	mustM3(t, err)
	t.Cleanup(func() { mustM3(t, tr.Shutdown(context.Background())) })
	f.Tracing = tr
	f.Metrics = observability.NewRegistry(f.Router.Models(), f.Router.Breakers(), f.Queue)
	stop, done := f.start(t)
	b := f.submit(t, "m5", "", paidBody)
	f.wait(t, b.ID, batch.Completed)
	stop()
	<-done
	w := httptest.NewRecorder()
	f.Metrics.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), `fluxgate_billing_cost_micros_total{model="mock-gpt"} 7`) {
		t.Fatal(w.Body)
	}
	spans := rec.Ended()
	if len(spans) != 2 || spans[0].Name() != "proxy.upstream" || spans[1].Name() != "worker.execute" || spans[0].Parent().SpanID() != spans[1].SpanContext().SpanID() {
		t.Fatal(spans)
	}
}

func TestM5Pprof(t *testing.T) {
	defer goleak.VerifyNone(t)
	c := m5Config(t)
	c.Pprof.Enabled = true
	for _, addr := range []string{"0.0.0.0:6060", ":6060", "[::]:6060", "127.0.0.2:6060", "localhost.evil:6060", "10.0.0.1:6060"} {
		c.Pprof.ListenAddr = addr
		if c.Validate() == nil {
			t.Fatal("unsafe bind", addr)
		}
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	mustM3(t, err)
	c.Pprof.ListenAddr = ln.Addr().String()
	ln.Close()
	gw, err := proxy.NewServer(c, slog.New(slog.DiscardHandler))
	mustM3(t, err)
	defer gw.Shutdown(context.Background())
	w := httptest.NewRecorder()
	gw.ServeHTTP(w, httptest.NewRequest("GET", "/debug/pprof/", nil))
	if w.Code != 404 {
		t.Fatal("profiling exposed on gateway")
	}
	cl := &http.Client{Timeout: time.Second * 3}
	defer cl.CloseIdleConnections()
	url := "http://" + c.Pprof.ListenAddr + "/debug/pprof/"
	res, err := cl.Get(url)
	mustM3(t, err)
	data, err := io.ReadAll(res.Body)
	res.Body.Close()
	mustM3(t, err)
	if res.StatusCode != 200 || !bytes.Contains(data, []byte("goroutine")) {
		t.Fatal(res.StatusCode)
	}
	mustM3(t, gw.Shutdown(t.Context()))
	if resp, err := cl.Get(url); err == nil {
		resp.Body.Close()
		t.Fatal("pprof still serving")
	}
}
