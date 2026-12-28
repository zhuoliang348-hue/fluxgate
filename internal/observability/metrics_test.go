package observability

import (
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/fluxgate/fluxgate/internal/circuitbreaker"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/queue"
	"github.com/redis/go-redis/v9"
	"go.uber.org/goleak"
)

func TestRegistryIsolation(t *testing.T) {
	defer goleak.VerifyNone(t)
	now := time.Now()
	c := circuitbreaker.DefaultConfig()
	c.ConsecutiveFailures = 1
	b := circuitbreaker.New(c, func() time.Time { return now })
	db, err := miniredis.Run()
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	client := redis.NewClient(&redis.Options{Addr: db.Addr(), MaxRetries: -1})
	defer client.Close()
	q := queue.New(client, queue.Options{})
	reg := NewRegistry([]string{"m"}, map[string]*circuitbreaker.Breaker{"a": b}, q)
	other := NewRegistry(nil, nil, nil)
	scrape := func(reg *Registry) string {
		w := httptest.NewRecorder()
		reg.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
		if w.Code != 200 {
			t.Fatal(w.Body)
		}
		return w.Body.String()
	}
	h := reg.AccessLog(slog.New(slog.DiscardHandler), http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		x := RequestMetrics(r.Context())
		x.FirstChunk()
		x.CacheStatus = "MISS"
		x.Rejection = "redis"
		x.Attempts = 1
		x.Upstream = "a"
		x.Model = "user-model"
		x.CostMicros = 7
		x.Usage.CompletionTokens = 2
		x.Usage.PromptTokens = -1
	}))
	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest("TEST", "/private-id", nil))
	got := scrape(reg)
	for _, s := range []string{`fluxgate_queue_depth{queue="default"} 0`, `fluxgate_circuit_breaker_state{upstream="a"} 0`, `fluxgate_billing_cost_micros_total{model="unknown"} 7`, `fluxgate_ratelimit_rejections_total{reason="redis"} 1`, `method="OTHER"`, `path="unmatched"`} {
		if !strings.Contains(got, s) {
			t.Fatal(s, got)
		}
	}
	if strings.Contains(got, "user-model") || strings.Contains(got, "private-id") || strings.Contains(scrape(other), "fluxgate_http_requests_total") {
		t.Fatal("unbounded label or shared registry")
	}
	ticket, err := b.Allow()
	if err != nil {
		t.Fatal(err)
	}
	ticket.Finish(circuitbreaker.OutcomeFailure)
	if !strings.Contains(scrape(reg), `fluxgate_circuit_breaker_state{upstream="a"} 2`) {
		t.Fatal("not open")
	}
	now = now.Add(c.OpenTimeout)
	client.Close()
	got = scrape(reg)
	if !strings.Contains(got, `fluxgate_circuit_breaker_state{upstream="a"} 1`) || strings.Contains(got, "fluxgate_queue_depth") || !strings.Contains(got, "fluxgate_queue_scrape_success 0") {
		t.Fatal(got)
	}
}

func TestAdmin(t *testing.T) {
	defer goleak.VerifyNone(t)
	empty, err := StartMetrics("", nil)
	if err != nil || empty.Shutdown(t.Context()) != nil {
		t.Fatal(err)
	}
	if p, err := StartPprof(config.PprofConfig{}); p != nil || err != nil {
		t.Fatal(p, err)
	}
	if _, err := StartPprof(config.PprofConfig{Enabled: true, ListenAddr: ":6060"}); err == nil {
		t.Fatal("wildcard accepted")
	}
	m, err := StartMetrics("127.0.0.1:0", NewRegistry(nil, nil, nil))
	if err != nil {
		t.Fatal(err)
	}
	defer m.Shutdown(t.Context())
	addr := m.server.Addr
	if _, err := StartMetrics(addr, NewRegistry(nil, nil, nil)); err == nil {
		t.Fatal("duplicate bind")
	}
	client := &http.Client{Timeout: time.Second * 3}
	defer client.CloseIdleConnections()
	check := func(path string, status int) {
		resp, err := client.Get("http://" + addr + path)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		io.Copy(io.Discard, resp.Body)
		if resp.StatusCode != status {
			t.Fatal(path, resp.StatusCode)
		}
	}
	check("/metrics", 200)
	check("/healthz", 200)
	check("/debug/pprof/", 404)
	if err = m.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	_, port, _ := net.SplitHostPort(addr)
	p, err := StartPprof(config.PprofConfig{Enabled: true, ListenAddr: "localhost:" + port})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Shutdown(t.Context())
	check("/debug/pprof/", 200)
	check("/debug/pprof/cmdline", 200)
	check("/debug/pprof/symbol", 200)
	check("/metrics", 404)
}
