package integration

import (
	"context"
	"crypto/rand"
	"encoding/json/v2"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/auth"
	"github.com/fluxgate/fluxgate/internal/cache"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/control"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/mockllm"
	"github.com/fluxgate/fluxgate/internal/proxy"
	"go.uber.org/goleak"
)

const paidBody = `{"model":"mock-gpt","messages":[{"role":"user","content":"hi"}],"max_tokens":1}`

func m3Leaks(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t)
		if !t.Failed() {
			t.Log("goleak.VerifyNone passed without exclusions")
		}
	})
}

func mustM3(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

type plane struct {
	db                    ledger.Provisioner
	client                *control.Client
	addr, redis, upstream string
	calls                 atomic.Int64
	cache                 *cache.Cache
}

func newPlane(t *testing.T, db ledger.Provisioner, redisAddr string) *plane {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	mustM3(t, err)
	grpc := control.NewServer(db)
	done := make(chan error, 1)
	go func() { done <- grpc.Serve(l) }()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		control.Stop(ctx, grpc)
		mustM3(t, <-done)
	})
	p := &plane{db: db, addr: l.Addr().String(), redis: redisAddr}
	p.client, err = control.NewClient(p.addr, 5*time.Second)
	mustM3(t, err)
	t.Cleanup(func() { mustM3(t, p.client.Close()) })
	mock := mockllm.New(mockllm.Config{ChunkCount: 2})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "" {
			t.Error("client credential reached provider")
		}
		p.calls.Add(1)
		mock.ServeHTTP(w, r)
	}))
	p.upstream = upstream.URL + "/v1"
	t.Cleanup(upstream.Close)
	return p
}

func memoryPlane(t *testing.T) (*plane, *miniredis.Miniredis) {
	m3Leaks(t)
	r := miniredis.RunT(t)
	return newPlane(t, ledger.NewMemStore(), r.Addr()), r
}

func (p *plane) seed(t *testing.T, raw string, k ledger.Key) {
	t.Helper()
	if k.KeyID == "" {
		k.KeyID = k.TenantID + "-key"
	}
	mustM3(t, p.db.SeedKey(t.Context(), auth.HashKey(raw), k))
}

func (p *plane) gateway(t *testing.T) *fixture {
	t.Helper()
	t.Setenv("FLUXGATE_LISTEN_ADDR", "127.0.0.1:8080")
	t.Setenv("FLUXGATE_LOG_LEVEL", "info")
	cfg, err := config.Load("../../configs/gateway.example.yaml")
	mustM3(t, err)
	cfg.Upstreams = cfg.Upstreams[:1]
	cfg.Upstreams[0].BaseURL = p.upstream
	cfg.Upstreams[0].Models = []string{"mock-gpt", "private"}
	cfg.Auth.Enabled = true
	cfg.Control.Addr = p.addr
	cfg.Control.Timeout = 5 * time.Second
	cfg.Redis.Addr = p.redis
	cfg.Redis.Timeout = 500 * time.Millisecond
	cfg.Ledger.FlushInterval = time.Hour // force Shutdown to deliver the tail
	cfg.Pricing.DefaultMaxTokens = 8
	gw, err := proxy.NewServerWithOptions(cfg, slog.New(slog.DiscardHandler), proxy.Options{Cache: p.cache, Clock: func() time.Time { return time.Unix(1000, 0) }})
	mustM3(t, err)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	mustM3(t, err)
	done := make(chan error, 1)
	go func() { done <- gw.Serve(ln) }()
	f := &fixture{gateway: gw, url: "http://" + ln.Addr().String(), client: &http.Client{Transport: &http.Transport{MaxIdleConnsPerHost: 128}, Timeout: 15 * time.Second}}
	t.Cleanup(func() {
		f.client.CloseIdleConnections()
		if err := gw.Shutdown(context.Background()); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil {
			t.Error(err)
		}
	})
	return f
}

func (p *plane) balance(t *testing.T, id string, want ledger.Balance) {
	t.Helper()
	got, err := p.client.GetTenantBalance(t.Context(), id)
	mustM3(t, err)
	if got != want {
		t.Fatalf("balance=%+v want=%+v", got, want)
	}
	t.Logf("balance=%d reserved=%d settled=%d events=%d", got.BalanceMicros, got.ReservedMicros, got.TotalSettledMicros, got.UsageEventCount)
}

func bearer(key string) map[string]string { return map[string]string{"Authorization": "Bearer " + key} }
func paid(t *testing.T, f *fixture, key, body string, want int, contains string) http.Header {
	t.Helper()
	res, err := f.post(t.Context(), body, bearer(key))
	mustM3(t, err)
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	mustM3(t, err)
	if res.StatusCode != want || !strings.Contains(string(data), contains) {
		t.Fatalf("expected %d %q, got %d %s", want, contains, res.StatusCode, data)
	}
	return res.Header
}

func TestM3AuthAndIsolation(t *testing.T) {
	p, _ := memoryPlane(t)
	p.seed(t, "a", ledger.Key{TenantID: "A", BalanceMicros: 100, AllowedModels: []string{"mock-gpt"}})
	p.seed(t, "b", ledger.Key{TenantID: "B", BalanceMicros: 100})
	p.seed(t, "dead", ledger.Key{TenantID: "revoked", Revoked: true})
	f := p.gateway(t)
	for _, tc := range []struct {
		path, header string
		want         int
	}{
		{"/healthz", "", 200}, {"/readyz", "", 200}, {"/v1/models", "", 401}, {"/v1/models", "Basic a", 401}, {"/v1/models", "Bearer dead", 403}, {"/v1/models", "Bearer a", 200},
	} {
		req, err := http.NewRequestWithContext(t.Context(), "GET", f.url+tc.path, nil)
		mustM3(t, err)
		if tc.header != "" {
			req.Header.Set("Authorization", tc.header)
		}
		res, err := f.client.Do(req)
		mustM3(t, err)
		data, err := io.ReadAll(res.Body)
		res.Body.Close()
		mustM3(t, err)
		if res.StatusCode != tc.want || strings.Contains(string(data), "private") {
			t.Fatal(tc.path, res.StatusCode, string(data))
		}
	}
	for _, h := range []map[string]string{nil, {"Authorization": "Basic a"}, bearer("bad")} {
		if r := request(f, t.Context(), paidBody, h); r.status != 401 || !strings.Contains(r.body, "invalid_api_key") {
			t.Fatal(r)
		}
	}
	paid(t, f, "dead", paidBody, 403, "api_key_revoked")
	paid(t, f, "a", strings.Replace(paidBody, "mock-gpt", "private", 1), 403, "model_not_allowed")
	for i, key := range []string{"a", "b", "a", "b"} {
		want := "MISS"
		if i > 1 {
			want = "HIT"
		}
		if got := paid(t, f, key, cachedBody, 200, "hello").Get("X-FluxGate-Cache"); got != want {
			t.Fatal(got)
		}
	}
	if p.calls.Load() != 2 {
		t.Fatal(p.calls.Load())
	}
	mustM3(t, f.gateway.Shutdown(t.Context()))
	for _, id := range []string{"A", "B"} {
		p.balance(t, id, ledger.Balance{BalanceMicros: 95, TotalSettledMicros: 5, UsageEventCount: 2})
	}
	t.Log("401 missing/malformed/unknown, 403 revoked/model, probes exempt, tenant A/B each MISS then HIT")
}

func TestM3RateLimit(t *testing.T) {
	p, r := memoryPlane(t)
	p.seed(t, "a", ledger.Key{TenantID: "rate", BalanceMicros: 100, RPMLimit: 3, TPMLimit: 10})
	f := p.gateway(t)
	six := strings.Replace(paidBody, "tokens\":1", "tokens\":3", 1)
	seven := strings.Replace(paidBody, "tokens\":1", "tokens\":4", 1)
	paid(t, f, "a", six, 200, "hello")
	h := paid(t, f, "a", seven, 429, "rate_limit_exceeded")
	if h.Get("Retry-After") != "6" || h.Get("X-RateLimit-Remaining-Requests") != "2" || h.Get("X-RateLimit-Remaining-Tokens") != "6" {
		t.Fatal(h)
	}
	paid(t, f, "a", six, 200, "hello")
	h = paid(t, f, "a", six, 429, "rate_limit_error")
	if h.Get("X-RateLimit-Remaining-Requests") != "1" || h.Get("X-RateLimit-Remaining-Tokens") != "2" {
		t.Fatal(h)
	}
	r.Close()
	paid(t, f, "a", six, 200, "hello")
	paid(t, f, "a", six, 200, "hello")
	paid(t, f, "a", six, 429, "rate_limit_exceeded")
	if p.calls.Load() != 4 {
		t.Fatal(p.calls.Load())
	}
	t.Log("estimate 6 actual 4, TPM restored to 6, 7 rejected with RPM unchanged at 2 and Retry-After 6s, local fallback allowed two then denied")
}

func TestM3GatewayConcurrency(t *testing.T) {
	p, _ := memoryPlane(t)
	p.seed(t, "a", ledger.Key{TenantID: "limited", BalanceMicros: 50, RPMLimit: 1000, TPMLimit: 1e6})
	f := p.gateway(t)
	start := make(chan struct{})
	results := make(chan reply, 100)
	for range 100 {
		go func() { <-start; results <- request(f, t.Context(), paidBody, bearer("a")) }()
	}
	close(start)
	ok, denied := 0, 0
	for range 100 {
		r := <-results
		switch {
		case r.status == 200:
			ok++
		case r.status == 402 && strings.Contains(r.body, "insufficient_quota") && strings.Contains(r.body, "payment_required"):
			denied++
		default:
			t.Errorf("unexpected reply %+v", r)
		}
	}
	mustM3(t, f.gateway.Shutdown(t.Context()))
	if ok != 10 || denied != 90 || p.calls.Load() != 10 {
		t.Fatal(ok, denied, p.calls.Load())
	}
	p.balance(t, "limited", ledger.Balance{TotalSettledMicros: 50, UsageEventCount: 100})
	t.Log("100 concurrent HTTP requests, 10 paid, 90 HTTP 402, accounting difference 0")
}

func TestM3Drain200(t *testing.T) {
	p, _ := memoryPlane(t)
	p.seed(t, "a", ledger.Key{TenantID: "drain", BalanceMicros: 2000, RPMLimit: 1000, TPMLimit: 1e6})
	f := p.gateway(t)
	for range 200 {
		paid(t, f, "a", paidBody, 200, "hello")
	}
	mustM3(t, f.gateway.Shutdown(t.Context()))
	p.balance(t, "drain", ledger.Balance{BalanceMicros: 1000, TotalSettledMicros: 1000, UsageEventCount: 200})
	t.Log("200 requests, immediate shutdown, three full batches and eight tail events, zero lost")
}

func TestM3GatewayTiered(t *testing.T) {
	p, r := memoryPlane(t)
	p.seed(t, "a", ledger.Key{TenantID: "tiered", BalanceMicros: 100})
	f1, f2 := p.gateway(t), p.gateway(t)
	for i, f := range []*fixture{f1, f2, f2} {
		if i == 2 {
			r.FlushAll()
		}
		want := "HIT"
		if i == 0 {
			want = "MISS"
		}
		if got := paid(t, f, "a", cachedBody, 200, "hello").Get("X-FluxGate-Cache"); got != want {
			t.Fatal(got)
		}
	}
	if p.calls.Load() != 1 {
		t.Fatal(p.calls.Load())
	}
	mustM3(t, f1.gateway.Shutdown(t.Context()))
	mustM3(t, f2.gateway.Shutdown(t.Context()))
	p.balance(t, "tiered", ledger.Balance{BalanceMicros: 95, TotalSettledMicros: 5, UsageEventCount: 3})
	t.Log("gateway 1 MISS, gateway 2 L2 HIT, L2 cleared, gateway 2 L1 HIT, one origin call")
}

func TestM3RefundAndCancellation(t *testing.T) {
	p, _ := memoryPlane(t)
	p.seed(t, "a", ledger.Key{TenantID: "refund", BalanceMicros: 500})
	f := p.gateway(t)
	for _, body := range []string{paidBody, streamBody, cachedBody} {
		h := bearer("a")
		h["X-Mock-Status"] = "500"
		if r := request(f, t.Context(), body, h); r.status != 500 {
			t.Fatal(r)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	h := bearer("a")
	h["X-Mock-Chunk-Delay-Ms"] = "5000"
	resp, err := f.post(ctx, streamBody, h)
	mustM3(t, err)
	cancel()
	resp.Body.Close()
	mustM3(t, f.gateway.Shutdown(t.Context()))
	// The first three failures delivered nothing. Cancellation followed a
	// flushed "hello" frame, so only that request incurs an estimated charge.
	p.balance(t, "refund", ledger.Balance{BalanceMicros: 492, TotalSettledMicros: 8, UsageEventCount: 4})
}

func TestM3CanceledSharedOwner(t *testing.T) {
	p, _ := memoryPlane(t)
	p.seed(t, "a", ledger.Key{TenantID: "shared", BalanceMicros: 100})
	p.cache = cache.New(cache.NewLRU(5, 1<<20, nil), time.Minute)
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	var calls atomic.Int64
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(started)
		}
		select {
		case <-release:
			mockllm.New(mockllm.Config{}).ServeHTTP(w, r)
		case <-r.Context().Done():
			t.Error("provider canceled despite active waiter")
		}
	}))
	t.Cleanup(server.Close)
	p.upstream = server.URL + "/v1"
	f := p.gateway(t)
	var req adapter.ChatRequest
	mustM3(t, json.Unmarshal([]byte(cachedBody), &req))
	key := cache.KeyWithTenant("shared", &req)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	owner, other := make(chan reply, 1), make(chan reply, 1)
	go func() { owner <- request(f, ctx, cachedBody, bearer("a")) }()
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("upstream missing")
	}
	go func() { other <- request(f, t.Context(), cachedBody, bearer("a")) }()
	deadline := time.Now().Add(5 * time.Second)
	await := func(n int) {
		for p.cache.Waiters(key) != n {
			if time.Now().After(deadline) {
				t.Fatalf("expected %d waiters", n)
			}
			time.Sleep(time.Millisecond)
		}
	}
	await(2)
	cancel()
	if r := <-owner; !errors.Is(r.err, context.Canceled) {
		t.Fatal(r)
	}
	await(1)
	unblock()
	if r := <-other; r.status != 200 || r.attempts != "0" || calls.Load() != 1 {
		t.Fatal(r)
	}
	mustM3(t, f.gateway.Shutdown(t.Context()))
	p.balance(t, "shared", ledger.Balance{BalanceMicros: 95, TotalSettledMicros: 5, UsageEventCount: 2})
	t.Log("canceled owner, surviving waiter, one upstream debit and two events")
}

func TestM3MemContract(t *testing.T) {
	p, _ := memoryPlane(t)
	storeContract(t, p.db, p.client)
}

// Same contract through loopback RPC into memory and directly on PostgreSQL.
func storeContract(t *testing.T, db ledger.Provisioner, s ledger.Store) {
	ctx := t.Context()
	id := rand.Text()
	key := ledger.Key{TenantID: id, KeyID: id, BalanceMicros: 100}
	mustM3(t, db.SeedKey(ctx, auth.HashKey(id), key))
	reserve := func(req string, n int64) (ledger.Result, error) { return s.Reserve(ctx, req, id, id, "mock-gpt", n) }
	for i := range 2 {
		r, err := reserve(id, 50)
		mustM3(t, err)
		if !r.Reserved || r.AlreadyExists != (i == 1) || r.RemainingBalanceMicros != 50 {
			t.Fatal(r)
		}
	}
	for range 2 {
		r, err := s.Refund(ctx, id, "cancel")
		mustM3(t, err)
		if !r.Refunded || r.RefundedMicros != 50 {
			t.Fatal(r)
		}
	}
	r, err := s.Settle(ctx, id, 50, 3, 1)
	mustM3(t, err)
	if r.Settled {
		t.Fatal(r)
	}
	var ok, denied atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range 100 {
		wg.Go(func() {
			<-start
			req := fmt.Sprintf("%s-%d", id, i)
			r, err := reserve(req, 10)
			if errors.Is(err, ledger.ErrInsufficientQuota) {
				denied.Add(1)
				return
			}
			if err != nil || !r.Reserved {
				t.Error(r, err)
				return
			}
			ok.Add(1)
			for range 2 {
				r, err = s.Settle(ctx, req, 10, 3, 1)
				if err != nil || !r.Settled {
					t.Error(r, err)
				}
			}
			if r, err = s.Refund(ctx, req, "late"); err != nil || r.Refunded {
				t.Error(r, err)
			}
		})
	}
	close(start)
	wg.Wait()
	if ok.Load() != 10 || denied.Load() != 90 {
		t.Fatal(ok.Load(), denied.Load())
	}
	events := []*ledger.UsageEvent{{RequestId: id, TenantId: id, KeyId: id}, {RequestId: id + "-batch", TenantId: id, KeyId: id}}
	for _, want := range []int64{2, 0} {
		n, err := s.IngestUsageBatch(ctx, events)
		mustM3(t, err)
		if n != want {
			t.Fatal(n)
		}
	}
	b, err := s.GetTenantBalance(ctx, id)
	mustM3(t, err)
	if b != (ledger.Balance{TotalSettledMicros: 100, UsageEventCount: 2}) {
		t.Fatal(b)
	}
	t.Log("100 concurrent reservations: 10 paid, 90 insufficient, balance=0 reserved=0 settled=100 difference=0; idempotent reserve/settle/refund and batches (2 then 0 inserts)")
}
