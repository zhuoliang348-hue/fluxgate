package proxy

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/auth"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/mockllm"
	"github.com/fluxgate/fluxgate/internal/observability"
	"go.uber.org/goleak"
)

type loseReply struct {
	ledger.Store
	attempts    atomic.Int64
	reserveLost bool
}

func (s *loseReply) ReserveWithTTL(ctx context.Context, id, tenant, key, model string, estimate int64, ttl time.Duration) (ledger.Result, error) {
	r, err := s.Store.ReserveWithTTL(ctx, id, tenant, key, model, estimate, ttl)
	if s.reserveLost {
		return ledger.Result{}, context.DeadlineExceeded
	}
	return r, err
}

func (s *loseReply) Settle(ctx context.Context, id string, actual, prompt, completion int64) (ledger.Result, error) {
	r, err := s.Store.Settle(ctx, id, actual, prompt, completion)
	if s.attempts.Add(1) <= 2 {
		return ledger.Result{}, context.DeadlineExceeded
	}
	return r, err
}

func TestAccountingAmbiguousRPC(t *testing.T) {
	defer goleak.VerifyNone(t)
	cfg := testConfig(t)
	cfg.Auth.Enabled = true
	cfg.Pricing.DefaultMaxTokens = 8
	mock := mockllm.New(mockllm.Config{ChunkCount: 2})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		r.Body = io.NopCloser(bytes.NewReader(body))
		if bytes.Contains(body, []byte(`"stream":true`)) && !bytes.Contains(body, []byte(`"include_usage":true`)) {
			t.Error("missing usage request")
		}
		mock.ServeHTTP(w, r)
	}))
	defer upstream.Close()
	cfg.Upstreams[0].BaseURL = upstream.URL + "/v1"
	db := ledger.NewMemStore()
	raw := "secret-for-logging-test"
	if err := db.SeedKey(t.Context(), auth.HashKey(raw), ledger.Key{TenantID: "test", KeyID: "key", BalanceMicros: 100}); err != nil {
		t.Fatal(err)
	}
	var logs bytes.Buffer
	client := &loseReply{Store: db}
	s, err := NewServerWithOptions(cfg, observability.NewLogger(&logs, cfg.Logging), Options{Store: client})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(context.Background())
	h := map[string]string{"Authorization": "Bearer " + raw, "X-Request-ID": "same-trace"}
	a := call(s, "POST", chatPath, normalRequest, h)
	if a.Code != 200 {
		t.Fatal(a.Body)
	}
	client.reserveLost = true
	b := call(s, "POST", chatPath, normalRequest, h)
	if b.Code != 503 || a.Header().Get("X-FluxGate-Usage-ID") == b.Header().Get("X-FluxGate-Usage-ID") {
		t.Fatal(b.Code, b.Header())
	}
	client.reserveLost = false
	if r := call(s, "POST", chatPath, streamRequest, h); r.Code != 200 {
		t.Fatal(r.Body)
	}
	if err = s.Shutdown(t.Context()); err != nil {
		t.Fatal(err)
	}
	bal, err := db.GetTenantBalance(t.Context(), "test")
	if err != nil || bal != (ledger.Balance{BalanceMicros: 88, TotalSettledMicros: 12, UsageEventCount: 3}) || client.attempts.Load() != 4 {
		t.Fatal(bal, err, client.attempts.Load())
	}
	if logs.Len() == 0 || strings.Contains(logs.String(), raw) || !strings.Contains(logs.String(), `"tenant_id":"test"`) || !strings.Contains(logs.String(), `"cost_micros":`) {
		t.Fatal("access log redaction or fields")
	}
}

func TestAccountingPersistentFailure(t *testing.T) {
	defer goleak.VerifyNone(t)
	f := ledger.NewFlusher(ledger.NewMemStore(), ledger.DefaultFlushConfig())
	err := f.EnqueuePending(t.Context(), &ledger.UsageEvent{RequestId: "failed", TenantId: "t"}, func(context.Context, *ledger.UsageEvent) error { return context.DeadlineExceeded })
	if err != nil {
		t.Fatal(err)
	}
	if err := f.Shutdown(t.Context()); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
}
