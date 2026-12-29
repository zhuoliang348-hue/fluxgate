package worker

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/circuitbreaker"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/observability"
	"github.com/fluxgate/fluxgate/internal/ratelimit"
	"github.com/fluxgate/fluxgate/internal/router"
)

type recordingStore struct {
	ledger.Store
	reserves, policies int
	ttl                time.Duration
}

func (s *recordingStore) GetKeyPolicy(ctx context.Context, id string) (ledger.Key, error) {
	s.policies++
	return s.Store.GetKeyPolicy(ctx, id)
}
func (s *recordingStore) ReserveWithTTL(ctx context.Context, id, tenant, key, model string, estimate int64, ttl time.Duration) (ledger.Result, error) {
	s.reserves++
	s.ttl = ttl
	return s.Store.ReserveWithTTL(ctx, id, tenant, key, model, estimate, ttl)
}

func TestM6WorkerAdmission(t *testing.T) {
	for _, mode := range []string{"rpm", "tpm", "upstream", "revoked", "model"} {
		t.Run(mode, func(t *testing.T) {
			ctx := t.Context()
			f := setup(t)
			f.Limiter = ratelimit.New(nil, ratelimit.LocalFallback, time.Second, func() time.Time { return time.UnixMilli(f.now.Load()) })
			f.Metrics = observability.NewRegistry(nil, nil, nil)
			db := f.Ledger.(*ledger.MemStore)
			spy := &recordingStore{Store: db}
			f.Ledger = spy
			k := ledger.Key{TenantID: "tenant", KeyID: "key"}
			switch mode {
			case "rpm":
				k.RPMLimit = 2
			case "tpm":
				k.TPMLimit = 22
			case "upstream":
				f.Router = router.New(f.Config.Routing, []*router.Upstream{{Config: config.UpstreamConfig{Name: "p", Weight: 1, Models: []string{"m"}, RPMLimit: 1}, Provider: f.p, Breaker: circuitbreaker.New(f.Config.CircuitBreaker, nil)}})
			case "revoked":
				k.Revoked = true
			case "model":
				k.AllowedModels = []string{"other"}
			}
			if err := db.SeedKey(ctx, strings.Repeat("a", 64), k); err != nil {
				t.Fatal(err)
			}
			run := func() batch.Batch {
				b := f.create(request, 1)
				f.enqueue(b)
				f.run()
				return b
			}
			first := run()
			if mode == "revoked" || mode == "model" {
				i, err := f.Store.Item(ctx, first.ID, 0)
				if err != nil || i.StatusCode != 403 || i.Status != batch.Failed || f.p.calls.Load() != 0 || spy.reserves != 0 || mode == "revoked" && i.ErrorCode != "api_key_revoked" {
					t.Fatal(i, err)
				}
				return
			}
			b := run()
			task, err := f.Queue.InspectTask(ctx, b.Task(0).ID)
			if err != nil || task.State != "delayed" || task.Attempt != 0 || !strings.HasPrefix(task.LastError, "rate_limited:") || spy.reserves != 1 || spy.ttl != 15*time.Minute || spy.policies != 1 || f.p.calls.Load() != 1 {
				t.Fatal(task, err, spy)
			}
			w := httptest.NewRecorder()
			f.Metrics.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
			if !strings.Contains(w.Body.String(), "fluxgate_worker_ratelimit_deferrals_total 1") {
				t.Fatal(w.Body)
			}
			if !f.Limiter.Consume(ctx, "key", 1, 11, 11).Allowed {
				t.Fatal("batch exhausted synchronous quota")
			}
			if mode == "tpm" && !f.Limiter.Consume(ctx, "batch:key", 0, 11, 7).Allowed {
				t.Fatal("missing reconciliation")
			}
			f.now.Add(61000)
			if n, err := f.Queue.Promote(ctx, 1); err != nil || n != 1 {
				t.Fatal(n, err)
			}
			f.run()
			if item, err := f.Store.Item(ctx, b.ID, 0); err != nil || item.Status != batch.Completed || item.Attempts != 1 {
				t.Fatal(item, err)
			}
			if stats, err := f.Queue.Stats(ctx); err != nil || stats.DLQ != 0 {
				t.Fatal(stats, err)
			}
			if bal, err := db.GetTenantBalance(ctx, "tenant"); err != nil || bal.BalanceMicros != 9986 || bal.TotalSettledMicros != 14 || bal.ReservedMicros != 0 {
				t.Fatal(bal, err)
			}
		})
	}
}
