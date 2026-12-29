package integration

import (
	"context"
	"crypto/rand"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/fluxgate/fluxgate/internal/auth"
	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/observability"
	"github.com/fluxgate/fluxgate/internal/proxy"
	"github.com/fluxgate/fluxgate/internal/queue"
	"github.com/fluxgate/fluxgate/internal/ratelimit"
	"github.com/fluxgate/fluxgate/internal/router"
	"github.com/fluxgate/fluxgate/internal/worker"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

// Keep global expiry scans and worker repairs off all pre-existing tables.
func m6PG(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("FLUXGATE_TEST_PG_DSN")
	if dsn == "" {
		dsn = os.Getenv("FLUXGATE_PG_DSN")
	}
	if dsn == "" {
		t.Skip("set FLUXGATE_TEST_PG_DSN or FLUXGATE_PG_DSN for PostgreSQL 16")
	}
	ctx := t.Context()
	admin, err := pgxpool.New(ctx, dsn)
	mustM3(t, err)
	t.Cleanup(admin.Close)
	var version string
	mustM3(t, admin.QueryRow(ctx, "SHOW server_version").Scan(&version))
	if !strings.HasPrefix(version, "16.") {
		t.Fatal(version)
	}
	schema := "m6_" + strings.ToLower(rand.Text())
	quoted := pgx.Identifier{schema}.Sanitize()
	_, err = admin.Exec(ctx, "CREATE SCHEMA "+quoted)
	mustM3(t, err)
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err := admin.Exec(ctx, "DROP SCHEMA "+quoted+" CASCADE")
		if err != nil {
			t.Error(err)
		}
	})
	cfg := admin.Config()
	cfg.ConnConfig.RuntimeParams["search_path"] = schema
	cfg.MaxConns = max(6, cfg.MaxConns)
	db, err := pgxpool.NewWithConfig(ctx, cfg)
	mustM3(t, err)
	t.Cleanup(db.Close)
	for range 2 {
		mustM3(t, ledger.Migrate(ctx, db))
	}
	return db
}

func TestM6DockerReaper(t *testing.T) {
	m3Leaks(t)
	db := m6PG(t)
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	s := ledger.NewPGStore(db)
	mustM3(t, s.SeedKey(ctx, auth.HashKey("test"), ledger.Key{TenantID: "t", KeyID: "k", BalanceMicros: 100}))
	for _, id := range []string{"orphan", "paid", "racing"} {
		_, err := s.ReserveWithTTL(ctx, id, "t", "k", "m", 25, time.Minute)
		mustM3(t, err)
	}
	_, err := s.Settle(ctx, "paid", 5, 1, 2)
	mustM3(t, err)
	_, err = db.Exec(ctx, `UPDATE ledger_reservations SET expires_at=now()-interval '1 hour'`)
	mustM3(t, err)

	// Hold only the tenant while Settle takes the receipt lock. Observe the
	// resulting wait chain before releasing it, avoiding timing-dependent sleeps.
	hold, err := db.Begin(ctx)
	mustM3(t, err)
	defer hold.Rollback(context.Background())
	var pid int32
	mustM3(t, hold.QueryRow(ctx, "SELECT pg_backend_pid() FROM tenants WHERE tenant_id='t' FOR UPDATE").Scan(&pid))
	settled := make(chan error, 1)
	go func() { _, err := s.Settle(ctx, "racing", 7, 1, 3); settled <- err }()
	waitBlocked := func(blocker int32) int32 {
		var waiter int32
		waitM4(t, "row lock waiter", func() bool {
			err := db.QueryRow(ctx, `SELECT pid FROM pg_stat_activity WHERE $1::int=ANY(pg_blocking_pids(pid)) LIMIT 1`, blocker).Scan(&waiter)
			if err == pgx.ErrNoRows {
				return false
			}
			mustM3(t, err)
			return true
		})
		return waiter
	}
	settlingPID := waitBlocked(pid)
	// Make the concurrent receipt the first candidate.
	_, err = db.Exec(ctx, `UPDATE ledger_reservations SET expires_at=now()-interval '30 minutes' WHERE request_id='orphan'`)
	mustM3(t, err)
	type result struct {
		n   int64
		err error
	}
	expired := make(chan result, 1)
	go func() { n, err := s.ExpireReservations(ctx, time.Now(), 10); expired <- result{n, err} }()
	waitBlocked(settlingPID)
	mustM3(t, hold.Commit(ctx))
	mustM3(t, <-settled)
	got := <-expired
	if got.err != nil || got.n != 1 {
		t.Fatal(got.n, got.err)
	}
	if n, err := s.ExpireReservations(ctx, time.Now(), 10); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	var paid, refunded int
	mustM3(t, db.QueryRow(ctx, `SELECT count(*) FILTER (WHERE state='SETTLED'),count(*) FILTER (WHERE state='REFUNDED' AND reason='reservation_expired' AND request_id='orphan') FROM ledger_reservations`).Scan(&paid, &refunded))
	b, err := s.GetTenantBalance(ctx, "t")
	if err != nil || paid != 2 || refunded != 1 || b != (ledger.Balance{BalanceMicros: 88, TotalSettledMicros: 12}) {
		t.Fatal(paid, refunded, b, err)
	}
	t.Log("one expired, two settled, balance=88 settled=12 difference=0")
}

func TestM6DockerSSEDisconnect(t *testing.T) {
	m3Leaks(t)
	db := m6PG(t)
	disconnectM6(t, ledger.NewPGStore(db))
	var estimated, refunded int
	mustM3(t, db.QueryRow(t.Context(), `SELECT count(*) FILTER (WHERE cost_micros=8 AND completion_tokens=2 AND state='SETTLED'),count(*) FILTER (WHERE cost_micros=0 AND state='REFUNDED') FROM usage_events JOIN ledger_reservations USING(request_id,completion_tokens)`).Scan(&estimated, &refunded))
	if estimated != 1 || refunded != 1 {
		t.Fatal(estimated, refunded)
	}
}

func TestM6DockerBatchLimits(t *testing.T) {
	m4Leaks(t)
	db := m6PG(t)
	if os.Getenv("FLUXGATE_TEST_REDIS_ADDR") == "" {
		t.Setenv("FLUXGATE_TEST_REDIS_ADDR", os.Getenv("FLUXGATE_REDIS_ADDR"))
	}
	r := realRedis(t)
	for _, mode := range []string{"rpm", "tpm"} {
		t.Run(mode, func(t *testing.T) { m6BatchLimits(t, mode, batch.NewPGStore(db), ledger.NewPGStore(db), r) })
	}
}

func TestM6BatchLimits(t *testing.T) {
	m4Leaks(t)
	db := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { db.Close() })
	for _, mode := range []string{"rpm", "tpm"} {
		t.Run(mode, func(t *testing.T) { m6BatchLimits(t, mode, batch.NewMemStore(), ledger.NewMemStore(), db) })
	}
}

func m6BatchLimits(t *testing.T, mode string, store batch.Store, account ledger.Provisioner, db *redis.Client) {
	ctx := t.Context()
	id := rand.Text()
	k := ledger.Key{TenantID: id, KeyID: id, BalanceMicros: 100}
	if mode == "rpm" {
		k.RPMLimit = 2
	} else {
		k.TPMLimit = 10
	}
	mustM3(t, account.SeedKey(ctx, auth.HashKey(id), k))
	var now, calls atomic.Int64
	now.Store(time.Now().UnixMilli())
	clock := func() time.Time { return time.UnixMilli(now.Load()) }
	q := queue.New(db, queue.Options{Clock: clock, Prefix: "m6:" + id + ":"})
	mock := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		io.WriteString(w, okM4)
	}))
	t.Cleanup(mock.Close)
	cfg, err := config.Load("../../configs/gateway.example.yaml")
	mustM3(t, err)
	cfg.Auth.Enabled = true
	cfg.Batch.Enabled = true
	cfg.Batch.MaxActiveItemsPerTenant = 2
	cfg.Worker.Concurrency = 1
	cfg.Worker.PromoteInterval = 10 * time.Millisecond
	cfg.Upstreams = cfg.Upstreams[:1]
	cfg.Upstreams[0].BaseURL = mock.URL
	routes, clients := router.Configured(cfg, nil)
	for _, c := range clients {
		t.Cleanup(c.CloseIdleConnections)
	}
	srv := gatewayM4(t, cfg, proxy.Options{Store: account, BatchStore: store, Queue: q})
	var b batch.Batch
	body := `{"max_retries":1,"items":[` + paidBody + "," + paidBody + "]}"
	apiM4(t, srv, "POST", "", id, "same", body, 202, &b)
	apiM4(t, srv, "POST", "", id, "same", body, 202, nil)
	apiM4(t, srv, "POST", "", id, "", body, 429, nil)
	if n, err := store.CountActiveItems(ctx, id); err != nil || n != 2 {
		t.Fatal(n, err)
	}
	metrics := observability.NewRegistry(nil, nil, q)
	f := &batchFixture{Runner: &worker.Runner{ID: "worker", Store: store, Ledger: account, Router: routes, Config: cfg, Queue: q, Metrics: metrics, Limiter: ratelimit.New(db, ratelimit.FailClosed, time.Second, clock)}}
	stop, done := f.start(t)
	waitM4(t, "limiter deferral", func() bool {
		task, err := q.InspectTask(ctx, b.Task(1).ID)
		return err == nil && task.State == "delayed" && task.Attempt == 0 && task.LastError == "rate_limited:"+mode
	})
	bal, err := account.GetTenantBalance(ctx, id)
	if err != nil || bal.ReservedMicros != 0 || bal.TotalSettledMicros != 7 || calls.Load() != 1 {
		t.Fatal(bal, err, calls.Load())
	}
	now.Add(61000)
	waitM4(t, "completion after promotion", func() bool {
		task, err := q.InspectTask(ctx, b.Task(1).ID)
		return err == nil && task.State == "completed" && task.Attempt == 1
	})
	stop()
	<-done
	if n, err := store.CountActiveItems(ctx, id); err != nil || n != 0 {
		t.Fatal(n, err)
	}
	if b, err := store.Get(ctx, b.ID); err != nil || b.Status != batch.Completed || b.Completed != 2 || b.Failed != 0 {
		t.Fatal(b, err)
	}
	if stats, err := q.Stats(ctx); err != nil || stats != (queue.Stats{}) {
		t.Fatal(stats, err)
	}
	bal, err = account.GetTenantBalance(ctx, id)
	if err != nil || bal != (ledger.Balance{BalanceMicros: 86, TotalSettledMicros: 14, UsageEventCount: 2}) || calls.Load() != 2 {
		t.Fatal(bal, err, calls.Load())
	}
	t.Log(mode, "deferred attempt=0, completed=2, DLQ=0, difference=0")
}
