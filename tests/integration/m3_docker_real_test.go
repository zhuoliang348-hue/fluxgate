package integration

import (
	"crypto/rand"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/cache"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/ratelimit"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

func realPG(t *testing.T) *pgxpool.Pool {
	t.Helper()
	dsn := os.Getenv("FLUXGATE_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("set FLUXGATE_TEST_PG_DSN to run PostgreSQL tests")
	}
	db, err := pgxpool.New(t.Context(), dsn)
	mustM3(t, err)
	t.Cleanup(db.Close)
	var version string
	mustM3(t, db.QueryRow(t.Context(), "SHOW server_version").Scan(&version))
	if !strings.HasPrefix(version, "16.") {
		t.Fatal(version)
	}
	for range 2 {
		mustM3(t, ledger.Migrate(t.Context(), db))
	}
	t.Log("PostgreSQL", version, "Migrate twice OK")
	return db
}

func realRedis(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("FLUXGATE_TEST_REDIS_ADDR")
	if addr == "" {
		t.Skip("set FLUXGATE_TEST_REDIS_ADDR to run Redis tests")
	}
	db := redis.NewClient(&redis.Options{Addr: addr, MaxRetries: -1})
	t.Cleanup(func() { mustM3(t, db.Close()) })
	info, err := db.Info(t.Context(), "server").Result()
	mustM3(t, err)
	if !strings.Contains(info, "redis_version:7.") {
		t.Fatal("Redis 7 required")
	}
	for line := range strings.SplitSeq(info, "\r\n") {
		if strings.HasPrefix(line, "redis_version:") {
			t.Log(line)
		}
	}
	return db
}

func TestM3DockerPostgres(t *testing.T) {
	m3Leaks(t)
	db := realPG(t)
	s := ledger.NewPGStore(db)
	storeContract(t, s, s)
	ctx := t.Context()
	id := rand.Text()
	key := ledger.Key{TenantID: id, KeyID: id, BalanceMicros: 15}
	p := plane{db: s}
	p.seed(t, id, key)
	_, err := s.Reserve(ctx, id, id, id, "m", 10)
	mustM3(t, err)
	r, err := s.Settle(ctx, id, 25, 3, 2)
	mustM3(t, err)
	if !r.Settled || r.ExtraChargedMicros != 5 || r.RemainingBalanceMicros != 0 {
		t.Fatal(r)
	}
	var actual int64
	mustM3(t, db.QueryRow(ctx, "SELECT actual_micros FROM ledger_reservations WHERE request_id=$1", id).Scan(&actual))
	if actual != 25 {
		t.Fatal(actual)
	}
	if _, err = db.Exec(ctx, "UPDATE tenants SET balance_micros=-1 WHERE tenant_id=$1", id); err == nil {
		t.Fatal("negative balance accepted")
	}
	if _, err = db.Exec(ctx, "UPDATE tenants SET reserved_micros=-1 WHERE tenant_id=$1", id); err == nil {
		t.Fatal("negative reserve accepted")
	}
	t.Log("estimate=10 metered=25 collectible=15 extra=5 balance=0, both negative CHECKs rejected")
}

func TestM3DockerRedis(t *testing.T) {
	m3Leaks(t)
	db := realRedis(t)
	ctx := t.Context()
	id := rand.Text()
	l := ratelimit.New(db, ratelimit.FailClosed, time.Second, func() time.Time { return time.Unix(1000, 0) })
	d := l.Consume(ctx, id, 2, 10, 8)
	if !d.Allowed || d.RemainingRequests != 1 || d.RemainingTokens != 2 {
		t.Fatal(d)
	}
	rejected := l.Consume(ctx, id, 2, 10, 6)
	if rejected.Reason != "tpm" || rejected.RetryAfterMS != 24000 || rejected.RemainingRequests != 1 || rejected.RemainingTokens != 2 {
		t.Fatal(rejected)
	}
	mustM3(t, l.Reconcile(ctx, d, 4))
	d = l.Consume(ctx, id, 2, 10, 6)
	if !d.Allowed || d.RemainingTokens != 0 || d.RemainingRequests != 0 {
		t.Fatal(d)
	}
	mustM3(t, l.Reconcile(ctx, d, 3))
	if v := l.Consume(ctx, id, 2, 10, 1); v.Reason != "rpm" || v.RemainingTokens != 3 {
		t.Fatal(v)
	}
	realClock := ratelimit.New(db, ratelimit.FailClosed, time.Second, nil)
	d = realClock.Consume(ctx, rand.Text(), 60, 100, 20)
	if !d.Allowed {
		t.Fatal(d)
	}
	mustM3(t, realClock.Reconcile(ctx, d, 25))
	t.Log("Lua TPM rejection: remaining RPM=1 TPM=2 retry=24000ms, reconcile +4, second consume accepted, RPM rejection left TPM=3, Redis TIME OK")
	db2 := realRedis(t)
	l1 := cache.NewLRU(5, 1024, nil)
	a := cache.NewTieredStoreWithTimeout(cache.NewLRU(5, 1024, nil), cache.NewRedisStore(db), time.Minute, time.Second)
	b := cache.NewTieredStoreWithTimeout(l1, cache.NewRedisStore(db2), time.Minute, time.Second)
	mustM3(t, a.Set(ctx, id, []byte("shared"), time.Minute))
	data, ok, err := b.Get(ctx, id)
	mustM3(t, err)
	if !ok || string(data) != "shared" || l1.Stats().Entries != 1 {
		t.Fatal(data, ok)
	}
	mustM3(t, a.Delete(ctx, id))
	if _, ok, err := b.Get(ctx, id); !ok || err != nil {
		t.Fatal("L1 not filled", err)
	}
	t.Log("independent Redis clients, L2 HIT, backfilled L1 survives L2 deletion")
}

func TestM3DockerGateway(t *testing.T) {
	m3Leaks(t)
	if os.Getenv("FLUXGATE_TEST_REDIS_ADDR") == "" || os.Getenv("FLUXGATE_TEST_PG_DSN") == "" {
		t.Skip("set both Docker test variables")
	}
	db := realPG(t)
	redisDB := realRedis(t)
	p := newPlane(t, ledger.NewPGStore(db), redisDB.Options().Addr)
	id := rand.Text()
	p.seed(t, id, ledger.Key{TenantID: id, KeyID: id, BalanceMicros: 10000, RPMLimit: 500, TPMLimit: 100000})
	f1, f2 := p.gateway(t), p.gateway(t)
	ctx := t.Context()
	if paid(t, f1, id, cachedBody, 200, "hello").Get("X-FluxGate-Cache") != "MISS" {
		t.Fatal("expected MISS")
	}
	if paid(t, f2, id, cachedBody, 200, "hello").Get("X-FluxGate-Cache") != "HIT" {
		t.Fatal("expected cross-gateway HIT")
	}
	if r := request(f1, ctx, streamBody, bearer(id)); r.status != 200 || strings.Count(r.body, `"delta"`) != 2 || !strings.Contains(r.body, "[DONE]") {
		t.Fatal(r)
	}
	h := bearer(id)
	h["X-Mock-Status"] = "500"
	if r := request(f1, ctx, paidBody, h); r.status != 500 {
		t.Fatal(r)
	}
	for range 196 {
		paid(t, f1, id, paidBody, 200, "hello")
	}
	mustM3(t, f1.gateway.Shutdown(ctx))
	mustM3(t, f2.gateway.Shutdown(ctx))
	if p.calls.Load() != 199 {
		t.Fatal(p.calls.Load())
	}
	p.balance(t, id, ledger.Balance{BalanceMicros: 9008, TotalSettledMicros: 992, UsageEventCount: 200})
	var sum, hits, streams, failed int64
	mustM3(t, db.QueryRow(ctx, `SELECT sum(cost_micros),count(*) FILTER(WHERE cache_status='HIT' AND cost_micros=0 AND attempts=0),
 count(*) FILTER(WHERE stream AND prompt_tokens=3 AND completion_tokens=2 AND total_tokens=5 AND cost_micros=7),
 count(*) FILTER(WHERE status_code=500 AND error_code='mock_500' AND cost_micros=0)
 FROM usage_events WHERE tenant_id=$1`, id).Scan(&sum, &hits, &streams, &failed))
	if sum != 992 || hits != 1 || streams != 1 || failed != 1 {
		t.Fatal(sum, hits, streams, failed)
	}
	var settled, refunded, pending int64
	mustM3(t, db.QueryRow(ctx, `SELECT count(*) FILTER(WHERE state='SETTLED'), count(*) FILTER(WHERE state='REFUNDED'),
 count(*) FILTER(WHERE state='RESERVED') FROM ledger_reservations WHERE tenant_id=$1`, id).Scan(&settled, &refunded, &pending))
	if settled != 198 || refunded != 1 || pending != 0 {
		t.Fatal(settled, refunded, pending)
	}
	rpm, err := redisDB.HGet(ctx, "fluxgate:limit:"+id, "r").Int64()
	mustM3(t, err)
	if rpm != 300*60000 {
		t.Fatal(rpm)
	}
	t.Log("two Gateways -> gRPC -> PGStore + Redis: 200 requests, 199 upstream, 198 SETTLED, 1 REFUNDED, 0 RESERVED, 1 free L2 HIT, SSE 3+2 tokens, 200 events after shutdown, cost sum=992 difference=0")
}
