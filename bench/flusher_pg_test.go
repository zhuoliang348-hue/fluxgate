package bench

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/auth"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Each single-event SendBatch executes exactly one INSERT in an implicit
// transaction. Both arms use identical SQL, schema, driver and conflict policy.
func TestFlusherPGAB(t *testing.T) {
	dsn := os.Getenv("FLUXGATE_TEST_PG_DSN")
	if dsn == "" {
		t.Skip("requires a dedicated PostgreSQL 16 test database")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	db, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var version string
	if err = db.QueryRow(ctx, "SHOW server_version").Scan(&version); err != nil || !strings.HasPrefix(version, "16.") {
		t.Fatal("requires PostgreSQL 16", version, err)
	}
	if err = ledger.Migrate(ctx, db); err != nil {
		t.Fatal(err)
	}
	t.Log("PostgreSQL", version)
	store := ledger.NewPGStore(db)
	const n = 500
	for _, arm := range []string{"Before", "After"} {
		t.Run(arm, func(t *testing.T) {
			id := rand.Text()
			if err := store.SeedKey(ctx, auth.HashKey(id), ledger.Key{TenantID: id, KeyID: id}); err != nil {
				t.Fatal(err)
			}
			events := make([]*ledger.UsageEvent, n)
			for i := range events {
				events[i] = &ledger.UsageEvent{RequestId: fmt.Sprintf("%s-%d", id, i), TenantId: id, KeyId: id, Model: "mock-gpt", Upstream: "local-mock", StatusCode: 200, Attempts: 1, CacheStatus: "BYPASS", PromptTokens: 3, CompletionTokens: 1, TotalTokens: 4, CostMicros: 5, CreatedAtUnixMs: time.Now().UnixMilli()}
			}
			latency := make([]time.Duration, n)
			var f *ledger.Flusher
			if arm == "After" {
				f = ledger.NewFlusher(store, ledger.FlushConfig{QueueSize: 4096, BatchSize: 64, FlushInterval: 500 * time.Millisecond})
				defer f.Shutdown(context.Background())
			}
			start := sampleNow()
			for i, e := range events {
				begin := sampleNow()
				if f == nil {
					if inserted, err := store.IngestUsageBatch(ctx, events[i:i+1]); err != nil || inserted != 1 {
						t.Fatal(inserted, err)
					}
				} else if err := f.Enqueue(ctx, e); err != nil {
					t.Fatal(err)
				}
				latency[i] = sampleNow() - begin
			}
			if f != nil {
				if err := f.Shutdown(ctx); err != nil {
					t.Fatal(err)
				}
			}
			elapsed := sampleNow() - start
			b, err := store.GetTenantBalance(ctx, id)
			if err != nil || b.UsageEventCount != n {
				t.Fatal(b, err)
			}
			slices.Sort(latency)
			t.Logf("%s rows=%d elapsed=%s throughput=%.3f events/s client_p99=%s", arm, b.UsageEventCount, elapsed, n/elapsed.Seconds(), percentile(latency, 99))
		})
	}
}
