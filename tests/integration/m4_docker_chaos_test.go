package integration

import (
	"bytes"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/proxy"
	"github.com/fluxgate/fluxgate/internal/queue"
	"github.com/redis/go-redis/v9"
	"go.yaml.in/yaml/v3"
)

func TestM4DockerChaos(t *testing.T) {
	m4Leaks(t)
	addr, dsn := os.Getenv("FLUXGATE_TEST_REDIS_ADDR"), os.Getenv("FLUXGATE_TEST_PG_DSN")
	if addr == "" || dsn == "" {
		t.Skip("set FLUXGATE_TEST_REDIS_ADDR and FLUXGATE_TEST_PG_DSN for OS process chaos")
	}
	dir := t.TempDir()
	binary := filepath.Join(dir, "worker.exe")
	build := exec.CommandContext(t.Context(), "go", "build", "-o", binary, "./cmd/worker")
	build.Dir = "../.."
	if data, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build worker: %v %s", err, data)
	}
	t.Log("go build -o <t.TempDir>/worker.exe ./cmd/worker succeeded")
	ctx := t.Context()
	db, rd := realPG(t), realRedis(t)
	store := batch.NewPGStore(db)
	q := queue.New(rd, queue.Options{})
	plane := newPlane(t, ledger.NewPGStore(db), addr)
	tenant, key := rand.Text(), rand.Text()
	const initial int64 = 100000
	plane.seed(t, key, ledger.Key{TenantID: tenant, KeyID: tenant, BalanceMicros: initial, AllowedModels: []string{"mock-gpt"}})

	var normal, blocked, failures atomic.Int32
	started, release := make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			t.Error(err)
			return
		}
		switch {
		case bytes.Contains(data, []byte("block-me")):
			if blocked.Add(1) == 1 {
				close(started)
				<-release
			}
		case bytes.Contains(data, []byte("fail-me")):
			failures.Add(1)
			w.WriteHeader(500)
			io.WriteString(w, `{"error":{"code":"chaos_500","message":"persistent failure"}}`)
			return
		default:
			normal.Add(1)
		}
		io.WriteString(w, okM4)
	}))
	t.Cleanup(upstream.Close)
	t.Cleanup(unblock)
	cfg, err := config.Load("../../configs/gateway.example.yaml")
	mustM3(t, err)
	cfg.Auth.Enabled, cfg.Batch.Enabled = true, true
	cfg.Redis.Addr, cfg.Redis.Timeout = addr, 2*time.Second
	cfg.Control.Addr = plane.addr
	cfg.Upstreams = cfg.Upstreams[:1]
	cfg.Upstreams[0].BaseURL = upstream.URL + "/v1"
	cfg.Worker.BackoffBase = 50 * time.Millisecond
	cfg.Worker.BackoffMax = 200 * time.Millisecond
	cfg.Worker.ShutdownTimeout = 2 * time.Second
	data, err := yaml.Marshal(cfg)
	mustM3(t, err)
	path := filepath.Join(dir, "gateway.yaml")
	mustM3(t, os.WriteFile(path, data, 0600))
	gateway := gatewayM4(t, cfg, proxy.Options{BatchStore: store})

	// Wait is always paired with Start, including assertion-failure paths.
	start := func(id string) func() {
		cmd := exec.Command(binary, "-config", path, "-worker-id", id, "-pg-dsn", dsn, "-redis-addr", addr,
			"-control-addr", plane.addr, "-concurrency", "1", "-lease-ttl", "750ms", "-promote-interval", "20ms", "-reclaim-interval", "80ms")
		var logs bytes.Buffer
		cmd.Stdout, cmd.Stderr = &logs, &logs
		mustM3(t, cmd.Start())
		t.Logf("%s started pid=%d lease=750ms", id, cmd.Process.Pid)
		kill := sync.OnceFunc(func() {
			killErr := cmd.Process.Kill()
			waitErr := cmd.Wait()
			t.Logf("%s output: %s", id, strings.TrimSpace(logs.String()))
			var exit *exec.ExitError
			if killErr != nil || !errors.As(waitErr, &exit) || cmd.ProcessState == nil {
				t.Errorf("%s kill=%v wait=%v state=%v", id, killErr, waitErr, cmd.ProcessState)
			} else {
				t.Logf("%s Process.Kill() and Wait() confirmed pid=%d %s", id, cmd.Process.Pid, cmd.ProcessState)
			}
		})
		t.Cleanup(kill)
		return kill
	}
	killFirst := start("worker-1")
	var b batch.Batch
	body := fmt.Sprintf(`{"items":[%s,%s,%s]}`, paidBody, strings.Replace(paidBody, "hi", "block-me", 1), strings.Replace(paidBody, "hi", "fail-me", 1))
	apiM4(t, gateway, "POST", "", key, "chaos", body, 202, &b)
	select {
	case <-started:
	case <-time.After(12 * time.Second):
		t.Fatal("worker-1 never entered blocking upstream")
	}
	id := batch.RequestID(b.ID, 1)
	first, err := q.InspectTask(ctx, id)
	mustM3(t, err)
	var state string
	var held int64
	mustM3(t, db.QueryRow(ctx, "SELECT state,estimated_micros FROM ledger_reservations WHERE request_id=$1", id).Scan(&state, &held))
	if first.WorkerID != "worker-1" || first.Attempt != 1 || first.State != "running" || state != "RESERVED" || held <= 0 {
		t.Fatal(first, state, held)
	}
	t.Logf("HTTP 202 batch=%s item=1 worker=%s token=%d SQL=%s held=%d", b.ID, first.WorkerID, first.Token, state, held)
	killSecond := start("worker-2")
	waitM4(t, "second process to reach the failing item", func() bool { return failures.Load() > 0 })
	killFirst()
	killedAt := time.Now()
	unblock()
	waitM4(t, "real SQL terminal states, billing and ACK", func() bool {
		current, err := store.Get(ctx, b.ID)
		if err != nil || current.CompletedAt.IsZero() {
			return false
		}
		var pending int
		if err := db.QueryRow(ctx, "SELECT count(*) FROM batch_items WHERE batch_id=$1 AND billing_pending", b.ID).Scan(&pending); err != nil || pending != 0 {
			return false
		}
		meta, err := q.InspectTask(ctx, id)
		return err == nil && meta.State == "completed"
	})
	t.Logf("takeover observed %v after hard kill", time.Since(killedAt).Round(time.Millisecond))
	final, err := store.Get(ctx, b.ID)
	mustM3(t, err)
	items, err := store.Results(ctx, b.ID)
	mustM3(t, err)
	if final.Status != batch.Completed || final.Total != 3 || final.Completed != 2 || final.Failed != 1 || final.Canceled != 0 || len(items) != 3 {
		t.Fatal(final, items)
	}
	for n, want := range []string{batch.Completed, batch.Completed, batch.Failed} {
		i := items[n]
		if i.Status != want || i.RequestID != batch.RequestID(b.ID, n) || i.Attempts != n+1 || i.BillingPending {
			t.Fatal(i)
		}
		if n < 2 && (i.CostMicros != 7 || !strings.Contains(string(i.Response), "done")) {
			t.Fatal(i)
		}
		if n == 2 && (i.CostMicros != 0 || i.ErrorCode != "chaos_500") {
			t.Fatal(i)
		}
		t.Logf("PostgreSQL item=%d status=%s attempts=%d cost_micros=%d error=%q", n, i.Status, i.Attempts, i.CostMicros, i.ErrorCode)
	}
	fresh, err := q.InspectTask(ctx, id)
	mustM3(t, err)
	dead, err := q.InspectTask(ctx, items[2].RequestID)
	mustM3(t, err)
	if fresh.WorkerID != "worker-2" || fresh.Token <= first.Token || fresh.Attempt != 2 || fresh.ReclaimCount != 1 || fresh.State != "completed" ||
		dead.State != "dead" || dead.Attempt != 3 || normal.Load() != 1 || blocked.Load() != 2 || failures.Load() != 3 {
		t.Fatal(fresh, dead, normal.Load(), blocked.Load(), failures.Load())
	}
	_, err = rd.LPos(ctx, queue.DefaultPrefix+"dlq", dead.ID, redis.LPosArgs{}).Result()
	mustM3(t, err)
	if _, err = rd.ZScore(ctx, queue.DefaultPrefix+"inflight", id).Result(); !errors.Is(err, redis.Nil) {
		t.Fatal("old lease still present", err)
	}
	t.Logf("Redis item=1 worker=%s token=%d reclaim_count=%d ACK=completed; item=2 state=dead in fluxgate:q:dlq; upstream calls=%d/%d/%d",
		fresh.WorkerID, fresh.Token, fresh.ReclaimCount, normal.Load(), blocked.Load(), failures.Load())

	var settled, refunded, reserved, once, events int
	var charge, eventSum int64
	mustM3(t, db.QueryRow(ctx, `SELECT count(*) FILTER (WHERE state='SETTLED'),count(*) FILTER (WHERE state='REFUNDED'),
 count(*) FILTER (WHERE state='RESERVED'),count(*) FILTER (WHERE request_id=$2 AND state='SETTLED' AND actual_micros=7),
 sum(actual_micros) FROM ledger_reservations WHERE tenant_id=$1`, tenant, id).Scan(&settled, &refunded, &reserved, &once, &charge))
	mustM3(t, db.QueryRow(ctx, "SELECT count(*),sum(cost_micros) FROM usage_events WHERE tenant_id=$1", tenant).Scan(&events, &eventSum))
	bal, err := plane.client.GetTenantBalance(ctx, tenant)
	mustM3(t, err)
	delta := bal.BalanceMicros + bal.TotalSettledMicros - initial
	if settled != 2 || refunded != 1 || reserved != 0 || once != 1 || events != 3 || charge != 14 || eventSum != 14 || bal.ReservedMicros != 0 || bal.TotalSettledMicros != 14 || delta != 0 {
		t.Fatal(bal, settled, refunded, reserved, once, events, charge, eventSum, delta)
	}
	t.Logf("PostgreSQL SETTLED=%d REFUNDED=%d RESERVED=%d item=1 settlements=%d usage_events=%d usage_cost=%d", settled, refunded, reserved, once, events, eventSum)
	t.Logf("balance_micros=%d + total_settled_micros=%d initial_balance=%d difference=%d", bal.BalanceMicros, bal.TotalSettledMicros, initial, delta)
	killSecond()
}
