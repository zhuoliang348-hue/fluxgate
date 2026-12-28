package integration

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/fluxgate/fluxgate/internal/auth"
	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/proxy"
	"github.com/fluxgate/fluxgate/internal/queue"
	"github.com/fluxgate/fluxgate/internal/router"
	"github.com/fluxgate/fluxgate/internal/worker"
	"github.com/redis/go-redis/v9"
	"go.uber.org/goleak"
)

const okM4 = `{"id":"done","model":"mock-gpt","choices":[],"usage":{"prompt_tokens":3,"completion_tokens":2,"total_tokens":5}}`

func m4Leaks(t *testing.T) {
	t.Cleanup(func() {
		goleak.VerifyNone(t)
		if !t.Failed() {
			t.Log("goleak.VerifyNone passed without exclusions")
		}
	})
}

func waitM4(t *testing.T, what string, ok func() bool) {
	t.Helper()
	deadline := time.Now().Add(12 * time.Second)
	for time.Now().Before(deadline) {
		if ok() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatal("timed out waiting for", what)
}

func apiM4(t *testing.T, server *httptest.Server, method, path, key, idem, body string, status int, out any) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), method, server.URL+"/v1/batches"+path, strings.NewReader(body))
	mustM3(t, err)
	if key != "" {
		req.Header.Set("Authorization", "Bearer "+key)
	}
	if idem != "" {
		req.Header.Set("Idempotency-Key", idem)
	}
	res, err := server.Client().Do(req)
	mustM3(t, err)
	defer res.Body.Close()
	data, err := io.ReadAll(res.Body)
	mustM3(t, err)
	if res.StatusCode != status {
		t.Fatalf("%s %s: want %d got %d %s", method, path, status, res.StatusCode, data)
	}
	if out != nil {
		mustM3(t, json.Unmarshal(data, out))
	}
}

func gatewayM4(t *testing.T, cfg *config.Config, opts proxy.Options) *httptest.Server {
	t.Helper()
	gw, err := proxy.NewServerWithOptions(cfg, slog.New(slog.DiscardHandler), opts)
	mustM3(t, err)
	srv := httptest.NewServer(gw)
	t.Cleanup(func() {
		srv.Close()
		mustM3(t, gw.Shutdown(context.Background()))
	})
	return srv
}

type batchFixture struct {
	*worker.Runner
	server *httptest.Server
	db     *redis.Client
}

func newM4(t *testing.T, upstream http.HandlerFunc) *batchFixture {
	t.Helper()
	m4Leaks(t)
	redisServer := miniredis.RunT(t)
	db := redis.NewClient(&redis.Options{Addr: redisServer.Addr(), MaxRetries: -1})
	t.Cleanup(func() { db.Close() })
	q := queue.New(db, queue.Options{})
	store := batch.NewMemStore()
	account := ledger.NewMemStore()
	for _, id := range []string{"A", "B"} {
		mustM3(t, account.SeedKey(t.Context(), auth.HashKey(id), ledger.Key{TenantID: id, KeyID: id, BalanceMicros: 100000, AllowedModels: []string{"mock-gpt"}}))
	}
	mock := httptest.NewServer(upstream)
	t.Cleanup(mock.Close)
	cfg, err := config.Load("../../configs/gateway.example.yaml")
	mustM3(t, err)
	cfg.Upstreams = cfg.Upstreams[:1]
	cfg.Upstreams[0].BaseURL = mock.URL + "/v1"
	cfg.Upstreams[0].Models = []string{"mock-gpt", "private"}
	cfg.Auth.Enabled = true
	cfg.Batch.Enabled = true
	cfg.Batch.AllowLoopbackWebhook = true
	cfg.Batch.MaxItems = 10
	cfg.Worker.Concurrency = 1
	cfg.Worker.PromoteInterval = 10 * time.Millisecond
	cfg.Worker.ReclaimInterval = 100 * time.Millisecond
	cfg.Worker.BackoffBase = 40 * time.Millisecond
	cfg.Worker.LeaseTTL = time.Second
	routes, clients := router.Configured(cfg, nil)
	for _, client := range clients {
		t.Cleanup(client.CloseIdleConnections)
	}
	server := gatewayM4(t, cfg, proxy.Options{Store: account, BatchStore: store, Queue: q})
	return &batchFixture{&worker.Runner{ID: "one", Config: cfg, Store: store, Queue: q, Router: routes, Ledger: account}, server, db}
}

func (f *batchFixture) start(t *testing.T) (context.CancelFunc, <-chan struct{}) {
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		if err := f.Run(ctx); err != nil {
			t.Error(err)
		}
	}()
	t.Cleanup(func() { stop(); <-done })
	return stop, done
}

func (f *batchFixture) submit(t *testing.T, idem, extra string, items ...string) batch.Batch {
	t.Helper()
	var b batch.Batch
	apiM4(t, f.server, "POST", "", "A", idem, `{"items":[`+strings.Join(items, ",")+"]"+extra+"}", 202, &b)
	if b.ID == "" || b.Total != len(items) {
		t.Fatal(b)
	}
	return b
}

func (f *batchFixture) wait(t *testing.T, id, status string) batch.Batch {
	t.Helper()
	var b batch.Batch
	waitM4(t, status, func() bool {
		apiM4(t, f.server, "GET", "/"+id, "A", "", "", 200, &b)
		return b.Status == status
	})
	return b
}

func TestM4BatchLifecycle(t *testing.T) {
	var calls atomic.Int32
	f := newM4(t, func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if !strings.HasPrefix(r.Header.Get("X-Request-ID"), "batch:") || r.Header.Get("Authorization") != "" {
			t.Error("wrong upstream headers")
		}
		io.WriteString(w, okM4)
	})
	ctx := t.Context()
	b := f.submit(t, "idem", "", paidBody, paidBody)
	if b.Status != batch.Queued || b.Priority != "default" || b.CreatedAt.IsZero() {
		t.Fatal(b)
	}
	if dup := f.submit(t, "idem", "", paidBody, paidBody); dup.ID != b.ID {
		t.Fatal(dup)
	}
	if stats, err := f.Queue.Stats(ctx); err != nil || stats.Default != 2 {
		t.Fatal(stats, err)
	}
	for _, ep := range []struct{ method, path string }{{"GET", ""}, {"GET", "/results"}, {"POST", "/cancel"}} {
		apiM4(t, f.server, ep.method, "/"+b.ID+ep.path, "B", "", "", 404, nil)
		apiM4(t, f.server, ep.method, "/"+b.ID+ep.path, "", "", "", 401, nil)
	}
	var other batch.Batch
	apiM4(t, f.server, "POST", "", "B", "idem", `{"items":[`+paidBody+"]}", 202, &other)
	if other.ID == b.ID {
		t.Fatal("idempotency leaked across tenants")
	}
	for range 2 {
		var canceled batch.Batch
		apiM4(t, f.server, "POST", "/"+other.ID+"/cancel", "B", "", "", 200, &canceled)
		if canceled.Canceled != 1 || canceled.Status != batch.Canceled {
			t.Fatal(canceled)
		}
	}
	f.start(t)
	final := f.wait(t, b.ID, batch.Completed)
	if final.Completed != 2 || final.Failed != 0 || final.CompletedAt.IsZero() {
		t.Fatal(final)
	}
	var results struct {
		Items []batch.Item `json:"items"`
	}
	apiM4(t, f.server, "GET", "/"+b.ID+"/results", "A", "", "", 200, &results)
	if len(results.Items) != 2 {
		t.Fatal(results)
	}
	for n, i := range results.Items {
		if i.Index != n || i.Status != batch.Completed || i.CostMicros != 7 || i.RequestID != batch.RequestID(b.ID, n) || !strings.Contains(string(i.Response), "done") {
			t.Fatal(i)
		}
	}
	if dup := f.submit(t, "idem", "", paidBody, paidBody); dup.ID != b.ID || dup.Status != batch.Completed {
		t.Fatal(dup)
	}
	waitM4(t, "all acknowledgments", func() bool { stats, err := f.Queue.Stats(ctx); return err == nil && stats == (queue.Stats{}) })
	if calls.Load() != 2 {
		t.Fatal(calls.Load())
	}
	bal, err := f.Ledger.GetTenantBalance(ctx, "A")
	mustM3(t, err)
	if bal.ReservedMicros != 0 || bal.TotalSettledMicros != 14 || bal.UsageEventCount != 2 {
		t.Fatal(bal)
	}
}

func TestM4BatchValidation(t *testing.T) {
	f := newM4(t, func(w http.ResponseWriter, r *http.Request) { t.Error("unexpected upstream") })
	apiM4(t, f.server, "POST", "", "", "", "{}", 401, nil)
	for _, body := range []string{"{", "{}", `{"items":[]}`, `{"items":[{}]}`,
		`{"items":[` + strings.Repeat(paidBody+",", 10) + paidBody + "]}",
		`{"items":[` + strings.Replace(paidBody, "mock-gpt", "bad", 1) + "]}",
		`{"items":[` + strings.Replace(paidBody, `"max_tokens":1`, `"stream":true`, 1) + "]}",
		`{"items":[` + paidBody + `],"priority":"urgent"}`,
		`{"items":[` + paidBody + `],"max_retries":0}`,
		`{"items":[` + paidBody + `],"webhook_url":"http://169.254.169.254"}`} {
		apiM4(t, f.server, "POST", "", "A", "", body, 400, nil)
	}
	apiM4(t, f.server, "POST", "", "A", "", `{"items":[`+strings.Replace(paidBody, "mock-gpt", "private", 1)+"]}", 403, nil)
}

func TestM4Fencing(t *testing.T) {
	m4Leaks(t)
	ctx := t.Context()
	db := redis.NewClient(&redis.Options{Addr: miniredis.RunT(t).Addr()})
	t.Cleanup(func() { db.Close() })
	now := time.Unix(100, 0)
	q := queue.New(db, queue.Options{Clock: func() time.Time { return now }})
	_, err := q.Enqueue(ctx, queue.Task{ID: "fence", MaxRetries: 2}, 0)
	mustM3(t, err)
	_, old, err := q.Claim(ctx, "one", time.Second)
	mustM3(t, err)
	now = now.Add(time.Second)
	ids, err := q.Reclaim(ctx, 1, 0)
	mustM3(t, err)
	revoked, err := q.InspectTask(ctx, "fence")
	mustM3(t, err)
	if len(ids) != 1 || revoked.Token <= old.Token || revoked.WorkerID != "" || revoked.ReclaimCount != 1 {
		t.Fatal(ids, revoked)
	}
	_, fresh, err := q.Claim(ctx, "two", time.Second)
	mustM3(t, err)
	if fresh.Token <= revoked.Token || fresh.Attempt != 2 {
		t.Fatal(fresh)
	}
	for _, zombie := range []queue.Lease{old, {TaskID: old.TaskID, Token: old.Token, WorkerID: fresh.WorkerID}} {
		if ok, err := q.Renew(ctx, zombie, time.Second); err != nil || ok {
			t.Fatal(ok, err)
		}
		if ok, err := q.Ack(ctx, zombie); err != nil || ok {
			t.Fatal(ok, err)
		}
		if result, err := q.Nack(ctx, zombie, "late", false, 0); err != nil || result != queue.Fenced {
			t.Fatal(result, err)
		}
	}
	if ok, err := q.Ack(ctx, fresh); err != nil || !ok {
		t.Fatal(ok, err)
	}
}

func TestM4Priority(t *testing.T) {
	var mu sync.Mutex
	var order []string
	f := newM4(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		order = append(order, r.Header.Get("X-Request-ID"))
		mu.Unlock()
		io.WriteString(w, okM4)
	})
	items := []string{paidBody, paidBody, paidBody, paidBody, paidBody}
	low := f.submit(t, "", `,"priority":"low"`, items...)
	high := f.submit(t, "", `,"priority":"high"`, items...)
	f.start(t)
	f.wait(t, low.ID, batch.Completed)
	var want []string
	for _, b := range []batch.Batch{high, low} {
		for n := range 5 {
			want = append(want, batch.RequestID(b.ID, n))
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if !slices.Equal(order, want) {
		t.Fatal(order)
	}
}

func TestM4RetryDLQReplay(t *testing.T) {
	var recovered atomic.Bool
	var mu sync.Mutex
	var calls []time.Time
	f := newM4(t, func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		calls = append(calls, time.Now())
		mu.Unlock()
		if !recovered.Load() {
			w.WriteHeader(500)
			return
		}
		io.WriteString(w, okM4)
	})
	ctx := t.Context()
	b := f.submit(t, "", "", paidBody)
	f.start(t)
	f.wait(t, b.ID, batch.Failed)
	id := batch.RequestID(b.ID, 0)
	meta, err := f.Queue.InspectTask(ctx, id)
	mustM3(t, err)
	if meta.State != queue.Dead || meta.Attempt != 3 || f.db.LIndex(ctx, "fluxgate:q:dlq", 0).Val() != id {
		t.Fatal(meta)
	}
	mu.Lock()
	timings := slices.Clone(calls)
	mu.Unlock()
	if len(timings) != 3 || timings[1].Sub(timings[0]) < 19*time.Millisecond || timings[2].Sub(timings[1]) < 39*time.Millisecond {
		t.Fatal(timings)
	}
	recovered.Store(true)
	if ok, err := f.Queue.ReplayDLQ(ctx, id); err != nil || !ok {
		t.Fatal(ok, err)
	}
	replayID := worker.ReplayID(batch.Job{BatchID: b.ID}, 1)
	waitM4(t, "successful replay", func() bool {
		meta, err = f.Queue.InspectTask(ctx, id)
		return err == nil && meta.State == batch.Completed && meta.Attempt == 1
	})
	f.wait(t, replayID, batch.Completed)
	f.wait(t, b.ID, batch.Failed)
	bal, err := f.Ledger.GetTenantBalance(ctx, "A")
	mustM3(t, err)
	if bal.ReservedMicros != 0 || bal.TotalSettledMicros != 7 || bal.UsageEventCount != 2 {
		t.Fatal(bal)
	}
}

func TestM4Webhook(t *testing.T) {
	f := newM4(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, okM4) })
	var calls atomic.Int32
	hook := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var b batch.Batch
		if json.UnmarshalRead(r.Body, &b) != nil || b.ID == "" || b.Status != batch.Completed || r.Header.Get("X-FluxGate-Batch-ID") != b.ID {
			t.Error("invalid webhook")
		}
		if calls.Add(1) == 1 {
			w.WriteHeader(500)
			return
		}
		w.WriteHeader(200)
	}))
	t.Cleanup(hook.Close)
	b := f.submit(t, "", fmt.Sprintf(`,"webhook_url":%q`, hook.URL), paidBody, paidBody)
	f.start(t)
	waitM4(t, "webhook delivery", func() bool {
		v, err := f.Store.Get(t.Context(), b.ID)
		return err == nil && v.WebhookStatus == "delivered"
	})
	if calls.Load() != 2 {
		t.Fatal(calls.Load())
	}
}

func TestM4GracefulShutdown(t *testing.T) {
	started, release := make(chan struct{}, 1), make(chan struct{})
	f := newM4(t, func(w http.ResponseWriter, r *http.Request) {
		started <- struct{}{}
		select {
		case <-release:
			io.WriteString(w, okM4)
		case <-r.Context().Done():
			t.Error("shutdown interrupted upstream")
		}
	})
	b := f.submit(t, "", "", paidBody, paidBody)
	stop, done := f.start(t)
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		close(release)
		t.Fatal("not started")
	}
	stop()
	close(release)
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("worker did not stop")
	}
	meta, err := f.Queue.InspectTask(t.Context(), batch.RequestID(b.ID, 0))
	mustM3(t, err)
	stats, err := f.Queue.Stats(t.Context())
	mustM3(t, err)
	if meta.State != "completed" || stats.Default != 1 || stats.Inflight != 0 {
		t.Fatal(meta, stats)
	}
}
