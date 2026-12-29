package proxy

import (
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/mockllm"
	"go.uber.org/goleak"
)

func TestM7HotReloadConcurrency(t *testing.T) {
	defer goleak.VerifyNone(t)
	cfg := testConfig(t)
	mock := mockllm.New(mockllm.Config{ChunkCount: 3, ChunkDelay: time.Millisecond})
	started, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	up := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("X-Mock-Hold") != "" {
			once.Do(func() { close(started) })
			<-release
		}
		mock.ServeHTTP(w, r)
	}))
	defer up.Close()
	unblock := sync.OnceFunc(func() { close(release) })
	cfg.Admin.Enabled = true
	cfg.Admin.Token = rand.Text()
	cfg.Cache.Enabled = false
	cfg.Control.SyncInterval = 0
	cfg.Upstreams[0].Name = "stable"
	cfg.Upstreams[0].BaseURL = up.URL + "/v1"
	old := cfg.Upstreams[0]
	old.Name = "old"
	old.Priority = 1
	old.Models = []string{"legacy"}
	cfg.Upstreams = append(cfg.Upstreams, old)
	store := ledger.NewMemStore()
	s, err := NewServerWithOptions(cfg, slog.New(slog.DiscardHandler), Options{Store: store})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(context.Background())
	defer unblock()
	if w := call(s, "POST", chatPath, normalRequest, nil); w.Code != 200 {
		t.Fatal(w.Body)
	}
	initial := s.snapshot.Load()
	breaker := initial.router.Breakers()["stable"]
	if _, _, ok := initial.router.Health("stable"); !ok {
		t.Fatal("no initial sample")
	}
	bad := old
	bad.Weight = 0
	if s.ReloadUpstreams([]config.UpstreamConfig{bad}, 1) == nil || s.snapshot.Load() != initial {
		t.Fatal("invalid reload published")
	}
	stream := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		stream <- call(s, "POST", chatPath, strings.Replace(streamRequest, "mock-gpt", "legacy", 1), map[string]string{"X-Mock-Hold": "1"})
	}()
	select {
	case <-started:
	case <-time.After(3 * time.Second):
		t.Fatal("stream not started")
	}
	var count, failed atomic.Int64
	var wg sync.WaitGroup
	ctx, cancel := context.WithCancel(t.Context())
	defer func() { cancel(); wg.Wait() }()
	for range 6 {
		wg.Go(func() {
			for ctx.Err() == nil {
				w := call(s, "POST", chatPath, normalRequest, nil)
				if w.Code != 200 || !strings.Contains(w.Body.String(), "chatcmpl-mock") {
					failed.Add(1)
				}
				count.Add(1)
			}
		})
	}
	headers := map[string]string{"Authorization": "Bearer " + cfg.Admin.Token}
	edit := func(method, name, model string, weight int) {
		t.Helper()
		body := fmt.Sprintf(`{"base_url":%q,"models":[%q],"weight":%d,"timeout_ms":4000}`, up.URL+"/v1", model, weight)
		w := call(s, method, "/admin/v1/upstreams/"+name, body, headers)
		if w.Code != 200 {
			t.Fatal(w.Code, w.Body)
		}
	}
	for i := range 12 {
		edit("PUT", "stable", "mock-gpt", i+1)
		if i == 0 && len(s.snapshot.Load().upstreams) != 2 {
			t.Fatal("lost initial YAML peer")
		}
		if i == 3 {
			edit("PUT", "new", "fresh", 1)
			now := time.Now()
			w := call(s, "POST", chatPath, strings.Replace(normalRequest, "mock-gpt", "fresh", 1), nil)
			if w.Code != 200 || w.Header().Get("X-FluxGate-Upstream") != "new" {
				t.Fatal(w.Code, w.Body)
			}
			t.Logf("first new-model request after PUT: %v", time.Since(now))
		}
		if i == 6 {
			edit("DELETE", "old", "", 0)
		}
		live := s.snapshot.Load()
		if _, _, ok := live.router.Health("stable"); !ok || live.router.Breakers()["stable"] != breaker {
			t.Fatal("lost health")
		}
	}
	unblock()
	w := <-stream
	if w.Code != 200 || !strings.Contains(w.Body.String(), "[DONE]") {
		t.Fatal(w.Code, w.Body)
	}
	cancel()
	wg.Wait()
	if failed.Load() != 0 || count.Load() == 0 {
		t.Fatal(count.Load(), failed.Load())
	}
	t.Logf("completed %d concurrent requests, zero failures", count.Load())
	metrics := call(s, "GET", "/metrics", "", nil).Body.String()
	if !strings.Contains(metrics, `fluxgate_circuit_breaker_state{upstream="new"}`) || strings.Contains(metrics, `fluxgate_circuit_breaker_state{upstream="old"}`) || !strings.Contains(metrics, `model="fresh"`) {
		t.Fatal("stale metrics topology")
	}
	if strings.Contains(call(s, "GET", "/v1/models", "", nil).Body.String(), "legacy") {
		t.Fatal("stale model")
	}
}

func TestM7ReplicaSync(t *testing.T) {
	defer goleak.VerifyNone(t)
	cfg := testConfig(t)
	cfg.Auth.Enabled = true
	cfg.Auth.CacheTTL = time.Hour
	cfg.Control.SyncInterval = 3 * time.Millisecond
	store := ledger.NewMemStore()
	ctx := t.Context()
	k, err := store.CreateAPIKey(ctx, &pb.CreateAPIKeyRequest{TenantId: "t"})
	if err != nil {
		t.Fatal(err)
	}
	s, err := NewServerWithOptions(cfg, slog.New(slog.DiscardHandler), Options{Store: store})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(context.Background())
	headers := map[string]string{"Authorization": "Bearer " + k.PlaintextKey}
	if w := call(s, "GET", "/v1/models", "", headers); w.Code != 200 || !strings.Contains(w.Body.String(), "mock-gpt") {
		t.Fatal(w.Code, w.Body)
	}
	record := cfg.Upstreams[0].Record()
	record.Models = []string{"remote"}
	if _, err = store.UpsertUpstream(ctx, &pb.UpsertUpstreamRequest{Upstream: record}); err != nil {
		t.Fatal(err)
	}
	if _, err = store.UpdateAPIKey(ctx, &pb.UpdateAPIKeyRequest{KeyId: k.KeyInfo.KeyId, HasRevoked: true, Revoked: true}); err != nil {
		t.Fatal(err)
	}
	for deadline := time.Now().Add(3 * time.Second); time.Now().Before(deadline); {
		if s.snapshot.Load().models[0] == "remote" && call(s, "GET", "/v1/models", "", headers).Code == 403 {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("stale replica")
}

func TestM7AdminReloadValidation(t *testing.T) {
	defer goleak.VerifyNone(t)
	cfg := testConfig(t)
	cfg.Control.SyncInterval = 0
	cfg.Admin.Enabled = true
	cfg.Admin.Token = rand.Text()
	logger := slog.New(slog.DiscardHandler)
	// Data-plane-only stores cannot silently expose a partial console.
	if _, err := NewServerWithOptions(cfg, logger, Options{Store: &loseReply{Store: ledger.NewMemStore()}}); err == nil {
		t.Fatal("unsupported store")
	}
	db := ledger.NewMemStore()
	s, err := NewServerWithOptions(cfg, logger, Options{Store: db})
	if err != nil {
		t.Fatal(err)
	}
	defer s.Shutdown(context.Background())
	if err = s.apply(&pb.ListUpstreamsResponse{}); err != nil {
		t.Fatal(err)
	}
	t.Setenv("M7_MODEL", "resolved")
	t.Setenv("M7_KEY", rand.Text())
	cfgs := []config.UpstreamConfig{cfg.Upstreams[0]}
	cfgs[0].Models = []string{"${M7_MODEL}"}
	cfgs[0].APIKey = "${M7_KEY}"
	if err = s.ReloadUpstreams(cfgs, 10); err != nil {
		t.Fatal(err)
	}
	old := s.snapshot.Load()
	cfgs[0].Models[0] = "new"
	if old.models[0] != "resolved" || old.upstreams[0].Models[0] != "resolved" {
		t.Fatal("aliased snapshot")
	}
	if err = s.ReloadUpstreams(cfgs, 9); err != nil || s.snapshot.Load() != old {
		t.Fatal("version regressed")
	}
	cfgs[0].Enabled = new(false)
	if err = s.ReloadUpstreams(cfgs, 11); err == nil || s.snapshot.Load() != old {
		t.Fatal("disabled last route")
	}
	cfgs[0].Enabled = nil
	cfgs[0].BaseURL = "https://example.org"
	if err = s.ReloadUpstreams(cfgs, 11); err != nil || s.snapshot.Load().router.Breakers()[cfgs[0].Name] == old.router.Breakers()[cfgs[0].Name] {
		t.Fatal("reused health across addresses")
	}
}
