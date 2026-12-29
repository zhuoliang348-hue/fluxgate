package app

import (
	"context"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/control"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/observability"
	"go.uber.org/goleak"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestM6ReaperLifecycle(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx := t.Context()
	s := ledger.NewMemStoreWithClock(func() time.Time { return time.Unix(0, 0) })
	if err := s.SeedKey(ctx, strings.Repeat("a", 64), ledger.Key{TenantID: "t", KeyID: "k", BalanceMicros: 10}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Reserve(ctx, "r", "t", "k", "m", 7); err != nil {
		t.Fatal(err)
	}
	cfg := ledger.DefaultFlushConfig()
	cfg.ReaperInterval = time.Millisecond
	metrics := observability.NewRegistry(nil, nil, nil)
	stop := startReaper(ctx, s, cfg, metrics)
	defer stop()
	deadline := time.After(3 * time.Second)
	for {
		b, err := s.GetTenantBalance(ctx, "t")
		if err != nil {
			t.Fatal(err)
		}
		if b.BalanceMicros == 10 {
			break
		}
		select {
		case <-deadline:
			t.Fatal("reaper not running")
		case <-time.After(time.Millisecond):
		}
	}
	stop()
	w := httptest.NewRecorder()
	metrics.Handler().ServeHTTP(w, httptest.NewRequest("GET", "/metrics", nil))
	if !strings.Contains(w.Body.String(), "fluxgate_billing_expired_reservations_total 1") {
		t.Fatal(w.Body)
	}
}

func TestM6ControlCommand(t *testing.T) {
	defer goleak.VerifyNone(t)
	t.Setenv("FLUXGATE_PG_DSN", "")
	t.Setenv("FLUXGATE_BOOTSTRAP_KEY_HASH", strings.Repeat("b", 64))
	t.Setenv("FLUXGATE_CONTROL_AUTH_TOKEN", "test")
	for _, args := range [][]string{{"-config", "missing.yaml"}, {"-metrics-addr", "bad"}} {
		if err := Control(t.Context(), args); err == nil {
			t.Fatal(args)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	addr := func() string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		defer l.Close()
		return l.Addr().String()
	}
	rpc, metrics := addr(), addr()
	done := make(chan error, 1)
	go func() { done <- Control(ctx, []string{"-config", example, "-listen", rpc, "-metrics-addr", metrics}) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	client := &http.Client{Transport: &http.Transport{}, Timeout: time.Second}
	defer client.CloseIdleConnections()
	deadline := time.Now().Add(5 * time.Second)
	for {
		resp, err := client.Get("http://" + metrics + "/metrics")
		if err == nil {
			data, err := io.ReadAll(resp.Body)
			resp.Body.Close()
			if err != nil || !strings.Contains(string(data), "fluxgate_billing_expired_reservations_total") {
				t.Fatal(err)
			}
			break
		}
		if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(time.Millisecond * 10)
	}
	for _, token := range []string{"bad", "test"} {
		c, err := control.NewClientWithOptions(rpc, time.Second, control.ClientOptions{AuthToken: token})
		if err != nil {
			t.Fatal(err)
		}
		_, err = c.GetKeyPolicy(ctx, "demo-key")
		c.Close()
		if token == "bad" && status.Code(err) != codes.Unauthenticated || token == "test" && err != nil {
			t.Fatal(err)
		}
	}
}

func TestM6StartupFailures(t *testing.T) {
	defer goleak.VerifyNone(t)
	path := filepath.Join(t.TempDir(), "batch.yaml")
	raw, err := os.ReadFile(example)
	if err != nil {
		t.Fatal(err)
	}
	data := strings.ReplaceAll(string(raw), "\r\n", "\n")
	data = strings.Replace(data, "batch:\n  enabled: false", "batch:\n  enabled: true", 1)
	if err := os.WriteFile(path, []byte(data), 0600); err != nil {
		t.Fatal(err)
	}
	for _, dsn := range []string{"", "invalid", "postgres://127.0.0.1:1/m6?sslmode=disable"} {
		t.Setenv("FLUXGATE_PG_DSN", dsn)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := Gateway(ctx, []string{"-config", path}); err == nil {
			t.Fatal("accepted missing database")
		}
		if dsn != "" {
			if err := Control(ctx, nil); err == nil {
				t.Fatal("accepted unavailable database")
			}
		}
	}
	t.Setenv("FLUXGATE_PG_DSN", "")
	t.Setenv("FLUXGATE_CONTROL_AUTH_TOKEN", "invalid token")
	if err := Control(t.Context(), []string{"-listen", "127.0.0.1:0"}); err == nil {
		t.Fatal("accepted invalid token")
	}
}
