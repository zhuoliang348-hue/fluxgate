package control

import (
	"context"
	"errors"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/ledger"
	"go.uber.org/goleak"
	"google.golang.org/grpc/codes"
	health "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func TestLoopback(t *testing.T) {
	defer goleak.VerifyNone(t)
	ctx := t.Context()
	hash := strings.Repeat("a", 64)
	db := ledger.NewMemStore()
	k := ledger.Key{TenantID: "t", KeyID: "k", BalanceMicros: 100, RPMLimit: 3, TPMLimit: 9, AllowedModels: []string{"m"}}
	if err := db.SeedKey(ctx, hash, k); err != nil {
		t.Fatal(err)
	}
	srv := NewServer(db)
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(l)
	defer Stop(ctx, srv)
	c, err := NewClient(l.Addr().String(), 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	check, err := health.NewHealthClient(c.conn).Check(ctx, &health.HealthCheckRequest{Service: "fluxgate.control.v1.ControlService"})
	if err != nil || check.Status != health.HealthCheckResponse_SERVING {
		t.Fatal(check, err)
	}
	if _, err = c.ValidateAPIKey(ctx, "unknown"); err != ledger.ErrNotFound {
		t.Fatal(err)
	}
	if got, err := c.ValidateAPIKey(ctx, hash); err != nil || got.TPMLimit != 9 || got.AllowedModels[0] != "m" {
		t.Fatal(got, err)
	}
	if _, err = c.Reserve(ctx, "", "t", "k", "m", 5); err != ledger.ErrInvalid {
		t.Fatal(err)
	}
	if _, err = c.Reserve(ctx, "id", "t", "k", "m", 101); err != ledger.ErrInsufficientQuota {
		t.Fatal(err)
	}
	if r, err := c.Reserve(ctx, "id", "t", "k", "m", 80); err != nil || !r.Reserved {
		t.Fatal(r, err)
	}
	if _, err = c.Reserve(ctx, "id", "t", "k", "m", 81); err != ledger.ErrConflict {
		t.Fatal(err)
	}
	if r, err := c.Settle(ctx, "id", 30, 2, 1); err != nil || !r.Settled || r.RefundedMicros != 50 {
		t.Fatal(r, err)
	}
	if r, err := c.Refund(ctx, "id", "too late"); err != nil || r.Refunded {
		t.Fatal(r, err)
	}
	if _, err = c.Refund(ctx, "other", ""); err != ledger.ErrNotFound {
		t.Fatal(err)
	}
	if n, err := c.IngestUsageBatch(ctx, []*ledger.UsageEvent{{RequestId: "id", TenantId: "t"}}); err != nil || n != 1 {
		t.Fatal(n, err)
	}
	if b, err := c.GetTenantBalance(ctx, "t"); err != nil || b.BalanceMicros != 70 || b.UsageEventCount != 1 {
		t.Fatal(b, err)
	}
	if _, err = c.GetTenantBalance(ctx, "other"); err != ledger.ErrNotFound {
		t.Fatal(err)
	}
	if status.Code(rpcError(context.Canceled)) != codes.Canceled || status.Code(rpcError(errors.New("private"))) != codes.Unavailable {
		t.Fatal("error mapping")
	}
}

func TestPerCallTimeoutAndForcedStop(t *testing.T) {
	defer goleak.VerifyNone(t)
	srv := NewServer(ledger.NewMemStore())
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go srv.Serve(l)
	watcher, err := NewClient(l.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer watcher.Close()
	stream, err := health.NewHealthClient(watcher.conn).Watch(t.Context(), &health.HealthCheckRequest{})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = stream.Recv(); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	Stop(ctx, srv)
	if _, err = stream.Recv(); err == nil {
		t.Fatal("health watch still active after forced Stop")
	}
	c, err := NewClient("127.0.0.1:1", time.Nanosecond)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	if _, err := c.ValidateAPIKey(t.Context(), "x"); err == nil {
		t.Fatal("deadline ignored")
	}
}
