package app

import (
	"context"
	"errors"
	"flag"
	"net"
	"os"
	"time"

	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/control"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/observability"
	"github.com/jackc/pgx/v5/pgxpool"
	"google.golang.org/grpc"
)

func seedDemo(ctx context.Context, store ledger.Provisioner) error {
	hash := os.Getenv("FLUXGATE_BOOTSTRAP_KEY_HASH")
	if hash == "" {
		return nil
	}
	// An existing demo key may have been revoked or assigned lower limits.
	if _, err := store.ValidateAPIKey(ctx, hash); !errors.Is(err, ledger.ErrNotFound) {
		return err
	}
	return store.SeedKey(ctx, hash, ledger.Key{TenantID: "demo", KeyID: "demo-key", BalanceMicros: 10_000_000, RPMLimit: 120, TPMLimit: 120_000})
}

func Control(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("control", flag.ContinueOnError)
	path := flags.String("config", "", "optional gateway YAML for tracing and pprof")
	addr := flags.String("listen", "127.0.0.1:9092", "private gRPC listener")
	if err := ParseFlags(flags, args); err != nil {
		return err
	}
	var tracing *observability.Tracing
	if *path != "" {
		c, err := config.Load(*path)
		if err != nil {
			return err
		}
		tracing, err = observability.NewTracing(ctx, c.Tracing, nil)
		if err != nil {
			return err
		}
		defer tracing.Shutdown(context.Background())
		profile, err := observability.StartPprof(c.Pprof)
		if err != nil {
			return err
		}
		defer profile.Shutdown(context.Background())
	}
	var store ledger.Provisioner = ledger.NewMemStore()
	if dsn := os.Getenv("FLUXGATE_PG_DSN"); dsn != "" {
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			return err
		}
		defer pool.Close()
		if err := ledger.Migrate(ctx, pool); err != nil {
			return err
		}
		store = ledger.NewPGStore(pool)
	}
	if err := seedDemo(ctx, store); err != nil {
		return err
	}
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}
	server := control.NewTracedServer(store, tracing)
	done := make(chan error, 1)
	go func() { done <- server.Serve(ln) }()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		timeout, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		control.Stop(timeout, server)
		if err := <-done; !errors.Is(err, grpc.ErrServerStopped) {
			return err
		}
		return nil
	}
}
