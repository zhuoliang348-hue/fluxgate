// Command worker runs a standalone batch consumer. Multiple replicas share
// PostgreSQL, Redis and (when authentication is enabled) the M3 control plane.
package main

import (
	"context"
	"crypto/rand"
	"errors"
	"flag"
	"os"
	"time"

	"github.com/fluxgate/fluxgate/internal/app"
	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/control"
	"github.com/fluxgate/fluxgate/internal/observability"
	"github.com/fluxgate/fluxgate/internal/queue"
	"github.com/fluxgate/fluxgate/internal/ratelimit"
	"github.com/fluxgate/fluxgate/internal/router"
	"github.com/fluxgate/fluxgate/internal/worker"
	"github.com/fluxgate/fluxgate/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

func main() { app.Main(run) }

func run(ctx context.Context, args []string) error {
	f := flag.NewFlagSet("worker", flag.ContinueOnError)
	path := f.String("config", "configs/gateway.example.yaml", "gateway YAML file")
	id := f.String("worker-id", rand.Text(), "worker identity")
	dsn := f.String("pg-dsn", os.Getenv("FLUXGATE_PG_DSN"), "batch PostgreSQL DSN")
	metricsAddr := f.String("metrics-addr", "", "optional /metrics and /healthz listener")
	addr := f.String("redis-addr", "", "Redis address")
	controlAddr := f.String("control-addr", "", "gRPC control address")
	threads := f.Int("concurrency", 0, "consumer count")
	ttl := f.Duration("lease-ttl", 0, "lease duration")
	promote := f.Duration("promote-interval", 0, "promotion interval")
	reclaim := f.Duration("reclaim-interval", 0, "reclaim interval")
	base := f.Duration("backoff-base", 0, "initial retry delay")
	capDelay := f.Duration("backoff-max", 0, "maximum retry delay")
	shutdown := f.Duration("shutdown-timeout", 0, "time allowed for drain")
	if err := app.ParseFlags(f, args); err != nil {
		return err
	}
	c, err := config.Load(*path)
	if err != nil {
		return err
	}
	w := &c.Worker
	overrides := map[string]func(){
		"redis-addr":       func() { c.Redis.Addr = *addr },
		"control-addr":     func() { c.Control.Addr = *controlAddr; c.Auth.Enabled = true },
		"concurrency":      func() { w.Concurrency = *threads },
		"lease-ttl":        func() { w.LeaseTTL = *ttl },
		"promote-interval": func() { w.PromoteInterval = *promote },
		"reclaim-interval": func() { w.ReclaimInterval = *reclaim },
		"backoff-base":     func() { w.BackoffBase = *base },
		"backoff-max":      func() { w.BackoffMax = *capDelay },
		"shutdown-timeout": func() { w.ShutdownTimeout = *shutdown },
	}
	f.Visit(func(v *flag.Flag) {
		if apply := overrides[v.Name]; apply != nil {
			apply()
		}
	})
	if *id == "" || *dsn == "" || c.Redis.Addr == "" {
		return errors.New("worker requires worker-id, PostgreSQL DSN and Redis address")
	}
	if err := c.Validate(); err != nil {
		return err
	}
	if err := w.Validate(); err != nil {
		return err
	}
	db, err := pgxpool.New(ctx, *dsn)
	if err != nil {
		return err
	}
	defer db.Close()
	if err = migrations.Migrate(ctx, db); err != nil {
		return err
	}
	return serve(ctx, c, batch.NewPGStore(db), *id, *metricsAddr)
}

func serve(ctx context.Context, c *config.Config, store batch.Store, id, metricsAddr string) error {
	client := redis.NewClient(&redis.Options{Addr: c.Redis.Addr, Password: c.Redis.Password, MaxRetries: -1, ContextTimeoutEnabled: true,
		DialTimeout: c.Redis.Timeout, ReadTimeout: c.Redis.Timeout, WriteTimeout: c.Redis.Timeout, PoolTimeout: c.Redis.Timeout})
	defer client.Close()
	if err := client.Ping(ctx).Err(); err != nil {
		return err
	}
	routes, clients := router.Configured(c, time.Now)
	for _, client := range clients {
		defer client.CloseIdleConnections()
	}
	tracing, err := observability.NewTracing(ctx, c.Tracing, nil)
	if err != nil {
		return err
	}
	defer tracing.Shutdown(context.Background())
	profile, err := observability.StartPprof(c.Pprof)
	if err != nil {
		return err
	}
	defer profile.Shutdown(context.Background())
	runner := worker.Runner{Limiter: ratelimit.New(client, c.RateLimit.DegradeMode, c.Redis.Timeout, nil), Tracing: tracing, ID: id, Config: c, Queue: queue.New(client, queue.Options{}), Store: store,
		Router: routes, Log: observability.NewLogger(os.Stdout, c.Logging)}
	if c.Auth.Enabled || c.Admin.Enabled {
		conn, err := control.NewClientWithOptions(c.Control.Addr, c.Control.Timeout, c.Control)
		if err != nil {
			return err
		}
		defer conn.Close()
		runner.Ledger = conn
	}
	if metricsAddr != "" {
		runner.Metrics = observability.NewRegistry(routes.Models(), routes.Breakers(), runner.Queue)
		admin, err := observability.StartProtectedMetrics(metricsAddr, runner.Metrics, c.Server.MetricsToken, c.Server.MaxHeaderBytes)
		if err != nil {
			return err
		}
		defer admin.Shutdown(context.Background())
	}
	runner.Log.Info("worker started", "worker_id", id, "concurrency", c.Worker.Concurrency, "lease_ttl", c.Worker.LeaseTTL)
	return runner.Run(ctx)
}
