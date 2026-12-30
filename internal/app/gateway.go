// Package app wires the gateway command and its self-contained local demo.
package app

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"slices"
	"syscall"
	"time"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/mockllm"
	"github.com/fluxgate/fluxgate/internal/observability"
	"github.com/fluxgate/fluxgate/internal/proxy"
	"github.com/fluxgate/fluxgate/migrations"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Main owns process-level signal handling. Subcommands return after draining.
func Main(run func(context.Context, []string) error) {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		if errors.Is(err, errUsage) {
			os.Exit(2) // Match flag.ExitOnError. Parse already printed usage.
		}
		log.Fatal(err)
	}
}

var errUsage = errors.New("invalid command flags")

func ParseFlags(flags *flag.FlagSet, args []string) error {
	err := flags.Parse(args)
	if err != nil && !errors.Is(err, flag.ErrHelp) {
		return errors.Join(errUsage, err)
	}
	return err
}

func Gateway(ctx context.Context, args []string) error  { return gateway(ctx, args, false) }
func AllInOne(ctx context.Context, args []string) error { return gateway(ctx, args, true) }

func gateway(ctx context.Context, args []string, demo bool) error {
	flags := flag.NewFlagSet(os.Args[0], flag.ContinueOnError)
	path := flags.String("config", "configs/gateway.example.yaml", "gateway YAML file")
	dsn := flags.String("pg-dsn", os.Getenv("FLUXGATE_PG_DSN"), "batch PostgreSQL DSN")
	var mockAddr, adminToken string
	if demo {
		flags.StringVar(&adminToken, "admin-token", "", "enable the local console and API key authentication")
		flags.StringVar(&mockAddr, "mock-addr", "127.0.0.1:9090", "embedded local-mock listener (empty disables, explicit address adds if absent)")
	}
	if err := ParseFlags(flags, args); err != nil {
		return err
	}
	var configSet, mockSet bool
	flags.Visit(func(f *flag.Flag) {
		switch f.Name {
		case "config":
			configSet = true
		case "mock-addr":
			mockSet = true
		}
	})
	cfg, err := config.Load(*path)
	if err != nil {
		return err
	}
	if adminToken != "" {
		cfg.Admin.Enabled, cfg.Admin.Token, cfg.Auth.Enabled = true, adminToken, true
		if err := cfg.Validate(); err != nil {
			return err
		}
	}
	log := observability.NewLogger(os.Stdout, cfg.Logging)
	exited := make(chan error, 2)
	mockIndex := slices.IndexFunc(cfg.Upstreams, func(u config.UpstreamConfig) bool { return u.Name == "local-mock" })
	if mockIndex < 0 && !mockSet {
		mockAddr = ""
		if demo && configSet {
			log.Info("using configured upstreams without embedded mock")
		}
	}
	if mockAddr != "" {
		ln, err := net.Listen("tcp", mockAddr)
		if err != nil {
			return err
		}
		mock := mockllm.DefaultConfig()
		if mockIndex < 0 {
			mockIndex = len(cfg.Upstreams)
			cfg.Upstreams = append(cfg.Upstreams, config.UpstreamConfig{
				Name: "local-mock", ProviderType: "openai", Weight: 1, Timeout: 2 * time.Minute,
			})
		}
		u := &cfg.Upstreams[mockIndex]
		u.BaseURL = "http://" + ln.Addr().String() + "/v1"
		cfg.ClearUpstreamAPIKey(mockIndex)
		u.Models = mock.Models
		srv := &http.Server{Handler: mockllm.New(mock), ReadHeaderTimeout: 5 * time.Second}
		defer srv.Close() // keep the upstream alive throughout the gateway drain
		go func() { exited <- srv.Serve(ln) }()
		log.Info("mock listening", "addr", ln.Addr().String())
	}
	var opts proxy.Options
	if cfg.Batch.Enabled {
		if *dsn == "" {
			return errors.New("batch requires FLUXGATE_PG_DSN or -pg-dsn")
		}
		if demo && cfg.Auth.Enabled {
			return errors.New("paid batches require a shared control service; run cmd/gateway")
		}
		db, err := pgxpool.New(ctx, *dsn)
		if err != nil {
			return err
		}
		defer db.Close()
		if err := migrations.Migrate(ctx, db); err != nil {
			return err
		}
		opts.BatchStore = batch.NewPGStore(db)
	}
	if demo && (cfg.Auth.Enabled || cfg.Admin.Enabled) {
		store := ledger.NewMemStore()
		if err := seedDemo(ctx, store); err != nil {
			return err
		}
		if cfg.Admin.Enabled {
			if err := store.SeedTenant("demo", 10_000_000); err != nil {
				return err
			}
			// Validate and publish the full topology in one mutation, even when
			// the first configured upstream is disabled.
			seeds := cfg.UpstreamSeeds()
			if _, err := store.UpsertUpstream(ctx, &pb.UpsertUpstreamRequest{Upstream: seeds[0], SeedIfEmpty: seeds[1:]}); err != nil {
				return err
			}
		}
		opts.Store = store
	}
	gateway, err := proxy.NewServerWithOptions(cfg, log, opts)
	if err != nil {
		return err
	}
	ln, err := net.Listen("tcp", cfg.Server.ListenAddr)
	if err != nil {
		_ = gateway.Shutdown(context.Background())
		return err
	}
	go func() { exited <- gateway.Serve(ln) }()
	log.Info("gateway listening", "addr", ln.Addr().String())
	if mockAddr != "" && !cfg.Auth.Enabled {
		fmt.Printf("curl -N http://%s/v1/chat/completions -H 'Content-Type: application/json' -d '%s'\n", ln.Addr(), `{"model":"mock-gpt","messages":[{"role":"user","content":"hello"}],"stream":true}`)
	}
	select {
	case <-ctx.Done():
		log.Info("draining gateway", "timeout", cfg.Server.ShutdownDrainTimeout)
	case err = <-exited:
	}
	return errors.Join(err, gateway.Shutdown(context.Background()))
}
