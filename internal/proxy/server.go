// Package proxy serves the synchronous and streaming gateway data plane.
package proxy

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/adapter/openai"
	"github.com/fluxgate/fluxgate/internal/batch"
	"github.com/fluxgate/fluxgate/internal/billingprobe"
	"github.com/fluxgate/fluxgate/internal/cache"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/observability"
	"github.com/fluxgate/fluxgate/internal/queue"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

type Options struct {
	Upstream      openai.Options
	SpanProcessor sdktrace.SpanProcessor
	BatchStore    batch.Store
	Queue         *queue.Queue
	Store         ledger.Store
	Clock         func() time.Time
	Cache         *cache.Cache
}

type Server struct {
	writeEvent              func(http.ResponseWriter, any) error
	tracing                 *observability.Tracing
	profiling, metricsAdmin *observability.Admin
	metrics                 *observability.Registry
	batches                 batch.Store
	queue                   *queue.Queue
	config                  *config.Config
	services                *services
	closeServices           func() error
	http                    *http.Server
	drainTimeout            time.Duration
	snapshot                atomic.Pointer[routerSnapshot]
	reloadMu                sync.Mutex
	upstreamOptions         openai.Options
	clock                   func() time.Time
	adminListener           *observability.Admin
	stopWatch               func()
	billing                 *billingprobe.Monitor
	billingCtx              context.Context
	stopBilling             context.CancelFunc

	cache       *cache.Cache
	requireZero bool

	// Admission and the transition to draining must be atomic with respect to
	// each other. The listener stays open for probes while existing chats finish.
	mu       sync.Mutex
	draining bool
	active   int
	drained  chan struct{}
}

func NewServer(c *config.Config, log *slog.Logger) (*Server, error) {
	return NewServerWithOptions(c, log, Options{})
}

func NewServerWithOptions(c *config.Config, log *slog.Logger, opts Options) (*Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	s := &Server{requireZero: c.Cache.RequireZeroTemp, drained: make(chan struct{}), drainTimeout: c.Server.ShutdownDrainTimeout}
	if err := s.configure(c, opts, log); err != nil {
		return nil, err
	}
	if c.Cache.Enabled {
		s.cache = opts.Cache
		if s.cache == nil {
			var store cache.Store = cache.NewLRU(c.Cache.MaxEntries, c.Cache.MaxBytes, opts.Clock)
			if s.services != nil && s.services.redis != nil {
				store = cache.NewTieredStoreWithTimeout(store, cache.NewRedisStore(s.services.redis), c.Cache.DefaultTTL, c.Redis.Timeout)
			}
			s.cache = cache.New(store, c.Cache.DefaultTTL)
		}
	}
	s.config, s.upstreamOptions, s.clock = c, opts.Upstream, opts.Clock
	initial := s.buildSnapshot(c.Upstreams, 0, nil)
	s.snapshot.Store(initial)
	s.writeEvent = writeEvent
	if opts.Upstream.DisableBufferReuse {
		s.writeEvent = writeUnpooled
	}

	mux := http.NewServeMux()
	if c.Batch.Enabled {
		if err := s.registerBatches(mux, c, opts); err != nil {
			_ = s.shutdownServices(context.Background())
			return nil, err
		}
	}
	var err error
	s.tracing, err = observability.NewTracing(context.Background(), c.Tracing, opts.SpanProcessor)
	if err != nil {
		_ = s.shutdownServices(context.Background())
		return nil, err
	}
	s.profiling, err = observability.StartPprof(c.Pprof)
	if err != nil {
		_ = s.tracing.Shutdown(context.Background())
		_ = s.shutdownServices(context.Background())
		return nil, err
	}
	s.metrics = observability.NewRegistry(initial.models, initial.router.Breakers(), s.queue)
	if c.Server.MetricsListenAddr == "" {
		mux.Handle("GET /metrics", s.metrics.MetricsHandler(c.Server.MetricsToken))
	} else {
		s.metricsAdmin, err = observability.StartProtectedMetrics(c.Server.MetricsListenAddr, s.metrics, c.Server.MetricsToken, c.Server.MaxHeaderBytes)
		if err != nil {
			_ = s.profiling.Shutdown(context.Background())
			_ = s.tracing.Shutdown(context.Background())
			_ = s.shutdownServices(context.Background())
			return nil, err
		}
	}
	b := c.UpstreamBilling
	s.billing = billingprobe.NewMonitor(billingprobe.Options{Timeout: b.Timeout, CacheTTL: b.CacheTTL, PollInterval: b.PollInterval})
	s.billing.UpdateUpstreams(initial.upstreams)
	s.metrics.SetBalanceSource(s.billing.Snapshots)
	s.billingCtx, s.stopBilling = context.WithCancel(context.Background())
	if err := s.startAdmin(mux, log); err != nil {
		s.stopBilling()
		_ = s.metricsAdmin.Shutdown(context.Background())
		_ = s.profiling.Shutdown(context.Background())
		_ = s.tracing.Shutdown(context.Background())
		_ = s.shutdownServices(context.Background())
		return nil, err
	}
	s.billing.Start(s.billingCtx)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(200) })
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		draining := s.draining
		s.mu.Unlock()
		if draining {
			w.WriteHeader(503)
			return
		}
		w.WriteHeader(200)
	})
	mux.HandleFunc("GET /v1/models", s.protect(s.listModels))
	mux.HandleFunc("POST /v1/chat/completions", s.protect(s.chat))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		status := 404
		switch r.URL.Path {
		case "/v1/models", "/v1/chat/completions", "/readyz", "/healthz":
			status = 405
		case "/metrics":
			if c.Server.MetricsListenAddr != "" {
				break
			}
			status = 405
		}
		fail(w, r, adapter.NewError(status, "invalid_request_error", "invalid_endpoint", http.StatusText(status)))
	})
	handler := s.tracing.HTTP(observability.RequestIDMiddleware(s.metrics.AccessLog(log, observability.PanicRecovery(log, mux))))
	s.http = &http.Server{Addr: c.Server.ListenAddr, MaxHeaderBytes: c.Server.MaxHeaderBytes, ReadHeaderTimeout: c.Server.ReadHeaderTimeout, IdleTimeout: c.Server.IdleTimeout, Handler: handler}
	return s, nil
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) { s.http.Handler.ServeHTTP(w, r) }

func (s *Server) Start() error {
	ln, err := net.Listen("tcp", s.http.Addr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

func (s *Server) Serve(ln net.Listener) error {
	err := s.http.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

func (s *Server) admit() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.draining {
		return false
	}
	s.active++
	return true
}

func (s *Server) finish() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.active--
	if s.draining && s.active == 0 {
		close(s.drained)
	}
}

func (s *Server) Shutdown(ctx context.Context) (err error) {
	s.mu.Lock()
	if !s.draining {
		s.draining = true
		if s.active == 0 {
			close(s.drained)
		}
	}
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(ctx, s.drainTimeout)
	defer cancel()
	defer func() {
		err = errors.Join(err, s.metricsAdmin.Shutdown(ctx), s.profiling.Shutdown(ctx), s.tracing.Shutdown(ctx))
	}()
	if s.stopWatch != nil {
		s.stopWatch()
	}
	s.stopBilling()
	defer s.billing.Wait()
	adminErr := s.adminListener.Shutdown(ctx)
	defer func() {
		err = errors.Join(err, adminErr)
		for _, client := range s.snapshot.Load().clients {
			client.CloseIdleConnections()
		}
	}()
	select {
	case <-s.drained:
		if err := s.http.Shutdown(ctx); err == nil {
			return s.shutdownServices(ctx)
		} else if ctx.Err() == nil {
			return errors.Join(err, s.shutdownServices(ctx))
		}
	case <-ctx.Done():
	}
	_ = s.http.Close()
	if s.services != nil {
		go func() { <-s.drained; _ = s.shutdownServices(context.Background()) }()
	}
	return ctx.Err()
}
