// Package proxy serves the synchronous and streaming gateway data plane.
package proxy

import (
	"context"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/adapter/openai"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/httpapi"
	"github.com/fluxgate/fluxgate/internal/observability"
)

type route struct {
	name     string
	priority int
	provider adapter.Provider
}

type Server struct {
	http         *http.Server
	drainTimeout time.Duration
	routes       map[string]route
	models       []string
	clients      []*openai.Client

	// Admission and the transition to draining must be atomic with respect to
	// each other. The listener stays open for probes while existing chats finish.
	mu       sync.Mutex
	draining bool
	active   int
	drained  chan struct{}
}

func NewServer(c *config.Config, log *slog.Logger) (*Server, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	s := &Server{routes: make(map[string]route), drained: make(chan struct{}), drainTimeout: c.Server.ShutdownDrainTimeout}
	for _, u := range c.Upstreams {
		client := openai.New(u, c.Transport)
		s.clients = append(s.clients, client)
		for _, model := range u.Models {
			existing, ok := s.routes[model]
			if !ok {
				s.models = append(s.models, model)
			}
			if !ok || u.Priority < existing.priority {
				s.routes[model] = route{u.Name, u.Priority, client}
			}
		}
	}
	slices.Sort(s.models)
	mux := http.NewServeMux()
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
	mux.HandleFunc("GET /v1/models", func(w http.ResponseWriter, r *http.Request) { httpapi.WriteModels(w, s.models) })
	mux.HandleFunc("POST /v1/chat/completions", s.chat)
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		status := 404
		switch r.URL.Path {
		case "/v1/models", "/v1/chat/completions", "/readyz", "/healthz":
			status = 405
		}
		fail(w, r, adapter.NewError(status, "invalid_request_error", "invalid_endpoint", http.StatusText(status)))
	})
	handler := observability.RequestIDMiddleware(observability.AccessLog(log, observability.PanicRecovery(log, mux)))
	s.http = &http.Server{Addr: c.Server.ListenAddr, ReadHeaderTimeout: c.Server.ReadHeaderTimeout, IdleTimeout: c.Server.IdleTimeout, Handler: handler}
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

func (s *Server) Shutdown(ctx context.Context) error {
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
	for _, client := range s.clients {
		defer client.CloseIdleConnections()
	}
	select {
	case <-s.drained:
		if err := s.http.Shutdown(ctx); err == nil {
			return nil
		} else if ctx.Err() == nil {
			return err
		}
	case <-ctx.Done():
	}
	_ = s.http.Close()
	return ctx.Err()
}
