package observability

import (
	"context"
	"crypto/subtle"
	"errors"
	"net"
	"net/http"
	"net/http/pprof"
	"time"

	"github.com/fluxgate/fluxgate/internal/config"
)

// Admin owns a dedicated listener; the application never serves DefaultServeMux.
type Admin struct {
	server *http.Server
	done   chan struct{}
	err    error
}

func startAdmin(addr string, mux *http.ServeMux, maxHeaderBytes int) (*Admin, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	a := &Admin{server: &http.Server{Addr: ln.Addr().String(), MaxHeaderBytes: maxHeaderBytes, Handler: mux, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: 30 * time.Second}, done: make(chan struct{})}
	go func() {
		defer close(a.done)
		if err := a.server.Serve(ln); !errors.Is(err, http.ErrServerClosed) {
			a.err = err
		}
	}()
	return a, nil
}

func StartPprof(c config.PprofConfig) (*Admin, error) {
	if !c.Enabled {
		return nil, nil
	}
	if err := c.Validate(); err != nil {
		return nil, err
	}
	host, port, _ := net.SplitHostPort(c.ListenAddr)
	// Never resolve localhost through an externally controlled name service.
	if host == "localhost" {
		host = "127.0.0.1"
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /debug/pprof/", pprof.Index)
	mux.HandleFunc("GET /debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("GET /debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("GET /debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("GET /debug/pprof/trace", pprof.Trace)
	return startAdmin(net.JoinHostPort(host, port), mux, 65536)
}

func StartMetrics(addr string, m *Registry) (*Admin, error) {
	return StartProtectedMetrics(addr, m, "", 65536)
}

func (m *Registry) MetricsHandler(token string) http.Handler {
	h := m.Handler()
	if token == "" {
		return h
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v := r.Header.Values("Authorization")
		if len(v) != 1 || subtle.ConstantTimeCompare([]byte(v[0]), []byte("Bearer "+token)) != 1 {
			w.Header().Set("WWW-Authenticate", "Bearer")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		h.ServeHTTP(w, r)
	})
}

func StartProtectedMetrics(addr string, m *Registry, token string, maxHeaderBytes int) (*Admin, error) {
	if addr == "" {
		return nil, nil
	}
	mux := http.NewServeMux()
	mux.Handle("GET /metrics", m.MetricsHandler(token))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	return startAdmin(addr, mux, maxHeaderBytes)
}

func (a *Admin) Shutdown(ctx context.Context) error {
	if a == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	err := a.server.Shutdown(ctx)
	if err != nil {
		_ = a.server.Close()
	}
	<-a.done
	return errors.Join(err, a.err)
}
