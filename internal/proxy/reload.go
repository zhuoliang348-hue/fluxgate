package proxy

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"sync"
	"time"

	pb "github.com/fluxgate/fluxgate/api/proto/control/v1"
	"github.com/fluxgate/fluxgate/internal/adapter/openai"
	"github.com/fluxgate/fluxgate/internal/admin"
	"github.com/fluxgate/fluxgate/internal/config"
	"github.com/fluxgate/fluxgate/internal/control"
	"github.com/fluxgate/fluxgate/internal/ledger"
	"github.com/fluxgate/fluxgate/internal/observability"
	"github.com/fluxgate/fluxgate/internal/router"
	"github.com/fluxgate/fluxgate/internal/upstream"
)

type routerSnapshot struct {
	version        int64
	router         *router.Router
	models         []string
	clients        []*openai.Client
	upstreams      []config.UpstreamConfig
	maxAttempts    int
	reservationTTL time.Duration
}

func (s *Server) buildSnapshot(cfgs []config.UpstreamConfig, version int64, old *router.Router) *routerSnapshot {
	c := *s.config
	c.Upstreams = cfgs
	r, clients := router.ConfiguredWithReuse(&c, s.clock, s.upstreamOptions, old)
	ttl := c.Ledger.ReservationTTL
	for _, u := range cfgs {
		if u.IsEnabled() {
			ttl = max(ttl, u.Timeout)
		}
	}
	return &routerSnapshot{
		version: version, router: r, models: r.Models(), clients: clients, upstreams: cfgs,
		maxAttempts: c.Routing.MaxAttempts, reservationTTL: ttl,
	}
}

// ReloadUpstreams only serializes writers. Admission pins a single immutable
// topology for routing, cache namespace and reservation lifetime.
func (s *Server) ReloadUpstreams(cfgs []config.UpstreamConfig, version int64) error {
	s.reloadMu.Lock()
	defer s.reloadMu.Unlock()
	old := s.snapshot.Load()
	resolved, err := config.ResolveUpstreams(cfgs)
	if err != nil {
		return ledger.ErrInvalid
	}
	if version < old.version {
		return nil
	}
	next := s.buildSnapshot(resolved, version, old.router)
	s.snapshot.Store(next)
	s.metrics.UpdateTopology(next.models, next.router.Breakers())
	s.billing.UpdateUpstreams(next.upstreams)
	s.billing.RefreshAsync(s.billingCtx)
	for _, client := range old.clients {
		client.CloseIdleConnections()
	}
	return nil
}

func (s *Server) apply(list *pb.ListUpstreamsResponse) error {
	if len(list.Upstreams) == 0 {
		return nil
	}
	items := make([]config.UpstreamConfig, len(list.Upstreams))
	for i, u := range list.Upstreams {
		items[i] = upstream.FromRecord(u)
	}
	return s.ReloadUpstreams(items, list.Version)
}

func (s *Server) startAdmin(mux *http.ServeMux, log *slog.Logger) error {
	var store ledger.AdminStore
	if s.services != nil {
		store, _ = s.services.store.(ledger.AdminStore)
	}
	c := s.config
	if c.Admin.Enabled {
		if store == nil {
			return errors.New("admin requires an admin store")
		}
		h := admin.New(c.Admin.Token, store, admin.Hooks{
			Seeds:   c.UpstreamSeeds,
			Billing: s.billing,
			Current: func() admin.Topology {
				snap := s.snapshot.Load()
				return admin.Topology{Version: snap.version, Upstreams: snap.upstreams, Health: snap.router.Health}
			},
			Reload: s.apply,
			Invalidate: func(id string) {
				if s.services.auth != nil {
					s.services.auth.InvalidateKeyID(id)
				}
			},
		})
		if c.Admin.ListenAddr == "" {
			mux.Handle("/admin", h)
			mux.Handle("/admin/", h)
		} else {
			var err error
			s.adminListener, err = observability.StartAdmin(c.Admin.ListenAddr, h, c.Server.MaxHeaderBytes)
			if err != nil {
				return err
			}
		}
	}
	if store != nil && c.Control.SyncInterval > 0 {
		ctx, cancel := context.WithCancel(context.Background())
		var wg sync.WaitGroup
		wg.Go(func() {
			control.Watch(ctx, store, c.Control.SyncInterval, func() {
				if s.services.auth != nil {
					s.services.auth.InvalidateAll()
				}
			}, func(list *pb.ListUpstreamsResponse) error {
				if list.Version == s.snapshot.Load().version {
					return nil
				}
				return s.apply(list)
			}, func(error) { log.Warn("control synchronization failed") })
		})
		s.stopWatch = func() { cancel(); wg.Wait() }
	}
	return nil
}
