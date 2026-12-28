package router

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/fluxgate/fluxgate/internal/adapter"
	"github.com/fluxgate/fluxgate/internal/config"
)

func TestConfiguredFailover(t *testing.T) {
	c, err := config.Load("../../configs/gateway.example.yaml")
	if err != nil {
		t.Fatal(err)
	}
	var status atomic.Int32
	status.Store(500)
	for n := range c.Upstreams {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if n == 0 {
				w.WriteHeader(int(status.Load()))
				return
			}
			io.WriteString(w, `{"id":"backup","choices":[]}`)
		}))
		t.Cleanup(srv.Close)
		c.Upstreams[n].BaseURL = srv.URL
	}
	r, clients := Configured(c, nil)
	for _, client := range clients {
		defer client.CloseIdleConnections()
	}
	req := &adapter.ChatRequest{Model: "mock-gpt"}
	meta, resp, err := r.Complete(t.Context(), req)
	if err != nil || meta.Attempts != 2 || meta.Upstream != "backup" || resp.ID != "backup" {
		t.Fatal(meta, resp, err)
	}
	status.Store(400)
	meta, _, err = r.Complete(t.Context(), req)
	if adapter.AsProviderError(err).StatusCode != 400 || meta.Attempts != 1 {
		t.Fatal(meta, err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if _, _, err = r.Complete(canceled, req); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, _, err = r.Complete(t.Context(), &adapter.ChatRequest{Model: "bad"}); adapter.AsProviderError(err).StatusCode != 404 {
		t.Fatal(err)
	}
	if _, err = r.Attempts(t.Context(), 2, req, func(*Lease, AttemptInfo) error { return context.Canceled }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
