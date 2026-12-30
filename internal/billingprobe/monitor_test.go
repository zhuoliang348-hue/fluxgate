package billingprobe

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/config"
	"go.uber.org/goleak"
)

const okBody = `{"is_available":true,"balance_infos":[{"currency":"CNY","total_balance":"12.50"}]}`

func BenchmarkM8Snapshots(b *testing.B) {
	m := NewMonitor(Options{})
	m.UpdateUpstreams([]config.UpstreamConfig{{Name: "deep", BillingProvider: "deepseek"}, {Name: "ali", BillingProvider: "aliyun_bss"}})
	for _, e := range m.entries {
		e.snapshot.Status = StatusOK
		e.snapshot.Details = []BalanceDetail{{Currency: "CNY", TotalBalance: 12.5}}
	}
	b.ReportAllocs()
	for b.Loop() {
		m.Snapshots()
	}
}

func TestM8SingleFlight(t *testing.T) {
	defer goleak.VerifyNone(t)
	var hits, scheduled atomic.Int32
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		<-release
		io.WriteString(w, okBody)
	}))
	defer srv.Close()
	defer unblock()
	// Each caller reads the clock under the monitor lock before joining.
	// Hold the response until all ten callers have entered the critical section.
	all := make(chan struct{})
	m := NewMonitor(Options{Now: func() time.Time {
		if scheduled.Add(1) == 10 {
			close(all)
		}
		return time.Now()
	}})
	m.UpdateUpstreams([]config.UpstreamConfig{{Name: "ds", BillingProvider: "deepseek", BaseURL: srv.URL, APIKey: "test"}})
	var wg sync.WaitGroup
	for range 10 {
		wg.Go(func() {
			s := m.Refresh(t.Context(), true)
			if len(s) != 1 || s[0].Balance != 12.5 {
				t.Error("not shared")
			}
		})
	}
	select {
	case <-time.After(3 * time.Second):
		unblock()
		wg.Wait()
		t.Fatal("refresh blocked on I/O under lock")
	case <-all:
	}
	if m.Snapshots()[0].CheckedAtUnixMS != 0 {
		t.Fatal("published before completion")
	}
	unblock()
	wg.Wait()
	m.Wait()
	if hits.Load() != 1 {
		t.Fatal(hits.Load())
	}
}

func TestM8InFlightRotationAndDeletion(t *testing.T) {
	defer goleak.VerifyNone(t)
	first := make(chan struct{})
	release := make(chan struct{})
	unblock := sync.OnceFunc(func() { close(release) })
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") == "Bearer old" {
			close(first)
			<-release
			w.WriteHeader(401)
			return
		}
		io.WriteString(w, okBody)
	}))
	defer srv.Close()
	defer unblock()
	m := NewMonitor(Options{CacheTTL: time.Hour})
	u := config.UpstreamConfig{Name: "ds", BillingProvider: "deepseek", BaseURL: srv.URL, APIKey: "old"}
	m.UpdateUpstreams([]config.UpstreamConfig{u})
	m.Start(t.Context()) // PollInterval=0
	m.Wait()
	m.RefreshAsync(t.Context())
	select {
	case <-first:
	case <-time.After(3 * time.Second):
		t.Fatal("timeout")
	}
	u.APIKey = "new"
	m.UpdateUpstreams([]config.UpstreamConfig{u})
	if s := m.Refresh(t.Context(), false)[0]; s.Status != StatusOK {
		t.Fatal(s)
	}
	unblock()
	m.Wait()
	if m.Snapshots()[0].Balance != 12.5 {
		t.Fatal("stale result replaced the new target")
	}
	m.UpdateUpstreams(nil)
	if len(m.Snapshots()) > 0 {
		t.Fatal("deleted series")
	}
}

func TestM8PollTimeoutAndCancel(t *testing.T) {
	defer goleak.VerifyNone(t)
	var hits atomic.Int32
	started := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch hits.Add(1) {
		case 1:
			io.WriteString(w, okBody)
			return
		case 3:
			close(started)
		}
		<-r.Context().Done()
	}))
	defer srv.Close()
	u := config.UpstreamConfig{Name: "ds", BillingProvider: "deepseek", BillingEndpoint: srv.URL, APIKey: "test"}
	m := NewMonitor(Options{PollInterval: 10 * time.Millisecond, Timeout: 100 * time.Millisecond})
	m.UpdateUpstreams([]config.UpstreamConfig{u})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	m.Start(ctx)
	m.Start(ctx)
	select {
	case <-started:
	case <-time.After(4 * time.Second):
		t.Fatal("no retry")
	}
	cancel()
	m.Wait()
	if s := m.Snapshots()[0]; s.Status != StatusError || s.Error != "request_failed" || s.LowBalance {
		t.Fatal(s)
	}
	if m.Refresh(ctx, true)[0].Available || hits.Load() != 3 {
		t.Fatal("unexpected request after cancel")
	}
}
