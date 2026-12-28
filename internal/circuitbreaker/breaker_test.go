package circuitbreaker

import (
	"sync"
	"testing"
	"time"
)

func allow(t *testing.T, b *Breaker) *Ticket {
	t.Helper()
	ticket, err := b.Allow()
	if err != nil {
		t.Fatal(err, b.Snapshot())
	}
	return ticket
}

func TestWindowAndRate(t *testing.T) {
	now := time.Unix(0, 0)
	cfg := DefaultConfig()
	cfg.MinRequests = 4
	b := New(cfg, func() time.Time { return now })
	allow(t, b).Finish(OutcomeFailure)
	now = now.Add(time.Second)
	allow(t, b).Finish(OutcomeSuccess)
	allow(t, b).Finish(OutcomeFailure)
	if s := b.Snapshot(); s.State != Closed || s.WindowRequests != 3 || s.WindowFailures != 2 || s.ConsecutiveFailures != 1 {
		t.Fatal(s)
	}
	now = now.Add(9 * time.Second)
	if s := b.Snapshot(); s.WindowRequests != 2 || s.WindowFailures != 1 || s.FailureRate != 0.5 {
		t.Fatal(s)
	}
	allow(t, b).Finish(OutcomeSuccess)
	allow(t, b).Finish(OutcomeFailure)
	if s := b.Snapshot(); s.State != Open || s.WindowRequests != 4 || s.FailureRate != 0.5 || s.OpenUntil != now.Add(cfg.OpenTimeout) {
		t.Fatal(s)
	}
	now = now.Add(time.Hour)
	if s := b.Snapshot(); s.State != HalfOpen || s.WindowRequests != 0 || s.FailureRate != 0 {
		t.Fatal(s)
	}
}

func TestThreeStatesAndStaleTickets(t *testing.T) {
	now := time.Now()
	cfg := DefaultConfig()
	cfg.ConsecutiveFailures = 2
	b := New(cfg, func() time.Time { return now })
	stale := allow(t, b)
	for _, o := range []Outcome{OutcomeFailure, OutcomeIgnored, OutcomeCanceled, OutcomeFailure} {
		tx := allow(t, b)
		tx.Finish(o)
		tx.Finish(OutcomeSuccess)
	}
	stale.Finish(OutcomeSuccess)
	if s := b.Snapshot(); s.WindowRequests != 2 || s.WindowFailures != 2 || s.ConsecutiveFailures != 2 || b.Available() {
		t.Fatal(s)
	}
	now = now.Add(cfg.OpenTimeout - time.Nanosecond)
	if _, err := b.Allow(); err != ErrOpen {
		t.Fatal(err)
	}
	now = now.Add(time.Nanosecond)
	p1, p2, p3 := allow(t, b), allow(t, b), allow(t, b)
	if _, err := b.Allow(); err != ErrOpen || b.Available() {
		t.Fatal(err)
	}
	p2.Finish(OutcomeIgnored)
	p3.Finish(OutcomeCanceled)
	if s := b.Snapshot(); s.State != HalfOpen || s.InFlightProbes != 1 || !b.Available() {
		t.Fatal(s)
	}
	old := allow(t, b)
	p1.Finish(OutcomeSuccess)
	allow(t, b).Finish(OutcomeFailure)
	if s := b.Snapshot(); s.State != Open || s.OpenUntil != now.Add(cfg.OpenTimeout) {
		t.Fatal(s)
	}
	now = now.Add(cfg.OpenTimeout)
	allow(t, b).Finish(OutcomeSuccess)
	old.Finish(OutcomeSuccess)
	if s := b.Snapshot(); s.State != HalfOpen || s.InFlightProbes != 0 {
		t.Fatal(s)
	}
	allow(t, b).Finish(OutcomeSuccess)
	if s := b.Snapshot(); s != (Snapshot{State: Closed}) {
		t.Fatal(s)
	}
}

func TestSlowAndDisabled(t *testing.T) {
	now := time.Now()
	cfg := DefaultConfig()
	cfg.SlowCallThreshold = time.Second
	cfg.ConsecutiveFailures = 1
	b := New(cfg, func() time.Time { return now })
	tx := allow(t, b)
	now = now.Add(time.Second)
	tx.Finish(OutcomeSuccess)
	if s := b.Snapshot(); s.WindowFailures != 0 {
		t.Fatal(s)
	}
	tx = allow(t, b)
	now = now.Add(time.Second + 1)
	tx.Finish(OutcomeSuccess)
	if s := b.Snapshot(); s.State != Open || s.WindowFailures != 1 {
		t.Fatal(s)
	}
	cfg.Enabled = false
	b = New(cfg, nil)
	allow(t, b).Finish(OutcomeFailure)
	if !b.Available() || b.Snapshot() != (Snapshot{State: Closed}) {
		t.Fatal(b.Snapshot())
	}
}

func TestConcurrentProbeLimit(t *testing.T) {
	now := time.Now()
	cfg := DefaultConfig()
	cfg.ConsecutiveFailures = 1
	b := New(cfg, func() time.Time { return now })
	allow(t, b).Finish(OutcomeFailure)
	now = now.Add(cfg.OpenTimeout)
	var wg sync.WaitGroup
	tickets := make(chan *Ticket, 100)
	for range 100 {
		wg.Go(func() {
			if tx, err := b.Allow(); err == nil {
				tickets <- tx
			} else if err != ErrOpen {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	close(tickets)
	if len(tickets) != cfg.HalfOpenMaxProbes || b.Snapshot().InFlightProbes != len(tickets) {
		t.Fatal(len(tickets), b.Snapshot())
	}
	for tx := range tickets {
		for range 10 {
			wg.Go(func() { tx.Finish(OutcomeCanceled) })
		}
	}
	wg.Wait()
	if s := b.Snapshot(); s.State != HalfOpen || s.InFlightProbes != 0 {
		t.Fatal(s)
	}
}

func BenchmarkAllowFinish(b *testing.B) {
	breaker := New(DefaultConfig(), nil)
	b.ReportAllocs()
	for b.Loop() {
		tx, err := breaker.Allow()
		if err != nil {
			b.Fatal(err)
		}
		tx.Finish(OutcomeSuccess)
	}
}
