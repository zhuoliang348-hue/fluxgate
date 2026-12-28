package router

import (
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fluxgate/fluxgate/internal/adapter"
	cb "github.com/fluxgate/fluxgate/internal/circuitbreaker"
	"github.com/fluxgate/fluxgate/internal/config"
)

func upstream(name string, priority, weight int) *Upstream {
	return &Upstream{Config: config.UpstreamConfig{Name: name, Priority: priority, Weight: weight, Models: []string{"z", "m", "m"}}, Breaker: cb.New(cb.DefaultConfig(), nil)}
}

func TestSmoothWeightsAndModels(t *testing.T) {
	cfg := config.Defaults().Routing
	cfg.Strategy = "weighted_rr"
	a, b := upstream("a", 0, 3), upstream("b", 0, 1)
	r := New(cfg, []*Upstream{a, b})
	if names := r.Models(); !slices.Equal(names, []string{"m", "z"}) {
		t.Fatal(names)
	}
	for _, model := range []string{"m", "z"} {
		var sequence string
		for range 8 {
			l, err := r.Select(model, nil)
			if err != nil {
				t.Fatal(err)
			}
			sequence += l.Upstream.Config.Name
			l.Finish(cb.OutcomeSuccess, 1)
		}
		if sequence != "aabaaaba" {
			t.Fatal(sequence)
		}
	}
	_, err := r.Select("unknown", nil)
	if e := adapter.AsProviderError(err); e.StatusCode != 404 || e.Code != "model_not_found" {
		t.Fatal(e)
	}
}

func TestPriorityExclusionAndReservedProbes(t *testing.T) {
	now := time.Now()
	cfg := config.Defaults()
	cfg.CircuitBreaker.ConsecutiveFailures = 1
	cfg.CircuitBreaker.HalfOpenMaxProbes = 1
	a, b := upstream("a", 0, 1), upstream("b", 1, 1)
	a.Breaker = cb.New(cfg.CircuitBreaker, func() time.Time { return now })
	r := New(cfg.Routing, []*Upstream{b, a})
	pick := func(want *Upstream, exclude map[string]struct{}) *Lease {
		t.Helper()
		l, err := r.Select("m", exclude)
		if err != nil || l.Upstream != want {
			t.Fatal(l, err)
		}
		return l
	}
	pick(b, map[string]struct{}{"a": {}}).Finish(cb.OutcomeIgnored, 0)
	pick(a, nil).Finish(cb.OutcomeFailure, 0)
	pick(b, nil).Finish(cb.OutcomeSuccess, 1)
	_, err := r.Select("m", map[string]struct{}{"b": {}})
	if e := adapter.AsProviderError(err); e.StatusCode != 503 || e.Code != "all_upstreams_unavailable" {
		t.Fatal(e)
	}
	now = now.Add(cfg.CircuitBreaker.OpenTimeout)
	p := pick(a, nil)
	if a.Breaker.Snapshot().InFlightProbes != 1 {
		t.Fatal("missing probe")
	}
	pick(b, nil).Finish(cb.OutcomeSuccess, 1)
	p.Finish(cb.OutcomeIgnored, 0)
	pick(a, nil).Finish(cb.OutcomeCanceled, 0)
	if a.Breaker.Snapshot().InFlightProbes != 0 {
		t.Fatal("probe leak")
	}
}

func TestEWMASamplesAndColdStart(t *testing.T) {
	cfg := config.Defaults().Routing
	a, b, c := upstream("a", 0, 1), upstream("b", 0, 1), upstream("c", 0, 1)
	r := New(cfg, []*Upstream{a, b, c})
	if _, ok := a.EWMA(); ok {
		t.Fatal("unexpected measurement")
	}
	for _, ms := range []int{10, 20} {
		l, _ := r.Select("m", map[string]struct{}{"b": {}, "c": {}})
		l.Finish(cb.OutcomeSuccess, time.Duration(ms)*time.Millisecond)
		l.Finish(cb.OutcomeSuccess, time.Second)
	}
	if ms, ok := a.EWMA(); !ok || ms != 13 {
		t.Fatal(ms)
	}
	l, _ := r.Select("m", map[string]struct{}{"a": {}, "c": {}})
	l.Finish(cb.OutcomeSuccess, 130*time.Millisecond)
	counts := map[*Upstream]int{}
	for range 200 {
		l, _ := r.Select("m", nil)
		counts[l.Upstream]++
		l.Finish(cb.OutcomeIgnored, 0)
	}
	// Unsampled c uses the group median (71.5ms).
	if counts[a] < 150 || counts[b] < 10 || counts[c] < 25 {
		t.Fatal(counts)
	}
	if effective(1, 0, 1) != 1 {
		t.Fatal("floor ignored")
	}
}

func TestConcurrentSelect(t *testing.T) {
	a, b := upstream("a", 0, 1), upstream("b", 0, 1)
	r := New(config.Defaults().Routing, []*Upstream{a, b})
	var wg sync.WaitGroup
	var n atomic.Int32
	for range 100 {
		wg.Go(func() {
			l, err := r.Select("m", nil)
			if err != nil {
				t.Error(err)
				return
			}
			if l.Upstream == a {
				n.Add(1)
			}
			l.Finish(cb.OutcomeSuccess, time.Millisecond)
		})
	}
	wg.Wait()
	if n.Load() != 50 {
		t.Fatal(n.Load())
	}
}

func TestPriorityGroupFallback(t *testing.T) {
	a, b, c := upstream("a", 0, 1), upstream("b", 0, 1), upstream("c", 1, 20)
	cfg := config.Defaults()
	cfg.CircuitBreaker.ConsecutiveFailures = 1
	for _, u := range []*Upstream{a, b} {
		u.Breaker = cb.New(cfg.CircuitBreaker, nil)
	}
	r := New(cfg.Routing, []*Upstream{a, c, b})
	for _, want := range []*Upstream{a, b, c} {
		l, err := r.Select("m", nil)
		if err != nil || l.Upstream != want {
			t.Fatal(l, err)
		}
		l.Finish(cb.OutcomeFailure, 0)
	}
	l, err := r.Select("m", map[string]struct{}{"a": {}, "b": {}})
	if err != nil || l.Upstream != c {
		t.Fatal(l, err)
	}
	l.Finish(cb.OutcomeIgnored, 0)
}

func BenchmarkSelectFinish(b *testing.B) {
	for _, strategy := range []string{"ewma", "weighted_rr"} {
		b.Run(strategy, func(b *testing.B) {
			cfg := config.Defaults().Routing
			cfg.Strategy = strategy
			r := New(cfg, []*Upstream{upstream("a", 0, 3), upstream("b", 0, 1), upstream("c", 1, 1)})
			b.ReportAllocs()
			for b.Loop() {
				l, err := r.Select("m", nil)
				if err != nil {
					b.Fatal(err)
				}
				l.Finish(cb.OutcomeSuccess, 5*time.Millisecond)
			}
		})
	}
}
