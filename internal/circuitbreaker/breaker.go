// Package circuitbreaker implements a per-upstream, time-bucket circuit breaker.
package circuitbreaker

import (
	"errors"
	"sync"
	"time"
)

type Config struct {
	Enabled                  bool          `yaml:"enabled"`
	Window                   time.Duration `yaml:"window"`
	Buckets                  int           `yaml:"buckets"`
	MinRequests              int           `yaml:"min_requests"`
	FailureRateThreshold     float64       `yaml:"failure_rate_threshold"`
	ConsecutiveFailures      int           `yaml:"consecutive_failures"`
	OpenTimeout              time.Duration `yaml:"open_timeout"`
	HalfOpenMaxProbes        int           `yaml:"half_open_max_probes"`
	HalfOpenSuccessThreshold int           `yaml:"half_open_success_threshold"`
	SlowCallThreshold        time.Duration `yaml:"slow_call_threshold"`
}

func DefaultConfig() Config {
	return Config{Enabled: true, Window: 10 * time.Second, Buckets: 10, MinRequests: 10, FailureRateThreshold: 0.5,
		ConsecutiveFailures: 5, OpenTimeout: 15 * time.Second, HalfOpenMaxProbes: 3, HalfOpenSuccessThreshold: 2}
}

type Clock func() time.Time
type State string

const (
	Closed   State = "closed"
	Open     State = "open"
	HalfOpen State = "half_open"
)

type Outcome uint8

const (
	OutcomeSuccess Outcome = iota
	OutcomeFailure
	OutcomeIgnored
	OutcomeCanceled
)

var ErrOpen = errors.New("circuit breaker open")

type Snapshot struct {
	State                               State
	WindowRequests, WindowFailures      int
	FailureRate                         float64
	ConsecutiveFailures, InFlightProbes int
	OpenUntil                           time.Time
}

type bucket struct{ requests, failures int }

type Breaker struct {
	mu         sync.Mutex
	cfg        Config
	now        Clock
	stats      Snapshot
	generation uint64
	successes  int
	buckets    []bucket
	width      time.Duration
	start      time.Time
	index      int
}

// New expects validated settings. Each instance protects one upstream.
func New(cfg Config, now Clock) *Breaker {
	if now == nil {
		now = time.Now
	}
	b := &Breaker{cfg: cfg, now: now, stats: Snapshot{State: Closed}}
	if cfg.Enabled {
		b.start = now()
		b.width = cfg.Window / time.Duration(cfg.Buckets)
		b.buckets = make([]bucket, cfg.Buckets)
	}
	return b
}

// advance runs under mu. Totals are maintained incrementally, including
// when the clock jumps over multiple buckets between requests.
func (b *Breaker) advance(now time.Time) {
	if b.stats.State == Open && !now.Before(b.stats.OpenUntil) {
		b.stats.State = HalfOpen
	}
	steps := int(now.Sub(b.start) / b.width)
	if steps <= 0 {
		return
	}
	b.start = b.start.Add(time.Duration(steps) * b.width)
	for range min(steps, len(b.buckets)) {
		b.index = (b.index + 1) % len(b.buckets)
		old := &b.buckets[b.index]
		b.stats.WindowRequests -= old.requests
		b.stats.WindowFailures -= old.failures
		*old = bucket{}
	}
}

func (b *Breaker) Snapshot() Snapshot {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.cfg.Enabled {
		b.advance(b.now())
	}
	s := b.stats
	if s.WindowRequests > 0 {
		s.FailureRate = float64(s.WindowFailures) / float64(s.WindowRequests)
	}
	return s
}

// Availability is a scheduling hint. Only Allow reserves a probe slot.
func (b *Breaker) Availability() (State, bool) {
	if !b.cfg.Enabled {
		return Closed, true
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	b.advance(b.now())
	return b.stats.State, b.available()
}

func (b *Breaker) Available() bool {
	_, ok := b.Availability()
	return ok
}

func (b *Breaker) available() bool {
	return b.stats.State == Closed || (b.stats.State == HalfOpen && b.stats.InFlightProbes < b.cfg.HalfOpenMaxProbes)
}

type Ticket struct {
	once       sync.Once
	b          *Breaker
	generation uint64
	probe      bool
	start      time.Time
}

func (b *Breaker) Allow() (*Ticket, error) {
	if !b.cfg.Enabled {
		return &Ticket{}, nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	b.advance(now)
	if !b.available() {
		return nil, ErrOpen
	}
	t := &Ticket{b: b, generation: b.generation, probe: b.stats.State == HalfOpen, start: now}
	if t.probe {
		b.stats.InFlightProbes++
	}
	return t, nil
}

func (t *Ticket) Finish(outcome Outcome) {
	if t.b == nil {
		return
	}
	t.once.Do(func() { t.b.finish(t, outcome) })
}

func (b *Breaker) finish(t *Ticket, outcome Outcome) {
	b.mu.Lock()
	defer b.mu.Unlock()
	// A late completion releases its own slot, but cannot change a newer
	// generation's state. Outstanding probes still count against the cap.
	if t.probe {
		b.stats.InFlightProbes--
	}
	if b.generation != t.generation || outcome == OutcomeIgnored || outcome == OutcomeCanceled {
		return
	}
	now := b.now()
	b.advance(now)
	failed := outcome == OutcomeFailure || (b.cfg.SlowCallThreshold > 0 && now.Sub(t.start) > b.cfg.SlowCallThreshold)
	if t.probe {
		if failed {
			b.trip(now)
			return
		}
		b.successes++
		if b.successes >= b.cfg.HalfOpenSuccessThreshold {
			b.generation++
			b.stats = Snapshot{State: Closed, InFlightProbes: b.stats.InFlightProbes}
			clear(b.buckets)
			b.start = now
		}
		return
	}
	slot := &b.buckets[b.index]
	slot.requests++
	b.stats.WindowRequests++
	if failed {
		slot.failures++
		b.stats.WindowFailures++
		b.stats.ConsecutiveFailures++
	} else {
		b.stats.ConsecutiveFailures = 0
	}
	if b.stats.ConsecutiveFailures >= b.cfg.ConsecutiveFailures ||
		(b.stats.WindowRequests >= b.cfg.MinRequests && float64(b.stats.WindowFailures)/float64(b.stats.WindowRequests) >= b.cfg.FailureRateThreshold) {
		b.trip(now)
	}
}

func (b *Breaker) trip(now time.Time) {
	b.generation++
	b.stats.State = Open
	b.stats.OpenUntil = now.Add(b.cfg.OpenTimeout)
	b.successes = 0
}
