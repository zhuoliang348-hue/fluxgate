// Package ratelimit implements continuous, dual token buckets per API key.
package ratelimit

import (
	"context"
	"embed"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed lua/*.lua
var scripts embed.FS

func script(name string) string {
	data, err := scripts.ReadFile("lua/" + name + ".lua")
	if err != nil {
		panic(err)
	}
	return string(data)
}

var consume, reconcile = script("consume"), script("reconcile")

const (
	LocalFallback       = "local_fallback"
	FailOpen            = "fail_open"
	FailClosed          = "fail_closed"
	unit          int64 = 60000
)

type Decision struct {
	Allowed                                          bool
	Reason                                           string
	RetryAfterMS, RemainingRequests, RemainingTokens int64
	Local                                            bool
	id                                               string
	rpm, tpm, estimate                               int64
}

type bucket struct{ r, t, ms int64 }
type Limiter struct {
	db        redis.Scripter
	mode      string
	timeout   time.Duration
	clock     func() time.Time
	mu        sync.Mutex
	buckets   map[string]bucket
	nextSweep int64
}

func New(db redis.Scripter, mode string, timeout time.Duration, clock func() time.Time) *Limiter {
	return &Limiter{db: db, mode: mode, timeout: timeout, clock: clock, buckets: make(map[string]bucket)}
}

func (l *Limiter) timestamp() any {
	if l.clock == nil {
		return "" // use Redis TIME across replicas
	}
	return l.clock().UnixMilli()
}

func (l *Limiter) Consume(ctx context.Context, id string, rpm, tpm, estimate int64) Decision {
	d := Decision{id: "fluxgate:limit:" + id, rpm: rpm, tpm: tpm, estimate: estimate}
	if rpm == 0 && tpm == 0 {
		return Decision{Allowed: true}
	}
	if l.db != nil {
		ctx, cancel := context.WithTimeout(ctx, l.timeout)
		defer cancel()
		// EVAL rather than EVALSHA + NOSCRIPT fallback guarantees one round trip even cold.
		v, err := l.db.Eval(ctx, consume, []string{d.id}, rpm, tpm, estimate, l.timestamp()).Slice()
		if err == nil {
			d.Reason = v[0].(string)
			d.RetryAfterMS = v[1].(int64)
			d.RemainingRequests = v[2].(int64)
			d.RemainingTokens = v[3].(int64)
			d.Allowed = d.Reason == ""
			return d
		}
	}
	switch l.mode {
	case FailOpen:
		return Decision{Allowed: true}
	case FailClosed:
		return Decision{Reason: "redis", RetryAfterMS: 1000}
	default:
		return l.local(d, false, 0)
	}
}

// A fallback admission must reconcile in the same process even if Redis recovers.
func (l *Limiter) Reconcile(ctx context.Context, d Decision, actual int64) error {
	if !d.Allowed || d.tpm == 0 || d.estimate == actual {
		return nil
	}
	delta := max(-d.tpm, min(d.tpm, d.estimate-max(0, actual)))
	if d.Local {
		l.local(d, true, delta)
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, l.timeout)
	defer cancel()
	return l.db.Eval(ctx, reconcile, []string{d.id}, d.rpm, d.tpm, delta, l.timestamp()).Err()
}

func (l *Limiter) local(d Decision, adjust bool, delta int64) Decision {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := time.Now().UnixMilli()
	if l.clock != nil {
		now = l.clock().UnixMilli()
	}
	if now >= l.nextSweep {
		for k, b := range l.buckets {
			if now-b.ms >= 2*unit {
				delete(l.buckets, k)
			}
		}
		l.nextSweep = now + unit
	}
	b, ok := l.buckets[d.id]
	if !ok {
		b = bucket{d.rpm * unit, d.tpm * unit, now}
	}
	now = max(now, b.ms)
	elapsed := min(unit, now-b.ms)
	b.r = min(d.rpm*unit, b.r+elapsed*d.rpm)
	b.t = min(d.tpm*unit, b.t+elapsed*d.tpm)
	b.ms = now
	d.Local = true
	if adjust {
		b.t = max(0, min(d.tpm*unit, b.t+delta*unit))
		l.buckets[d.id] = b
		return d
	}
	if d.rpm > 0 && b.r < unit {
		d.Reason = "rpm"
		d.RetryAfterMS = (unit - b.r + d.rpm - 1) / d.rpm
	}
	if d.tpm > 0 && b.t < d.estimate*unit {
		if d.Reason == "" {
			d.Reason = "tpm"
		}
		d.RetryAfterMS = max(d.RetryAfterMS, (d.estimate*unit-b.t+d.tpm-1)/d.tpm)
	}
	d.Allowed = d.Reason == ""
	if d.Allowed {
		b.r = max(0, b.r-unit)
		b.t = max(0, b.t-d.estimate*unit)
		l.buckets[d.id] = b
	}
	d.RemainingRequests, d.RemainingTokens = b.r/unit, b.t/unit
	return d
}
