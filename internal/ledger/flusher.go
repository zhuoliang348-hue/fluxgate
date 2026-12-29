package ledger

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"
)

var ErrClosed = errors.New("usage flusher closed")

const DefaultReservationTTL = 5 * time.Minute

type FlushConfig struct {
	ReservationTTL      time.Duration `yaml:"reservation_ttl"`
	BatchReservationTTL time.Duration `yaml:"batch_reservation_ttl"`
	ReaperInterval      time.Duration `yaml:"reaper_interval"`
	ReaperBatchSize     int           `yaml:"reaper_batch_size"`
	QueueSize           int           `yaml:"queue_size"`
	BatchSize           int           `yaml:"batch_size"`
	FlushInterval       time.Duration `yaml:"flush_interval"`
}

func DefaultFlushConfig() FlushConfig {
	return FlushConfig{
		QueueSize: 4096, BatchSize: 64, FlushInterval: 500 * time.Millisecond,
		ReservationTTL: DefaultReservationTTL, BatchReservationTTL: 15 * time.Minute,
		ReaperInterval: 30 * time.Second, ReaperBatchSize: 100,
	}
}

type Flusher struct {
	sink    Sink
	queue   chan queuedEvent
	done    chan struct{}
	mu      sync.Mutex
	closed  bool
	writers sync.WaitGroup
	err     error // published by closing done
}

type queuedEvent struct {
	event    *UsageEvent
	finalize func(context.Context, *UsageEvent) error
}

func NewFlusher(sink Sink, c FlushConfig) *Flusher {
	f := &Flusher{sink: sink, queue: make(chan queuedEvent, c.QueueSize), done: make(chan struct{})}
	go f.run(c)
	return f
}

// Enqueue transfers ownership. Backpressure bounds memory without silently
// discarding accepted requests. Do not hold the admission lock while blocked.
func (f *Flusher) Enqueue(ctx context.Context, e *UsageEvent) error {
	return f.EnqueuePending(ctx, e, nil)
}

// EnqueuePending retries an ambiguous terminal RPC before persisting its
// event. The callback owns only immutable billing data, never HTTP state.
func (f *Flusher) EnqueuePending(ctx context.Context, e *UsageEvent, finalize func(context.Context, *UsageEvent) error) error {
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return ErrClosed
	}
	f.writers.Add(1)
	f.mu.Unlock()
	defer f.writers.Done()
	select {
	case f.queue <- queuedEvent{e, finalize}:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func retry(fn func(context.Context) error) error {
	var err error
	for i := range 4 {
		if i > 0 {
			time.Sleep((10 * time.Millisecond) << (i - 1))
		}
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = fn(ctx)
		cancel()
		if err == nil {
			break
		}
	}
	return err
}

func (f *Flusher) Shutdown(ctx context.Context) error {
	f.mu.Lock()
	if !f.closed {
		f.closed = true
		go func() { f.writers.Wait(); close(f.queue) }()
	}
	f.mu.Unlock()
	select {
	case <-f.done:
		return f.err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *Flusher) run(c FlushConfig) {
	defer close(f.done)
	timer := time.NewTicker(c.FlushInterval)
	defer timer.Stop()
	batch := make([]*UsageEvent, 0, c.BatchSize)
	flush := func() {
		if len(batch) == 0 {
			return
		}
		err := retry(func(ctx context.Context) error {
			_, err := f.sink.IngestUsageBatch(ctx, batch)
			return err
		})
		if err != nil && f.err == nil {
			f.err = err
		}
		clear(batch)
		batch = batch[:0]
	}
	for {
		select {
		case e, ok := <-f.queue:
			if !ok {
				flush()
				return
			}
			if e.finalize != nil {
				err := retry(func(ctx context.Context) error { return e.finalize(ctx, e.event) })
				if err != nil {
					e.event.ErrorCode = "quota_finalization_failed"
					if f.err == nil {
						f.err = fmt.Errorf("finalize %s: %w", e.event.RequestId, err)
					}
				}
			}
			batch = append(batch, e.event)
			if len(batch) >= c.BatchSize {
				flush()
			}
		case <-timer.C:
			flush()
		}
	}
}
