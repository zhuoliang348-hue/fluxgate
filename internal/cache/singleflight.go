package cache

import (
	"context"
	"sync"
)

type flight struct {
	waiters    int
	done       chan struct{}
	cancel     context.CancelFunc
	result     Result
	err        error
	panicValue any
}

// Group's zero value is ready for use. Results are immutable after publication.
type Group struct {
	mu    sync.Mutex
	calls map[string]*flight
}

func (g *Group) Waiters(key string) int {
	g.mu.Lock()
	defer g.mu.Unlock()
	if f := g.calls[key]; f != nil {
		return f.waiters
	}
	return 0
}

func (g *Group) Do(ctx context.Context, key string, fn Loader) (Result, error) {
	return g.do(ctx, key, false, fn)
}

func (g *Group) do(ctx context.Context, key string, track bool, fn Loader) (Result, error) {
	if err := ctx.Err(); err != nil {
		return Result{}, err
	}
	g.mu.Lock()
	f := g.calls[key]
	leader := f == nil
	if leader {
		if g.calls == nil {
			g.calls = make(map[string]*flight)
		}
		// Keep trace values but never inherit the first caller's deadline.
		shared, cancel := context.WithCancel(context.WithoutCancel(ctx))
		f = &flight{done: make(chan struct{}), cancel: cancel}
		g.calls[key] = f
		go g.run(shared, key, f, fn)
	}
	f.waiters++
	g.mu.Unlock()
	select {
	case <-ctx.Done():
		g.mu.Lock()
		f.waiters--
		if f.waiters == 0 && g.calls[key] == f {
			// A later caller must never join an already canceled flight.
			delete(g.calls, key)
			f.cancel()
		}
		g.mu.Unlock()
		if track && leader {
			<-f.done
			return f.result, ctx.Err()
		}
		return Result{}, ctx.Err()
	case <-f.done:
		if err := ctx.Err(); err != nil {
			if track && leader {
				return f.result, err
			}
			return Result{}, err
		}
		if f.panicValue != nil {
			panic(f.panicValue)
		}
		result := f.result
		if !leader {
			result.Attempts = 0
		}
		return result, f.err
	}
}

func (g *Group) run(ctx context.Context, key string, f *flight, fn Loader) {
	defer func() {
		// Re-panic in the waiting handlers, where the HTTP recovery middleware
		// can handle it. A panic in this goroutine must not terminate the gateway.
		f.panicValue = recover()
		f.cancel()
		g.mu.Lock()
		if g.calls[key] == f {
			delete(g.calls, key)
		}
		close(f.done)
		g.mu.Unlock()
	}()
	f.result, f.err = fn(ctx)
}
