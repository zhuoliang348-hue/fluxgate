// Package cache implements the local response cache and shared miss handling.
package cache

import (
	"bytes"
	"container/list"
	"context"
	"sync"
	"time"
)

type Store interface {
	Get(ctx context.Context, key string) ([]byte, bool, error)
	Set(ctx context.Context, key string, val []byte, ttl time.Duration) error
	Delete(ctx context.Context, key string) error
}

type Clock func() time.Time

type Stats struct {
	Hits, Misses, Evictions uint64
	Entries                 int
	Bytes                   int64
}

type entry struct {
	key     string
	data    []byte
	expires time.Time
}

type LRU struct {
	mu         sync.Mutex
	now        Clock
	maxEntries int
	maxBytes   int64
	items      map[string]*list.Element
	order      list.List
	stats      Stats
}

func NewLRU(maxEntries int, maxBytes int64, now Clock) *LRU {
	if now == nil {
		now = time.Now
	}
	return &LRU{maxEntries: maxEntries, maxBytes: maxBytes, now: now, items: make(map[string]*list.Element)}
}

func (l *LRU) remove(e *list.Element) {
	v := l.order.Remove(e).(entry)
	delete(l.items, v.key)
	l.stats.Bytes -= int64(len(v.data))
}

func (l *LRU) Get(ctx context.Context, key string) ([]byte, bool, error) {
	l.mu.Lock()
	if err := ctx.Err(); err != nil {
		l.mu.Unlock()
		return nil, false, err
	}
	if e := l.items[key]; e != nil {
		v := e.Value.(entry)
		if l.now().Before(v.expires) {
			l.order.MoveToFront(e)
			l.stats.Hits++
			l.mu.Unlock()
			// Stored slices are immutable. Large copies need not serialize readers.
			return bytes.Clone(v.data), true, nil
		}
		l.remove(e)
	}
	l.stats.Misses++
	l.mu.Unlock()
	return nil, false, nil
}

func (l *LRU) Set(ctx context.Context, key string, val []byte, ttl time.Duration) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	size := int64(len(val))
	if size > l.maxBytes || ttl <= 0 || l.maxEntries <= 0 {
		return nil
	}
	if old := l.items[key]; old != nil {
		l.remove(old)
	}
	for l.order.Len() >= l.maxEntries || l.stats.Bytes > l.maxBytes-size {
		l.remove(l.order.Back())
		l.stats.Evictions++
	}
	l.items[key] = l.order.PushFront(entry{key, bytes.Clone(val), l.now().Add(ttl)})
	l.stats.Bytes += size
	return nil
}

func (l *LRU) Delete(ctx context.Context, key string) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	if old := l.items[key]; old != nil {
		l.remove(old)
	}
	return nil
}

func (l *LRU) Stats() Stats {
	l.mu.Lock()
	defer l.mu.Unlock()
	s := l.stats
	s.Entries = l.order.Len()
	return s
}
