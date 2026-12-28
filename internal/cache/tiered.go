package cache

import (
	"context"
	"time"
)

type TieredStore struct {
	l1, l2       Store
	ttl, timeout time.Duration
}

func NewTieredStore(l1, l2 Store) *TieredStore {
	return &TieredStore{l1, l2, time.Minute, 50 * time.Millisecond}
}

func NewTieredStoreWithTimeout(l1, l2 Store, ttl, timeout time.Duration) *TieredStore {
	return &TieredStore{l1, l2, ttl, timeout}
}

func (s *TieredStore) Get(ctx context.Context, k string) ([]byte, bool, error) {
	if data, ok, err := s.l1.Get(ctx, k); ok || err != nil {
		return data, ok, err
	}
	bounded, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	ttl := s.ttl
	var data []byte
	var ok bool
	var err error
	if db, yes := s.l2.(*RedisStore); yes {
		start := time.Now()
		var remaining time.Duration
		data, remaining, ok, err = db.getTTL(bounded, k)
		ttl = min(ttl, remaining-time.Since(start))
	} else {
		data, ok, err = s.l2.Get(bounded, k)
	}
	if !ok || err != nil {
		return nil, false, nil
	}
	_ = s.l1.Set(ctx, k, data, ttl)
	return data, true, nil
}

func (s *TieredStore) Set(ctx context.Context, k string, data []byte, ttl time.Duration) error {
	err := s.l1.Set(ctx, k, data, ttl)
	bounded, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_ = s.l2.Set(bounded, k, data, ttl)
	return err
}

func (s *TieredStore) Delete(ctx context.Context, k string) error {
	err := s.l1.Delete(ctx, k)
	bounded, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_ = s.l2.Delete(bounded, k)
	return err
}
