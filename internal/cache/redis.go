package cache

import (
	"context"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

const redisPrefix = "fluxgate:cache:"

type RedisStore struct{ db redis.Cmdable }

func NewRedisStore(db redis.Cmdable) *RedisStore { return &RedisStore{db} }
func (s *RedisStore) Get(ctx context.Context, k string) ([]byte, bool, error) {
	data, err := s.db.Get(ctx, redisPrefix+k).Bytes()
	if errors.Is(err, redis.Nil) {
		return nil, false, nil
	}
	return data, err == nil, err
}

// Read remaining TTL alongside the value so late L2 hits cannot resurrect stale data.
func (s *RedisStore) getTTL(ctx context.Context, k string) ([]byte, time.Duration, bool, error) {
	pipe := s.db.Pipeline()
	val := pipe.Get(ctx, redisPrefix+k)
	ttl := pipe.PTTL(ctx, redisPrefix+k)
	_, err := pipe.Exec(ctx)
	if errors.Is(err, redis.Nil) {
		return nil, 0, false, nil
	}
	if err != nil {
		return nil, 0, false, err
	}
	data, err := val.Bytes()
	return data, ttl.Val(), ttl.Val() > 0, err
}

func (s *RedisStore) Set(ctx context.Context, k string, data []byte, ttl time.Duration) error {
	if ttl <= 0 {
		return nil
	}
	return s.db.Set(ctx, redisPrefix+k, data, ttl).Err()
}

func (s *RedisStore) Delete(ctx context.Context, k string) error {
	return s.db.Del(ctx, redisPrefix+k).Err()
}
