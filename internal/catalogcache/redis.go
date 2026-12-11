package catalogcache

import (
	"context"
	"errors"
	"time"

	"example.com/strangler/internal/resilience"
	"github.com/redis/go-redis/v9"
)

type Redis struct {
	client  *redis.Client
	timeout time.Duration
	breaker *resilience.Breaker
}

func NewRedis(addr string, timeout time.Duration) *Redis {
	client := redis.NewClient(&redis.Options{Addr: addr, DialTimeout: timeout, ReadTimeout: timeout, WriteTimeout: timeout, PoolTimeout: timeout, MaxRetries: -1, ContextTimeoutEnabled: true})
	return &Redis{client: client, timeout: timeout, breaker: resilience.NewBreaker(resilience.BreakerConfig{Threshold: 3, OpenFor: time.Second, Probes: 1}, time.Now)}
}

func (r *Redis) Close() error { return r.client.Close() }
func (r *Redis) call(ctx context.Context, op func(context.Context) error) error {
	return r.breaker.Do(ctx, func(err error) bool { return !errors.Is(err, redis.Nil) }, func() error {
		work, cancel := context.WithTimeout(ctx, r.timeout)
		defer cancel()
		return op(work)
	})
}

func (r *Redis) Get(ctx context.Context, key string) (value string, found bool, err error) {
	err = r.call(ctx, func(work context.Context) error {
		var readErr error
		value, readErr = r.client.Get(work, key).Result()
		return readErr
	})
	if errors.Is(err, redis.Nil) {
		return "", false, nil
	}
	return value, err == nil, err
}

func (r *Redis) Set(ctx context.Context, key, value string, ttl time.Duration) error {
	return r.call(ctx, func(work context.Context) error { return r.client.Set(work, key, value, ttl).Err() })
}

func (r *Redis) Delete(ctx context.Context, key string) error {
	return r.call(ctx, func(work context.Context) error { return r.client.Del(work, key).Err() })
}
