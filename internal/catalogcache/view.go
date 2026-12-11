package catalogcache

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"time"

	"example.com/strangler/internal/config"
	"github.com/prometheus/client_golang/prometheus"
)

type Metrics struct {
	Hits, Misses, Fallback, Invalidations, Coalesced prometheus.Counter
	Errors, Queries                                  *prometheus.CounterVec
	CacheTime, DBTime                                *prometheus.HistogramVec
}

func NewMetrics(reg prometheus.Registerer, backend string) *Metrics {
	counter := func(name, help string) prometheus.Counter {
		return prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
	}
	m := &Metrics{
		Hits:          counter("cache_hits_total", "Initial reads served from cache."),
		Misses:        counter("cache_misses_total", "Initial reads with absent key."),
		Fallback:      counter("cache_fallback_total", "Reads falling back after cache errors."),
		Invalidations: counter("cache_invalidations_total", "Successful delete operations including absent keys."),
		Coalesced:     counter("cache_coalesced_requests_total", "Waiters receiving another request's load."),
		Errors:        prometheus.NewCounterVec(prometheus.CounterOpts{Name: "cache_errors_total", Help: "Cache operation failures."}, []string{"operation"}),
		Queries:       prometheus.NewCounterVec(prometheus.CounterOpts{Name: "db_queries_total", Help: "Catalog SELECT attempts."}, []string{"operation"}),
		CacheTime:     prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "cache_operation_duration_seconds", Help: "Cache adapter latency.", ConstLabels: prometheus.Labels{"backend": backend}}, []string{"operation"}),
		DBTime:        prometheus.NewHistogramVec(prometheus.HistogramOpts{Name: "catalog_db_duration_seconds", Help: "Catalog SELECT latency."}, []string{"operation"})}
	reg.MustRegister(m.Hits, m.Misses, m.Fallback, m.Invalidations, m.Coalesced, m.Errors, m.Queries, m.CacheTime, m.DBTime)
	return m
}

type View struct {
	Store   Store
	TTL     time.Duration
	Metrics *Metrics
}

func Configure(c *config.Config, reg prometheus.Registerer, mode string) (*View, func(), error) {
	ttl := time.Duration(c.Int("CACHE_TTL_SECONDS", 60)) * time.Second
	timeout := time.Duration(c.Int("REDIS_TIMEOUT_MS", 80)) * time.Millisecond
	if ttl <= 0 || timeout <= 0 {
		return nil, nil, fmt.Errorf("cache TTL and Redis timeout must be positive")
	}
	var store Store
	closeStore := func() {}
	switch mode {
	case "off":
	case "local":
		store = NewLocal(time.Now)
	case "redis":
		r := NewRedis(c.String("REDIS_ADDR", "redis:6379"), timeout)
		store = r
		closeStore = func() { _ = r.Close() }
	default:
		return nil, nil, fmt.Errorf("unknown CACHE_MODE %q", mode)
	}
	return &View{store, ttl, NewMetrics(reg, mode)}, closeStore, nil
}

// Read counts initial lookups separately from the second check inside singleflight.
func (v *View) Read(ctx context.Context, key string, dest any, initial bool) (bool, error) {
	started := time.Now()
	raw, found, err := v.Store.Get(ctx, key)
	v.Metrics.CacheTime.WithLabelValues("get").Observe(time.Since(started).Seconds())
	if err == nil && found {
		err = json.Unmarshal([]byte(raw), dest)
	}
	if err != nil {
		v.Metrics.Errors.WithLabelValues("get").Inc()
		slog.Warn("cache_read_error", "key", key, "error", err)
		return false, err
	}
	if initial {
		if found {
			v.Metrics.Hits.Inc()
			slog.Info("cache_hit", "key", key)
		} else {
			v.Metrics.Misses.Inc()
			slog.Info("cache_miss", "key", key)
		}
	}
	return found, nil
}

func (v *View) Write(ctx context.Context, key string, value any, ttl time.Duration) error {
	started := time.Now()
	raw, err := json.Marshal(value)
	if err == nil {
		err = v.Store.Set(ctx, key, string(raw), ttl)
	}
	v.Metrics.CacheTime.WithLabelValues("set").Observe(time.Since(started).Seconds())
	if err != nil {
		v.Metrics.Errors.WithLabelValues("set").Inc()
		slog.Warn("cache_write_error", "key", key, "error", err)
	}
	return err
}

func (v *View) Invalidate(ctx context.Context, key string) error {
	if v.Store == nil {
		return nil
	}
	started := time.Now()
	err := v.Store.Delete(ctx, key)
	v.Metrics.CacheTime.WithLabelValues("del").Observe(time.Since(started).Seconds())
	if err != nil {
		v.Metrics.Errors.WithLabelValues("del").Inc()
		slog.Warn("cache_invalidation_error", "key", key, "error", err)
		return err
	}
	v.Metrics.Invalidations.Inc()
	slog.Info("cache_invalidated", "key", key)
	return nil
}
