package repository

import (
	"context"
	"errors"
	"math"
	"math/rand/v2"
	"strconv"
	"time"

	"example.com/strangler/internal/catalogcache"
	"example.com/strangler/internal/contract"
	"example.com/strangler/stock-service/internal/domain"
	"golang.org/x/sync/singleflight"
)

type CachedCards struct {
	domain.Catalog
	View      *catalogcache.View
	Coalesce  bool
	DemoDelay time.Duration
	loads     singleflight.Group
}

func CardKey(id int) string { return "stock:catalog:v1:product:" + strconv.Itoa(id) }

// JSON null represents a confirmed missing product; every real card is an object.
func (r *CachedCards) lookup(ctx context.Context, key string, initial bool) (contract.CatalogItem, bool, error) {
	var item *contract.CatalogItem
	found, err := r.View.Read(ctx, key, &item, initial)
	if !found {
		return contract.CatalogItem{}, false, err
	}
	if item == nil {
		return contract.CatalogItem{}, true, domain.ErrNotFound
	}
	return *item, true, nil
}

func (r *CachedCards) Card(ctx context.Context, id int) (contract.CatalogItem, error) {
	if r.View.Store == nil {
		return r.Catalog.Card(ctx, id)
	}
	key := CardKey(id)
	item, found, err := r.lookup(ctx, key, true)
	if found {
		return item, err
	}
	if err != nil {
		r.View.Metrics.Fallback.Inc()
	}
	if !r.Coalesce {
		return r.load(ctx, id, key)
	}
	leader := false
	result := r.loads.DoChan(key, func() (any, error) {
		leader = true
		work, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		if item, found, err := r.lookup(work, key, false); found {
			return item, err
		}
		return r.load(work, id, key)
	})
	select {
	case <-ctx.Done():
		return contract.CatalogItem{}, ctx.Err()
	case res := <-result:
		if !leader {
			r.View.Metrics.Coalesced.Inc()
		}
		if res.Err != nil {
			return contract.CatalogItem{}, res.Err
		}
		return res.Val.(contract.CatalogItem), nil
	}
}

func (r *CachedCards) load(ctx context.Context, id int, key string) (contract.CatalogItem, error) {
	if r.DemoDelay > 0 {
		select {
		case <-time.After(r.DemoDelay):
		case <-ctx.Done():
			return contract.CatalogItem{}, ctx.Err()
		}
	}
	item, err := r.Catalog.Card(ctx, id)
	switch {
	case err == nil:
		_ = r.View.Write(ctx, key, item, r.View.TTL)
	case errors.Is(err, domain.ErrNotFound):
		_ = r.View.Write(ctx, key, nil, min(2*time.Second, r.View.TTL))
	}
	return item, err
}

func (r *CachedCards) ChangePrice(ctx context.Context, id, price int) error {
	if err := r.Catalog.ChangePrice(ctx, id, price); err != nil {
		return err
	}
	_ = r.View.Invalidate(ctx, CardKey(id))
	return nil
}

// Jitter is an independent avalanche example; card demos use exact TTLs.
func Jitter(base, spread time.Duration) time.Duration {
	base = max(time.Nanosecond, base)
	spread = max(0, min(spread, base-1, math.MaxInt64-base, time.Duration(1<<61)))
	return base - spread + time.Duration(rand.Int64N(int64(2*spread)+1))
}
