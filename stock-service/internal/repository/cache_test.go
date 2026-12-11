package repository

import (
	"context"
	"errors"
	"example.com/strangler/internal/catalogcache"
	"example.com/strangler/internal/contract"
	"example.com/strangler/stock-service/internal/domain"
	"github.com/prometheus/client_golang/prometheus"
	"sync/atomic"
	"testing"
	"time"
)

var unavailable = errors.New("source unavailable")

type fakeCatalog struct {
	reads             atomic.Int32
	price             int
	readErr, writeErr error
	load              func(context.Context, int) error
}

func (f *fakeCatalog) Card(ctx context.Context, id int) (contract.CatalogItem, error) {
	f.reads.Add(1)
	if f.load != nil {
		if err := f.load(ctx, id); err != nil {
			return contract.CatalogItem{}, err
		}
	}
	if f.readErr != nil {
		return contract.CatalogItem{}, f.readErr
	}
	return contract.CatalogItem{ID: id, Name: "Кружка", PriceCents: f.price}, nil
}
func (f *fakeCatalog) List(ctx context.Context) ([]contract.CatalogItem, error) {
	p, err := f.Card(ctx, 1)
	if err != nil {
		return nil, err
	}
	return []contract.CatalogItem{p}, nil
}
func (f *fakeCatalog) ChangePrice(_ context.Context, _ int, price int) error {
	if f.writeErr != nil {
		return f.writeErr
	}
	f.price = price
	return nil
}

type fakeStore struct {
	catalogcache.Store
	getErr, setErr, delErr error
	gets, sets, dels       atomic.Int32
	onDelete               func()
}

func (f *fakeStore) Get(ctx context.Context, k string) (string, bool, error) {
	f.gets.Add(1)
	if f.getErr != nil {
		return "", false, f.getErr
	}
	return f.Store.Get(ctx, k)
}
func (f *fakeStore) Set(ctx context.Context, k, v string, ttl time.Duration) error {
	f.sets.Add(1)
	if f.setErr != nil {
		return f.setErr
	}
	return f.Store.Set(ctx, k, v, ttl)
}
func (f *fakeStore) Delete(ctx context.Context, k string) error {
	f.dels.Add(1)
	if f.onDelete != nil {
		f.onDelete()
	}
	if f.delErr != nil {
		return f.delErr
	}
	return f.Store.Delete(ctx, k)
}

type fixture struct {
	*CachedCards
	source *fakeCatalog
	cache  *fakeStore
	now    time.Time
}

func setup() *fixture {
	f := &fixture{now: time.Unix(0, 0), source: &fakeCatalog{price: 100}}
	f.cache = &fakeStore{Store: catalogcache.NewLocal(func() time.Time { return f.now })}
	v := &catalogcache.View{Store: f.cache, TTL: time.Minute, Metrics: catalogcache.NewMetrics(prometheus.NewRegistry(), "local")}
	f.CachedCards = &CachedCards{Catalog: f.source, View: v}
	return f
}
func TestCardReadAndChange(t *testing.T) {
	f := setup()
	ctx := context.Background()
	read := func(want int, n int32) {
		t.Helper()
		item, err := f.Card(ctx, 1)
		if err != nil || item.PriceCents != want || f.source.reads.Load() != n {
			t.Fatalf("price=%d reads=%d err=%v", item.PriceCents, f.source.reads.Load(), err)
		}
	}
	read(100, 1)
	read(100, 1)
	f.source.writeErr = unavailable
	if !errors.Is(f.ChangePrice(ctx, 1, 200), unavailable) || f.cache.dels.Load() != 0 {
		t.Fatal("invalidated on rollback")
	}
	f.source.writeErr = nil
	f.cache.onDelete = func() {
		if f.source.price != 200 {
			t.Fatal("deleted before commit")
		}
	}
	if err := f.ChangePrice(ctx, 1, 200); err != nil {
		t.Fatal(err)
	}
	read(200, 2)
	f.cache.onDelete = nil
	f.cache.delErr = unavailable
	if err := f.ChangePrice(ctx, 1, 300); err != nil || f.source.price != 300 {
		t.Fatal("lost committed result")
	}
	read(200, 2)
	f.now = f.now.Add(time.Minute)
	read(300, 3)
}
func TestCardFailuresAndRecovery(t *testing.T) {
	ctx := context.Background()
	f := setup()
	f.cache.getErr = unavailable
	f.cache.setErr = unavailable
	if item, err := f.Card(ctx, 1); err != nil || item.PriceCents != 100 {
		t.Fatal(item, err)
	}
	f.source.readErr = unavailable
	if _, err := f.Card(ctx, 1); !errors.Is(err, unavailable) {
		t.Fatal(err)
	}
	if f.cache.sets.Load() != 1 {
		t.Fatal("cached database error")
	}
	f.cache.getErr = nil
	f.cache.setErr = nil
	f.source.readErr = nil
	for i := 0; i < 2; i++ {
		if _, err := f.Card(ctx, 1); err != nil {
			t.Fatal(err)
		}
	}
	if f.source.reads.Load() != 3 {
		t.Fatal("cache did not recover")
	}
}
func TestNegativeCacheAndCreation(t *testing.T) {
	f := setup()
	ctx := context.Background()
	f.source.readErr = domain.ErrNotFound
	missing := func(n int32) {
		t.Helper()
		if _, err := f.Card(ctx, 7); !errors.Is(err, domain.ErrNotFound) || f.source.reads.Load() != n {
			t.Fatalf("err=%v reads=%d", err, f.source.reads.Load())
		}
	}
	missing(1)
	missing(1)
	f.now = f.now.Add(2 * time.Second)
	missing(2)
	// A creation path must delete the negative marker after its commit.
	f.source.readErr = nil
	if err := f.View.Invalidate(ctx, CardKey(7)); err != nil {
		t.Fatal(err)
	}
	if item, err := f.Card(ctx, 7); err != nil || item.ID != 7 {
		t.Fatal(item, err)
	}
}
func TestJitter(t *testing.T) {
	for i := 0; i < 1000; i++ {
		v := Jitter(time.Minute, 10*time.Second)
		if v < 50*time.Second || v > 70*time.Second || Jitter(time.Millisecond, time.Hour) <= 0 {
			t.Fatal(v)
		}
	}
}
func TestSingleflightCancellationAndIndependentKeys(t *testing.T) {
	f := setup()
	f.Coalesce = true
	ctx, stop := context.WithTimeout(context.Background(), 2*time.Second)
	defer stop()
	started := make(chan struct{}, 4)
	release := make(chan struct{})
	f.source.load = func(ctx context.Context, id int) error {
		if id != 1 {
			return nil
		}
		started <- struct{}{}
		select {
		case <-release:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	first, cancel := context.WithCancel(ctx)
	defer cancel()
	call := func(ctx context.Context, id int) <-chan error {
		out := make(chan error, 1)
		go func() { _, e := f.Card(ctx, id); out <- e }()
		return out
	}
	leader := call(first, 1)
	select {
	case <-started:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	followers := make([]<-chan error, 20)
	for i := range followers {
		followers[i] = call(ctx, 1)
	}
	// Each waiter has performed its first cache lookup before releasing the source.
	for f.cache.gets.Load() < 22 {
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		default:
			time.Sleep(time.Millisecond)
		}
	}
	if err := <-call(ctx, 2); err != nil {
		t.Fatal(err)
	}
	cancel()
	if err := <-leader; !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	close(release)
	for _, ch := range followers {
		if err := <-ch; err != nil {
			t.Fatal(err)
		}
	}
	if f.source.reads.Load() != 2 {
		t.Fatalf("source loads across two keys: %d", f.source.reads.Load())
	}
}

func TestSingleflightSourceError(t *testing.T) {
	f := setup()
	f.Coalesce = true
	f.source.readErr = unavailable
	if _, err := f.Card(context.Background(), 1); !errors.Is(err, unavailable) || f.cache.sets.Load() != 0 {
		t.Fatal(err)
	}
}
