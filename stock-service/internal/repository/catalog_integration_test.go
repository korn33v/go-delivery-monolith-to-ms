//go:build caching_integration

package repository

import (
	"context"
	"example.com/strangler/internal/catalogcache"
	"example.com/strangler/internal/contract"
	"example.com/strangler/internal/outbox"
	"example.com/strangler/internal/testdb"
	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"os"
	"testing"
	"time"
)

// Namespace this test's real Redis keys just as testdb isolates its schema.
type isolatedRedis struct {
	*catalogcache.Redis
	prefix string
}

func (c isolatedRedis) Get(ctx context.Context, k string) (string, bool, error) {
	return c.Redis.Get(ctx, c.prefix+k)
}
func (c isolatedRedis) Set(ctx context.Context, k, v string, ttl time.Duration) error {
	return c.Redis.Set(ctx, c.prefix+k, v, ttl)
}
func (c isolatedRedis) Delete(ctx context.Context, k string) error {
	return c.Redis.Delete(ctx, c.prefix+k)
}
func integration(t *testing.T) (*CachedCards, *CatalogDB) {
	t.Helper()
	dsn := os.Getenv("TEST_STOCK_DSN")
	if dsn == "" {
		dsn = "postgres://stock:stock_demo@localhost:15432/stock?sslmode=disable"
	}
	db := testdb.Open(t, dsn, SagaSchema, outbox.Schema, DemoCatalogSchema)
	addr := os.Getenv("TEST_REDIS_ADDR")
	if addr == "" {
		addr = "localhost:16379"
	}
	cache := isolatedRedis{catalogcache.NewRedis(addr, 200*time.Millisecond), contract.ID("caching-test-") + ":"}
	t.Cleanup(func() {
		ctx := context.Background()
		for _, key := range []string{CardKey(9001), ListKey} {
			if err := cache.Delete(ctx, key); err != nil {
				t.Error(err)
			}
		}
		cache.Close()
	})
	m := catalogcache.NewMetrics(prometheus.NewRegistry(), "redis")
	src := &CatalogDB{Stock: &SagaStore{DB: db}, Outbox: &outbox.Store{DB: db}, Metrics: m}
	return &CachedCards{Catalog: src, View: &catalogcache.View{Store: cache, TTL: time.Minute, Metrics: m}, Coalesce: true}, src
}
func reads(t *testing.T, m *catalogcache.Metrics, op string) float64 {
	t.Helper()
	var value dto.Metric
	if err := m.Queries.WithLabelValues(op).Write(&value); err != nil {
		t.Fatal(err)
	}
	return value.Counter.GetValue()
}
func TestIntegrationCard(t *testing.T) {
	r, src := integration(t)
	ctx := context.Background()
	const id = contract.DemoProductID
	for i := 0; i < 2; i++ {
		p, err := r.Card(ctx, id)
		if err != nil || p.PriceCents != 125000 {
			t.Fatal(p, err)
		}
	}
	if _, ok, err := r.View.Store.Get(ctx, CardKey(id)); !ok || err != nil || reads(t, src.Metrics, "card") != 1 {
		t.Fatal("cold/warm", ok, err)
	}
	if err := r.ChangePrice(ctx, id, 150000); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := r.View.Store.Get(ctx, CardKey(id)); ok || err != nil {
		t.Fatal("stale key", err)
	}
	var count int
	if err := src.Stock.DB.QueryRow("SELECT count(*) FROM outbox_messages WHERE topic=$1", contract.CatalogTopic).Scan(&count); err != nil || count != 1 {
		t.Fatal("outbox count", count, err)
	}
	p, err := r.Card(ctx, id)
	if err != nil || p.PriceCents != 150000 || reads(t, src.Metrics, "card") != 2 {
		t.Fatal(p, err)
	}
}
func TestIntegrationStudentList(t *testing.T) {
	cards, src := integration(t)
	r := CatalogExercise{Catalog: cards, View: cards.View}
	ctx := context.Background()
	check := func(price int, n float64) {
		t.Helper()
		items, err := r.List(ctx)
		if err != nil || len(items) != 3 || items[2].ID != 9001 || items[2].PriceCents != price || reads(t, src.Metrics, "list") != n {
			t.Fatalf("items=%v SELECTs=%v err=%v", items, reads(t, src.Metrics, "list"), err)
		}
	}
	check(125000, 1)
	if _, ok, err := r.View.Store.Get(ctx, ListKey); err != nil || !ok {
		t.Fatal("list missing in Redis", err)
	}
	check(125000, 1)
	if err := r.ChangePrice(ctx, 9001, 140000); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := r.View.Store.Get(ctx, ListKey); err != nil || ok {
		t.Fatal("list not invalidated", err)
	}
	check(140000, 2)
	check(140000, 2)
}
