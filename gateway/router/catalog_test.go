package router

import (
	"context"
	"encoding/json"
	"errors"
	"example.com/strangler/internal/catalogcache"
	"example.com/strangler/internal/contract"
	"example.com/strangler/internal/messageerror"
	"github.com/prometheus/client_golang/prometheus"
	"testing"
	"time"
)

type failedDelete struct{ catalogcache.Store }

func (failedDelete) Delete(context.Context, string) error { return errors.New("redis offline") }
func TestCatalogEvent(t *testing.T) {
	ctx := context.Background()
	store := catalogcache.NewLocal(time.Now)
	view := &catalogcache.View{Store: store, Metrics: catalogcache.NewMetrics(prometheus.NewRegistry(), "local")}
	v := catalogView{view: view}
	key := gatewayKey(7)
	store.Set(ctx, key, "gateway", time.Minute)
	owner := "stock:catalog:v1:product:7"
	store.Set(ctx, owner, "stock", time.Minute)
	payload, _ := json.Marshal(contract.ProductUpdated{EventID: "event-1", ProductID: 7, Type: "ProductUpdated", Version: 1, At: time.Now()})
	view.Store = failedDelete{store}
	if err := v.invalidate(ctx, payload); err == nil || messageerror.IsPermanent(err) {
		t.Fatal("transient delete must be retried", err)
	}
	view.Store = store
	for i := 0; i < 2; i++ {
		if err := v.invalidate(ctx, payload); err != nil {
			t.Fatal(err)
		}
	}
	if _, ok, _ := store.Get(ctx, key); ok {
		t.Fatal("view remains")
	}
	if _, ok, _ := store.Get(ctx, owner); !ok {
		t.Fatal("deleted owner's key")
	}
	if !messageerror.IsPermanent(v.invalidate(ctx, []byte("{}"))) {
		t.Fatal("malformed event")
	}
}
