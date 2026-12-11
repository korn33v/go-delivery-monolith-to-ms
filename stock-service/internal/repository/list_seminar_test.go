//go:build caching_seminar

package repository

import (
	"context"
	"errors"
	"example.com/strangler/internal/contract"
	"reflect"
	"testing"
	"time"
)

func TestSeminarList(t *testing.T) {
	ctx := context.Background()
	for _, scenario := range []string{"MissAndFill", "Hit", "TTL", "Expiry", "CommittedUpdate", "FailedUpdate", "RedisReadFailure", "RedisWriteFailure", "DatabaseFailure"} {
		t.Run(scenario, func(t *testing.T) {
			f := setup()
			r := CatalogExercise{Catalog: f.source, View: f.View}
			want := []contract.CatalogItem{{ID: 1, Name: "Кружка", PriceCents: 100}}
			read := func(n int32) {
				t.Helper()
				items, err := r.List(ctx)
				if err != nil || !reflect.DeepEqual(items, want) || f.source.reads.Load() != n {
					t.Fatalf("items=%v reads=%d want=%d err=%v", items, f.source.reads.Load(), n, err)
				}
			}
			seed := func() {
				t.Helper()
				if err := f.View.Write(ctx, ListKey, want, f.View.TTL); err != nil {
					t.Fatal(err)
				}
			}
			switch scenario {
			case "MissAndFill":
				read(1)
				var items []contract.CatalogItem
				if ok, err := f.View.Read(ctx, ListKey, &items, false); err != nil || !ok || !reflect.DeepEqual(items, want) {
					t.Fatalf("missing cached list: %v %v", items, err)
				}
			case "Hit":
				seed()
				read(0)
			case "TTL":
				read(1)
				f.now = f.now.Add(f.View.TTL - time.Nanosecond)
				if _, ok, _ := f.cache.Get(ctx, ListKey); !ok {
					t.Fatal("entry expired early or missing")
				}
				f.now = f.now.Add(time.Nanosecond)
				if _, ok, _ := f.cache.Get(ctx, ListKey); ok {
					t.Fatal("TTL was not applied")
				}
			case "Expiry":
				read(1)
				read(1)
				f.now = f.now.Add(f.View.TTL)
				read(2)
				read(2)
			case "CommittedUpdate":
				seed()
				f.cache.onDelete = func() {
					if f.source.price != 200 {
						t.Fatal("delete before commit")
					}
				}
				if err := r.ChangePrice(ctx, 1, 200); err != nil {
					t.Fatal(err)
				}
				if _, ok, _ := f.cache.Get(ctx, ListKey); ok {
					t.Fatal("stale list after commit")
				}
				want[0].PriceCents = 200
				read(1)
				read(1)
			case "FailedUpdate":
				seed()
				f.source.writeErr = unavailable
				if !errors.Is(r.ChangePrice(ctx, 1, 200), unavailable) || f.cache.dels.Load() != 0 {
					t.Fatal("rollback invalidated list")
				}
				read(0)
			case "RedisReadFailure":
				f.cache.getErr = unavailable
				read(1)
				if f.cache.gets.Load() == 0 {
					t.Fatal("cache read was bypassed")
				}
			case "RedisWriteFailure":
				f.cache.setErr = unavailable
				read(1)
				if f.cache.sets.Load() == 0 {
					t.Fatal("cache write was bypassed")
				}
			case "DatabaseFailure":
				f.source.readErr = unavailable
				_, err := r.List(ctx)
				if !errors.Is(err, unavailable) || f.source.reads.Load() != 1 || f.cache.sets.Load() != 0 {
					t.Fatal("source error must propagate without caching")
				}
				f.source.readErr = nil
				read(2)
				read(2)
			}
		})
	}
}
