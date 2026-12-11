package catalogcache

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"
)

func TestLocalTTLDeleteAndConcurrentAccess(t *testing.T) {
	now := time.Unix(0, 0)
	c := NewLocal(func() time.Time { return now })
	ctx := context.Background()
	read := func(want bool) {
		t.Helper()
		v, ok, err := c.Get(ctx, "key")
		if err != nil || ok != want || ok && v != "item" {
			t.Fatalf("get=%q,%v,%v", v, ok, err)
		}
	}
	read(false)
	c.Set(ctx, "key", "item", time.Second)
	read(true)
	now = now.Add(time.Second)
	read(false)
	c.Set(ctx, "key", "item", time.Second)
	c.Delete(ctx, "key")
	read(false)
	var wg sync.WaitGroup
	for i := 0; i < 400; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); k := fmt.Sprint(i); c.Set(ctx, k, "v", time.Second); c.Get(ctx, k) }()
	}
	wg.Wait()
	if len(c.entries) > 256 {
		t.Fatal("unbounded cache")
	}
}
