//go:build caching_bonus

package repository

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestBonusListCoalesces(t *testing.T) {
	f := setup()
	r := CatalogExercise{Catalog: f.source, View: f.View}
	// Simulate a slow source and release all clients from the same barrier.
	f.source.load = func(context.Context, int) error { time.Sleep(40 * time.Millisecond); return nil }
	start := make(chan struct{})
	var ready, done sync.WaitGroup
	for i := 0; i < 30; i++ {
		ready.Add(1)
		done.Add(1)
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			items, err := r.List(context.Background())
			if err != nil || len(items) != 1 {
				t.Error(items, err)
			}
		}()
	}
	ready.Wait()
	close(start)
	done.Wait()
	if n := f.source.reads.Load(); n != 1 {
		t.Fatalf("30 readers made %d source queries", n)
	}
}
