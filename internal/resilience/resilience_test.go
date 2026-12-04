package resilience

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

var transient = errors.New("temporary dependency failure")
var permanent = errors.New("business error")

func TestRetry(t *testing.T) {
	for _, tc := range []struct {
		name  string
		errs  []error
		want  error
		calls int
	}{
		{"first", []error{nil}, nil, 1},
		{"third", []error{transient, transient, nil}, nil, 3},
		{"exhausted", []error{transient, transient, transient}, transient, 3},
		{"permanent", []error{permanent}, permanent, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			_, err := Retry(context.Background(), RetryConfig{3, time.Microsecond, 2 * time.Microsecond, time.Second, 2}, func(err error) bool { return err == transient }, func(context.Context) (int, error) {
				err := tc.errs[calls]
				calls++
				return 1, err
			})
			if err != tc.want || calls != tc.calls {
				t.Fatalf("calls=%d err=%v", calls, err)
			}
		})
	}
	t.Run("cancel", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		calls := 0
		_, err := Retry(ctx, RetryConfig{3, time.Hour, time.Hour, time.Hour, 2}, func(error) bool { return true }, func(context.Context) (int, error) {
			calls++
			cancel()
			return 0, transient
		})
		if err != context.Canceled || calls != 1 {
			t.Fatalf("calls=%d err=%v", calls, err)
		}
	})
	t.Run("total deadline during backoff", func(t *testing.T) {
		calls := 0
		_, err := Retry(context.Background(), RetryConfig{3, time.Hour, time.Hour, 10 * time.Millisecond, 2}, func(error) bool { return true }, func(context.Context) (int, error) {
			calls++
			return 0, transient
		})
		if err != context.DeadlineExceeded || calls != 1 {
			t.Fatalf("calls=%d err=%v", calls, err)
		}
	})
}

func TestBreaker(t *testing.T) {
	now := time.Unix(0, 0)
	b := NewBreaker(BreakerConfig{3, 5 * time.Second, 1}, func() time.Time { return now })
	check := func(want State) {
		t.Helper()
		if got := b.State(); got != want {
			t.Fatalf("state=%s, want %s", got, want)
		}
	}
	expect := func(result, want error) {
		t.Helper()
		got := b.Do(context.Background(), func(err error) bool { return err == transient }, func() error {
			if want == ErrOpen {
				t.Error("unexpected downstream call")
			}
			return result
		})
		if got != want {
			t.Fatalf("error=%v, want %v", got, want)
		}
	}
	expect(transient, transient)
	expect(nil, nil)
	expect(transient, transient)
	expect(transient, transient)
	check(Closed)
	expect(permanent, permanent)
	expect(transient, transient)
	expect(transient, transient)
	check(Closed)
	expect(transient, transient)
	check(Open)
	expect(nil, ErrOpen)
	now = now.Add(5 * time.Second)
	expect(transient, transient)
	check(Open)
	expect(nil, ErrOpen)
	now = now.Add(5 * time.Second)
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	go func() {
		done <- b.Do(context.Background(), func(error) bool { return true }, func() error {
			close(entered)
			<-release
			return nil
		})
	}()
	<-entered
	check(HalfOpen)
	var contenders sync.WaitGroup
	for i := 0; i < 20; i++ {
		contenders.Add(1)
		go func() {
			defer contenders.Done()
			if err := b.Do(context.Background(), func(error) bool { return true }, func() error { t.Error("extra probe"); return nil }); err != ErrOpen {
				t.Errorf("error=%v", err)
			}
		}()
	}
	contenders.Wait()
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	check(Closed)
	expect(nil, nil)
}

func TestBreakerIgnoresLateResultsFromOldEpoch(t *testing.T) {
	now := time.Unix(0, 0)
	b := NewBreaker(BreakerConfig{1, time.Second, 1}, func() time.Time { return now })
	classify := func(error) bool { return true }
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		_ = b.Do(context.Background(), classify, func() error { close(entered); <-release; return transient })
		close(done)
	}()
	<-entered
	_ = b.Do(context.Background(), classify, func() error { return transient })
	now = now.Add(time.Second)
	_ = b.Do(context.Background(), classify, func() error { return nil })
	close(release)
	<-done
	if got := b.State(); got != Closed {
		t.Fatalf("late failure changed state to %s", got)
	}
}

func TestBucket(t *testing.T) {
	now := time.Unix(0, 0)
	b := NewBucket(5, 5, func() time.Time { return now })
	var allowed atomic.Int32
	var requests sync.WaitGroup
	for i := 0; i < 30; i++ {
		requests.Add(1)
		go func() {
			defer requests.Done()
			ok, wait := b.take()
			if ok {
				allowed.Add(1)
			} else if wait != 1 {
				t.Errorf("Retry-After=%d", wait)
			}
		}()
	}
	requests.Wait()
	if allowed.Load() != 5 {
		t.Fatalf("allowed=%d", allowed.Load())
	}
	now = now.Add(200 * time.Millisecond)
	if ok, _ := b.take(); !ok {
		t.Fatal("expected a replenished token")
	}
	if ok, _ := b.take(); ok {
		t.Fatal("expected only one replenished token")
	}
}
