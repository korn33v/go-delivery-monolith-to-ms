//go:build resilience_seminar

package paymentread

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"example.com/strangler/internal/contract"
	"example.com/strangler/order-service/internal/usecase"
)

type paymentFake struct {
	calls atomic.Int32
	call  func() (contract.PaymentDetails, error)
}

func (p *paymentFake) Get(context.Context, string) (contract.PaymentDetails, error) {
	p.calls.Add(1)
	return p.call()
}

type fixture struct {
	t       *testing.T
	fake    *paymentFake
	breaker *Breaker
	nanos   atomic.Int64
}

var failed = &StatusError{Status: 503}

const openFor = 5 * time.Second

func setup(t *testing.T) *fixture {
	f := &fixture{t: t, fake: &paymentFake{}}
	f.fake.call = func() (contract.PaymentDetails, error) { return contract.PaymentDetails{State: "CHARGED"}, nil }
	f.breaker = NewBreaker(f.fake, Config{Threshold: 3, OpenFor: openFor}, func() time.Time { return time.Unix(0, f.nanos.Load()) })
	return f
}
func (f *fixture) result(err error) {
	f.fake.call = func() (contract.PaymentDetails, error) { return contract.PaymentDetails{}, err }
}
func (f *fixture) get(want error, calls int) {
	f.t.Helper()
	before := f.fake.calls.Load()
	_, got := f.breaker.Get(context.Background(), "order-1")
	if !errors.Is(got, want) || int(f.fake.calls.Load()-before) != calls {
		f.t.Fatalf("error=%v want=%v; downstream calls=%d want=%d", got, want, f.fake.calls.Load()-before, calls)
	}
}
func (f *fixture) open() {
	f.t.Helper()
	f.result(failed)
	for i := 0; i < 3; i++ {
		f.get(failed, 1)
	}
	f.get(ErrOpen, 0)
}
func TestSeminarClosed(t *testing.T) {
	f := setup(t)
	got, err := f.breaker.Get(context.Background(), "order-1")
	if err != nil || got.State != "CHARGED" || f.fake.calls.Load() != 1 {
		t.Fatalf("response=%+v err=%v calls=%d", got, err, f.fake.calls.Load())
	}
}
func TestSeminarThresholdAndReset(t *testing.T) {
	f := setup(t)
	f.result(failed)
	f.get(failed, 1)
	f.get(failed, 1)
	f.result(nil)
	f.get(nil, 1)
	f.open()
	f.nanos.Add(openFor.Nanoseconds() - 1)
	f.get(ErrOpen, 0)
}
func TestSeminarBusinessOutcome(t *testing.T) {
	f := setup(t)
	for i := 0; i < 6; i++ {
		f.result(usecase.ErrPaymentPending)
		f.get(usecase.ErrPaymentPending, 1)
	}
	f.open()
}
func TestSeminarReopensAfterFailedProbe(t *testing.T) {
	f := setup(t)
	f.open()
	f.nanos.Add(openFor.Nanoseconds())
	f.get(failed, 1)
	f.get(ErrOpen, 0)
	f.nanos.Add(openFor.Nanoseconds() - 1)
	f.get(ErrOpen, 0)
	f.nanos.Add(1)
	f.result(nil)
	f.get(nil, 1)
	f.get(nil, 1)
}
func TestSeminarSingleConcurrentProbe(t *testing.T) {
	f := setup(t)
	f.open()
	f.nanos.Add(openFor.Nanoseconds())
	entered, release, done := make(chan struct{}), make(chan struct{}), make(chan error, 1)
	var first sync.Once
	f.fake.call = func() (contract.PaymentDetails, error) {
		first.Do(func() { close(entered) })
		<-release
		return contract.PaymentDetails{}, nil
	}
	go func() { _, err := f.breaker.Get(context.Background(), "order-1"); done <- err }()
	select {
	case <-entered:
	case err := <-done:
		t.Fatalf("probe did not reach Payment: %v", err)
	case <-time.After(time.Second):
		t.Fatal("probe did not reach Payment")
	}
	var wait sync.WaitGroup
	const contenders = 12
	results := make(chan error, contenders)
	for i := 0; i < contenders; i++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			_, err := f.breaker.Get(context.Background(), "order-1")
			results <- err
		}()
	}
	all := make(chan struct{})
	go func() { wait.Wait(); close(all) }()
	select {
	case <-all:
	case <-time.After(time.Second):
		close(release)
		<-all
		<-done
		t.Fatal("concurrent requests did not fail fast during probe")
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	close(results)
	for err := range results {
		if !errors.Is(err, ErrOpen) {
			t.Errorf("contender got %v", err)
		}
	}
	if got := f.fake.calls.Load(); got != 4 {
		t.Errorf("Payment calls=%d want=4", got)
	}
	f.result(nil)
	f.get(nil, 1)
}
