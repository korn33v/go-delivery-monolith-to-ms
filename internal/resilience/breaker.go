package resilience

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"time"
)

var ErrOpen = errors.New("circuit breaker is open")

type State string

const (
	Closed   State = "CLOSED"
	Open     State = "OPEN"
	HalfOpen State = "HALF_OPEN"
)

type BreakerConfig struct {
	Threshold int
	OpenFor   time.Duration
	Probes    int // Successful probes required, one in flight at a time.
}

type Breaker struct {
	mu             sync.Mutex
	cfg            BreakerConfig
	now            func() time.Time
	state          State
	epoch          uint64
	failures       int
	opened         time.Time
	probing        bool
	probeSuccesses int
}

func NewBreaker(cfg BreakerConfig, now func() time.Time) *Breaker {
	return &Breaker{cfg: cfg, now: now, state: Closed}
}

func (b *Breaker) State() State {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.state
}

// Reset is used by the seminar controls. Outstanding calls belong to an older epoch.
func (b *Breaker) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.transition(Closed)
}

func (b *Breaker) transition(state State) {
	slog.Info("stock breaker transition", "from", b.state, "to", state, "failures", b.failures)
	b.state = state
	b.epoch++
	b.probing = false
	b.probeSuccesses = 0
	if state == Open {
		b.opened = b.now()
	}
	if state == Closed {
		b.failures = 0
	}
}

func (b *Breaker) admit() (uint64, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.state == Open && b.now().Sub(b.opened) >= b.cfg.OpenFor {
		b.transition(HalfOpen)
	}
	if b.state == Open || b.probing {
		slog.Warn("stock breaker rejected", "state", b.state, "failures", b.failures)
		return 0, ErrOpen
	}
	if b.state == HalfOpen {
		b.probing = true
		slog.Info("stock breaker probe", "state", b.state)
	}
	return b.epoch, nil
}

func (b *Breaker) finish(epoch uint64, technical, canceled bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if epoch != b.epoch {
		return
	}
	if b.state == HalfOpen {
		b.probing = false
	}
	if canceled {
		return
	}
	if technical {
		b.failures++
	} else {
		b.failures = 0
	}
	slog.Info("stock breaker result", "state", b.state, "failures", b.failures, "technical", technical)
	if b.state == HalfOpen {
		if technical {
			b.transition(Open)
		} else {
			b.probeSuccesses++
			if b.probeSuccesses >= b.cfg.Probes {
				b.transition(Closed)
			}
		}
	} else if b.failures >= b.cfg.Threshold {
		b.transition(Open)
	}
}

func (b *Breaker) Do(ctx context.Context, technical func(error) bool, call func() error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	epoch, err := b.admit()
	if err != nil {
		return err
	}
	err = call()
	b.finish(epoch, err != nil && technical(err), ctx.Err() != nil)
	return err
}
