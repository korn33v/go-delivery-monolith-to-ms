package paymentread

import (
	"context"
	"errors"
	"time"

	"example.com/strangler/internal/contract"
	"example.com/strangler/order-service/internal/usecase"
)

var ErrOpen = errors.New("payment circuit breaker is open")

type State string

const (
	Closed   State = "CLOSED"
	Open     State = "OPEN"
	HalfOpen State = "HALF_OPEN"
)

type Config struct {
	Threshold int
	OpenFor   time.Duration
}

type Breaker struct {
	client usecase.PaymentReader
	config Config
	now    func() time.Time
}

func NewBreaker(client usecase.PaymentReader, config Config, now func() time.Time) *Breaker {
	return &Breaker{client: client, config: config, now: now}
}

func (b *Breaker) State() State { return Closed }

func (b *Breaker) Get(ctx context.Context, id string) (contract.PaymentDetails, error) {
	// TODO(seminar): implement admission, state transitions and probe coordination.
	return b.client.Get(ctx, id)
}
