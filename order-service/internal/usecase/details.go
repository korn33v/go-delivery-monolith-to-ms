package usecase

import (
	"context"
	"errors"
	"log/slog"

	"example.com/strangler/internal/contract"
	"example.com/strangler/order-service/internal/domain"
)

var ErrPaymentPending = errors.New("no payment record")

type PaymentReader interface {
	Get(context.Context, string) (contract.PaymentDetails, error)
}

type OrderDetails struct {
	GetOrder func(context.Context, string) (domain.Saga, error)
	Payments PaymentReader
}

// Read requires the order. The payment ledger is supplementary to the Saga state.
func (d OrderDetails) Read(ctx context.Context, id string) (domain.Saga, *contract.PaymentDetails, string, error) {
	order, err := d.GetOrder(ctx, id)
	if err != nil {
		return domain.Saga{}, nil, "", err
	}
	payment, err := d.Payments.Get(ctx, id)
	switch {
	case ctx.Err() != nil:
		return domain.Saga{}, nil, "", ctx.Err()
	case errors.Is(err, ErrPaymentPending):
		return order, nil, "pending", nil
	case err != nil:
		slog.Warn("order details degraded", "order_id", id, "error", err)
		return order, nil, "unavailable", nil
	default:
		return order, &payment, "available", nil
	}
}
