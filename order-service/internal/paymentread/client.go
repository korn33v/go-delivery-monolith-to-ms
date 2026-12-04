// Package paymentread implements the infrastructure client used by the order details view.
package paymentread

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"example.com/strangler/internal/contract"
	"example.com/strangler/order-service/internal/usecase"
)

type Client struct {
	URL     string
	HTTP    *http.Client
	Timeout time.Duration
}

type StatusError struct{ Status int }

func (e *StatusError) Error() string {
	return fmt.Sprintf("payment service returned HTTP %d", e.Status)
}

func (c *Client) Get(ctx context.Context, id string) (contract.PaymentDetails, error) {
	ctx, cancel := context.WithTimeout(ctx, c.Timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.URL+"/api/v1/payments/"+url.PathEscape(id), nil)
	if err != nil {
		return contract.PaymentDetails{}, err
	}
	resp, err := c.HTTP.Do(req)
	if err != nil {
		return contract.PaymentDetails{}, err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case 404:
		return contract.PaymentDetails{}, usecase.ErrPaymentPending
	case 200:
		var payment contract.PaymentDetails
		err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&payment)
		if err == nil && payment.State == "" {
			err = errors.New("payment response is missing state")
		}
		return payment, err
	default:
		return contract.PaymentDetails{}, &StatusError{Status: resp.StatusCode}
	}
}

// Technical distinguishes healthy business responses and caller cancellation from upstream failures.
func Technical(err error) bool {
	if err == nil || errors.Is(err, usecase.ErrPaymentPending) || errors.Is(err, context.Canceled) {
		return false
	}
	var status *StatusError
	return !errors.As(err, &status) || status.Status >= 500 || status.Status == 408
}
