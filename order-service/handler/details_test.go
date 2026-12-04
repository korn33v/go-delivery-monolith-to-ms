package handler

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"

	"example.com/strangler/internal/contract"
	"example.com/strangler/order-service/internal/domain"
	"example.com/strangler/order-service/internal/usecase"
	"github.com/gin-gonic/gin"
)

type paymentStub struct {
	err   error
	calls int
}

func (p *paymentStub) Get(context.Context, string) (contract.PaymentDetails, error) {
	p.calls++
	return contract.PaymentDetails{State: "CHARGED"}, p.err
}

func TestDetails(t *testing.T) {
	payments := &paymentStub{}
	var critical error
	view := usecase.OrderDetails{Payments: payments, GetOrder: func(context.Context, string) (domain.Saga, error) {
		return domain.Saga{Order: domain.Order{ID: "order-1", Status: "PENDING"}}, critical
	}}
	r := gin.New()
	r.GET("/orders/:id/details", Details(view))
	for _, tc := range []struct {
		name           string
		extra, primary error
		code           int
		status         string
	}{
		{"complete", nil, nil, 200, "available"},
		{"partial", errors.New("technical"), nil, 200, "unavailable"},
		{"recovered", nil, nil, 200, "available"},
		{"pending", usecase.ErrPaymentPending, nil, 200, "pending"},
		{"critical failure", nil, errors.New("DB down"), 503, ""},
		{"missing order", nil, domain.ErrNotFound, 404, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := payments.calls
			payments.err, critical = tc.extra, tc.primary
			w := httptest.NewRecorder()
			r.ServeHTTP(w, httptest.NewRequest("GET", "/orders/order-1/details", nil))
			if w.Code != tc.code {
				t.Fatalf("status=%d body=%s", w.Code, w.Body)
			}
			if w.Code != 200 {
				if payments.calls != before {
					t.Fatal("called Payment without an order")
				}
				return
			}
			var got contract.OrderDetails
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatal(err)
			}
			if got.ID != "order-1" || got.Status != "PENDING" || got.PaymentStatus != tc.status || got.Degraded != (tc.status == "unavailable") || (got.Payment != nil) != (tc.status == "available") {
				t.Fatalf("details=%+v", got)
			}
		})
	}
}
