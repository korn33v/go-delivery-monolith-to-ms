package handler

import (
	"errors"

	"example.com/strangler/internal/contract"
	"example.com/strangler/order-service/internal/domain"
	"example.com/strangler/order-service/internal/usecase"
	"github.com/gin-gonic/gin"
)

// Details godoc
// @Summary Детали заказа с дополнительным статусом платежа (Saga)
// @Tags saga
// @Produce json
// @Param id path string true "ID заказа"
// @Success 200 {object} contract.OrderDetails
// @Failure 404 {object} contract.APIError
// @Failure 503 {object} contract.APIError
// @Router /api/v1/orders/{id}/details [get]
func Details(view usecase.OrderDetails) gin.HandlerFunc {
	return func(c *gin.Context) {
		saga, payment, status, err := view.Read(c.Request.Context(), c.Param("id"))
		switch {
		case errors.Is(err, domain.ErrNotFound):
			c.JSON(404, contract.APIError{Error: "order not found"})
		case err != nil:
			c.JSON(503, contract.APIError{Error: "order unavailable"})
		default:
			c.Header("X-Backend", "order-service")
			c.JSON(200, contract.OrderDetails{SagaOrder: sagaDTO(saga), Payment: payment, PaymentStatus: status, Degraded: status == "unavailable"})
		}
	}
}
