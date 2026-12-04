package delivery

import (
	"context"
	"database/sql"
	"errors"
	"log/slog"

	"example.com/strangler/internal/contract"
	"github.com/gin-gonic/gin"
)

func PaymentStatus(read func(context.Context, string) (string, error)) gin.HandlerFunc {
	return func(c *gin.Context) {
		state, err := read(c.Request.Context(), c.Param("id"))
		switch {
		case errors.Is(err, sql.ErrNoRows):
			c.JSON(404, gin.H{"error": "no payment record"})
		case err != nil:
			slog.Warn("payment status read failed", "error", err)
			c.JSON(503, gin.H{"error": "ledger unavailable"})
		default:
			c.JSON(200, contract.PaymentDetails{State: state})
		}
	}
}
