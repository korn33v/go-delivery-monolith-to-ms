package delivery

import (
	"example.com/strangler/internal/contract"
	"example.com/strangler/internal/httpapi"
	"github.com/gin-gonic/gin"
	"strconv"
)

// List godoc
// @Summary Каталог товаров (профиль кеширования)
// @Tags catalog
// @Produce json
// @Success 200 {array} contract.CatalogItem
// @Router /api/v1/catalog [get]
func (h *Handler) List(c *gin.Context) {
	items, err := h.Catalog.List(c.Request.Context())
	if err != nil {
		respondError(c, err)
		return
	}
	c.JSON(200, items)
}

// ChangePrice godoc
// @Summary Изменить цену учебной термокружки после проверки диапазона
// @Tags catalog
// @Accept json
// @Param id path int true "Учебный товар 9001"
// @Param price body contract.PriceChange true "Цена в копейках"
// @Success 204
// @Failure 400 {object} contract.APIError
// @Router /__demo/catalog/{id}/price [put]
func (h *Handler) ChangePrice(c *gin.Context) {
	id, err := strconv.Atoi(c.Param("id"))
	var change contract.PriceChange
	if err != nil || httpapi.Decode(c, &change) != nil {
		c.JSON(400, contract.APIError{Error: "invalid price request"})
		return
	}
	if err = h.Catalog.ChangePrice(c.Request.Context(), id, change.PriceCents); err != nil {
		respondError(c, err)
		return
	}
	c.Status(204)
}
