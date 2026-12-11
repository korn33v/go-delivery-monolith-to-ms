package repository

import (
	"context"
	"example.com/strangler/internal/catalogcache"
	"example.com/strangler/internal/contract"
	"example.com/strangler/stock-service/internal/domain"
)

const ListKey = "stock:catalog:v1:list"

type CatalogExercise struct {
	domain.Catalog
	View *catalogcache.View
}

func (r *CatalogExercise) List(ctx context.Context) ([]contract.CatalogItem, error) {
	// TODO: Cache-Aside for the display list. View provides JSON and instrumentation.
	return r.Catalog.List(ctx)
}
func (r *CatalogExercise) ChangePrice(ctx context.Context, id, price int) error {
	// TODO: invalidate the list after a successful write.
	return r.Catalog.ChangePrice(ctx, id, price)
}
