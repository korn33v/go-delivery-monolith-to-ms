package domain

import (
	"context"
	"example.com/strangler/internal/contract"
)

type Catalog interface {
	Card(context.Context, int) (contract.CatalogItem, error)
	List(context.Context) ([]contract.CatalogItem, error)
	ChangePrice(context.Context, int, int) error
}
