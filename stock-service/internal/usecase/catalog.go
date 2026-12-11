package usecase

import (
	"context"
	"example.com/strangler/internal/contract"
	"example.com/strangler/stock-service/internal/domain"
)

type CatalogService struct{ Repository domain.Catalog }

func (s *CatalogService) Card(ctx context.Context, id int) (contract.CatalogItem, error) {
	return s.Repository.Card(ctx, id)
}

func (s *CatalogService) List(ctx context.Context) ([]contract.CatalogItem, error) {
	return s.Repository.List(ctx)
}

func (s *CatalogService) ChangePrice(ctx context.Context, id, price int) error {
	if id != contract.DemoProductID || price < 1 || price > 10000000 {
		return domain.ErrInvalid
	}
	return s.Repository.ChangePrice(ctx, id, price)
}
