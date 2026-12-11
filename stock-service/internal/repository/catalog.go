package repository

import (
	"context"
	"database/sql"
	"errors"
	"example.com/strangler/internal/catalogcache"
	"example.com/strangler/internal/contract"
	"example.com/strangler/internal/outbox"
	"example.com/strangler/stock-service/internal/domain"
	"log/slog"
	"strconv"
	"time"
)

const DemoCatalogSchema = "INSERT INTO products(id,name,price_cents,available) VALUES (9001,'Термокружка для семинара',125000,0)"

type CatalogDB struct {
	Stock   *SagaStore
	Outbox  *outbox.Store
	Metrics *catalogcache.Metrics
}

func (r *CatalogDB) query(op string) func() {
	r.Metrics.Queries.WithLabelValues(op).Inc()
	slog.Info("database_read", "operation", op)
	start := time.Now()
	return func() { r.Metrics.DBTime.WithLabelValues(op).Observe(time.Since(start).Seconds()) }
}

func (r *CatalogDB) Card(ctx context.Context, id int) (contract.CatalogItem, error) {
	defer r.query("card")()
	p, err := r.Stock.GetContext(ctx, id)
	return contract.CatalogItem{ID: p.ID, Name: p.Name, PriceCents: p.PriceCents}, err
}

func (r *CatalogDB) List(ctx context.Context) ([]contract.CatalogItem, error) {
	defer r.query("list")()
	rows, err := r.Stock.DB.QueryContext(ctx, "SELECT id,name,price_cents FROM products ORDER BY id")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	result := []contract.CatalogItem{}
	for rows.Next() {
		var item contract.CatalogItem
		if err := rows.Scan(&item.ID, &item.Name, &item.PriceCents); err != nil {
			return nil, err
		}
		result = append(result, item)
	}
	return result, rows.Err()
}

func (r *CatalogDB) ChangePrice(ctx context.Context, id, price int) error {
	tx, err := r.Stock.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var changed int
	err = tx.QueryRowContext(ctx, "UPDATE products SET price_cents=$2 WHERE id=$1 RETURNING id", id, price).Scan(&changed)
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ErrNotFound
	}
	if err != nil {
		return err
	}
	e := contract.ProductUpdated{EventID: contract.ID("product-"), ProductID: id, Type: "ProductUpdated", Version: 1, At: time.Now().UTC()}
	if err = r.Outbox.EnqueueJSON(ctx, tx, e.EventID, contract.CatalogTopic, strconv.Itoa(id), e); err != nil {
		return err
	}
	return tx.Commit()
}
