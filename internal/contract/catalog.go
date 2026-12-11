package contract

import "time"

// CatalogItem is a display projection. Reservations own the live inventory.
type CatalogItem struct {
	ID         int    `json:"id"`
	Name       string `json:"name"`
	PriceCents int    `json:"price_cents"`
}
type PriceChange struct {
	PriceCents int `json:"price_cents"`
}

const CatalogTopic = "catalog.product-updated.v1"
const DemoProductID = 9001

type ProductUpdated struct {
	EventID   string    `json:"event_id"`
	ProductID int       `json:"product_id"`
	Type      string    `json:"message_type"`
	Version   int       `json:"version"`
	At        time.Time `json:"occurred_at"`
}
