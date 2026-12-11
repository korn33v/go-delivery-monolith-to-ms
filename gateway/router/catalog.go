package router

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"time"

	"example.com/strangler/internal/bus"
	"example.com/strangler/internal/catalogcache"
	"example.com/strangler/internal/config"
	"example.com/strangler/internal/contract"
	"example.com/strangler/internal/messageerror"
	"example.com/strangler/internal/observability"
	"example.com/strangler/internal/stockclient"
	"github.com/gin-gonic/gin"
	"github.com/segmentio/kafka-go"
)

type catalogView struct {
	view   *catalogcache.View
	client *stockclient.Client
}

func gatewayKey(id int) string { return "gateway:catalog:v1:product:" + strconv.Itoa(id) }
func (v *catalogView) invalidate(ctx context.Context, payload []byte) error {
	var e contract.ProductUpdated
	if json.Unmarshal(payload, &e) != nil || e.Type != "ProductUpdated" || e.Version != 1 || e.EventID == "" || e.ProductID <= 0 || e.At.IsZero() {
		return messageerror.Permanent(errors.New("invalid ProductUpdated v1"))
	}
	if err := v.view.Invalidate(ctx, gatewayKey(e.ProductID)); err != nil {
		return err
	}
	slog.Info("product_event_applied", "event_id", e.EventID, "product_id", e.ProductID)
	return nil
}

// Card godoc
// @Summary Карточка витрины Gateway, инвалидация через Kafka
// @Tags catalog
// @Param id path int true "ID товара"
// @Produce json
// @Success 200 {object} contract.CatalogItem
// @Failure 404 {object} contract.APIError
// @Router /api/v1/catalog/{id} [get]
func (v *catalogView) Card(c *gin.Context) {
	id, err := strconv.Atoi(c.Param("id"))
	if err != nil || id <= 0 {
		c.JSON(400, contract.APIError{Error: "invalid product id"})
		return
	}
	ctx := c.Request.Context()
	key := gatewayKey(id)
	var item contract.CatalogItem
	found, err := v.view.Read(ctx, key, &item, true)
	if !found {
		if err != nil {
			v.view.Metrics.Fallback.Inc()
		}
		item, err = v.client.CatalogCard(ctx, id)
		if err != nil {
			var upstream *stockclient.HTTPError
			status := http.StatusBadGateway
			if errors.As(err, &upstream) && upstream.Status == 404 {
				status = 404
			}
			c.JSON(status, contract.APIError{Error: err.Error()})
			return
		}
		_ = v.view.Write(ctx, key, item, v.view.TTL)
	}
	c.JSON(200, item)
}

// CatalogList godoc
// @Summary Список каталога Stock
// @Tags catalog
// @Produce json
// @Success 200 {array} contract.CatalogItem
// @Router /api/v1/catalog [get]
func (g *Gateway) CatalogList(c *gin.Context) { g.Stock.ServeHTTP(c.Writer, c.Request) }

func (g *Gateway) RegisterCatalog(ctx context.Context, r *gin.Engine, cfg *config.Config, t *observability.Telemetry) (func(), error) {
	setup, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	if err := bus.EnsureTopics(setup, cfg.Brokers(), contract.CatalogTopic, contract.CatalogTopic+".dlq"); err != nil {
		return nil, err
	}
	view, closeStore, err := catalogcache.Configure(cfg, t.Registry, "redis")
	if err != nil {
		return nil, err
	}
	v := catalogView{view, &stockclient.Client{URL: cfg.String("STOCK_URL", "http://stock-service:8082"), HTTP: observability.Client()}}
	r.GET("/api/v1/catalog/:id", v.Card)
	r.GET("/api/v1/catalog", g.CatalogList)
	consumer, stop := context.WithCancel(ctx)
	done := make(chan struct{})
	p := bus.NewProducer(cfg.Brokers(), t)
	go func() {
		defer close(done)
		bus.ConsumeQuarantine(consumer, cfg.Brokers(), contract.CatalogTopic, "gateway-catalog-v1", cfg.Int("DLQ_ATTEMPTS", 3), func(work context.Context, m kafka.Message, attempt int) error { return v.invalidate(work, m.Value) }, p.Publish)
	}()
	return func() {
		stop()
		<-done
		p.Close()
		closeStore()
	}, nil
}
