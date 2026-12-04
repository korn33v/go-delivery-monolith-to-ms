package router

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"time"

	"example.com/strangler/internal/config"
	"example.com/strangler/internal/contract"
	"example.com/strangler/internal/observability"
	"example.com/strangler/internal/resilience"
	"example.com/strangler/internal/stockclient"
	"github.com/gin-gonic/gin"
	"github.com/prometheus/client_golang/prometheus"
)

type stockDemo struct {
	client     *stockclient.Client
	breaker    *resilience.Breaker
	retry      resilience.RetryConfig
	timeout    time.Duration
	rejections prometheus.Counter
}

func (g *Gateway) RegisterResilience(r *gin.Engine, cfg *config.Config, t *observability.Telemetry) {
	if !cfg.Bool("RESILIENCE_DEMO", false) {
		r.GET("/api/v1/migration", g.Migration)
		return
	}
	ms := func(key string, fallback int) time.Duration {
		return time.Duration(cfg.Int(key, fallback)) * time.Millisecond
	}
	breaker := resilience.NewBreaker(resilience.BreakerConfig{
		Threshold: max(1, cfg.Int("BREAKER_THRESHOLD", 3)),
		OpenFor:   ms("BREAKER_OPEN_MS", 5000),
		Probes:    max(1, cfg.Int("BREAKER_PROBES", 1)),
	}, time.Now)
	rejections := prometheus.NewCounter(prometheus.CounterOpts{
		Name: "stock_breaker_rejected_total", Help: "Stock requests rejected by the gateway circuit breaker.",
	})
	t.Registry.MustRegister(rejections)
	t.Registry.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{
		Name: "stock_breaker_state", Help: "Stock circuit breaker state (0=CLOSED, 1=OPEN, 2=HALF_OPEN)",
	}, func() float64 {
		switch breaker.State() {
		case resilience.Open:
			return 1
		case resilience.HalfOpen:
			return 2
		default:
			return 0
		}
	}))
	g.demo = &stockDemo{
		client:  &stockclient.Client{URL: cfg.String("STOCK_URL", "http://localhost:8082"), HTTP: observability.Client()},
		breaker: breaker, timeout: ms("STOCK_TIMEOUT_MS", 1200), rejections: rejections,
		retry: resilience.RetryConfig{
			Attempts: max(1, cfg.Int("RETRY_ATTEMPTS", 3)), InitialDelay: ms("RETRY_INITIAL_MS", 200),
			MaxDelay: ms("RETRY_MAX_DELAY_MS", 800), Timeout: ms("RETRY_TIMEOUT_MS", 2500),
			Multiplier: max(1, cfg.Int("RETRY_MULTIPLIER", 2)),
		},
	}
	bucket := resilience.NewBucket(max(1, cfg.Int("RATE_PER_SECOND", 5)), max(1, cfg.Int("RATE_BURST", 5)), time.Now)
	r.GET("/api/v1/migration", bucket.Limit, g.Migration)
	r.POST("/__demo/breaker/reset", func(c *gin.Context) { breaker.Reset(); c.Status(204) })
	r.POST("/__demo/rate/reset", func(c *gin.Context) { bucket.Reset(); c.Status(204) })
	r.PUT("/__demo/breaker/reset", func(c *gin.Context) { breaker.Reset(); c.Status(204) })
	r.PUT("/__demo/rate/reset", func(c *gin.Context) { bucket.Reset(); c.Status(204) })
}

func temporaryStock(err error) bool {
	var status *stockclient.HTTPError
	if errors.As(err, &status) {
		return resilience.TransientStatus(status.Status)
	}
	return resilience.NetworkError(err)
}

func technicalStock(err error) bool {
	var status *stockclient.HTTPError
	if errors.As(err, &status) {
		return status.Status >= 500 || status.Status == 408
	}
	return true
}

func (d *stockDemo) read(c *gin.Context) {
	id, err := strconv.Atoi(c.Param("id"))
	if err != nil || id < 1 {
		c.JSON(400, gin.H{"error": "invalid product ID"})
		return
	}
	ctx := c.Request.Context()
	call := func(ctx context.Context) (contract.Product, error) {
		attempt, cancel := context.WithTimeout(ctx, d.timeout)
		defer cancel()
		return d.client.Product(attempt, id)
	}
	var product contract.Product
	switch c.Query("resilience") {
	case "direct":
		product, err = call(ctx)
	case "retry":
		product, err = resilience.Retry(ctx, d.retry, temporaryStock, call)
	case "", "breaker":
		err = d.breaker.Do(ctx, technicalStock, func() error {
			var failure error
			product, failure = call(ctx)
			return failure
		})
	default:
		c.JSON(400, gin.H{"error": "unknown resilience mode"})
		return
	}
	if err == nil {
		c.Header("X-Backend", "stock-service")
		c.JSON(200, product)
		return
	}
	var status *stockclient.HTTPError
	switch {
	case errors.Is(err, resilience.ErrOpen):
		d.rejections.Inc()
		c.JSON(http.StatusServiceUnavailable, gin.H{"error": "stock circuit breaker is open"})
	case errors.As(err, &status) && status.Status < 500:
		c.JSON(status.Status, gin.H{"error": status.Error()})
	default:
		c.JSON(http.StatusBadGateway, gin.H{"error": "stock upstream unavailable"})
	}
}
