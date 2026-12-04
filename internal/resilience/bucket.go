package resilience

import (
	"math"
	"strconv"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

type Bucket struct {
	mu                     sync.Mutex
	now                    func() time.Time
	rate, capacity, tokens float64
	last                   time.Time
}

func NewBucket(rate, capacity int, now func() time.Time) *Bucket {
	return &Bucket{now: now, rate: float64(rate), capacity: float64(capacity), tokens: float64(capacity), last: now()}
}

func (b *Bucket) take() (bool, int) {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := b.now()
	b.tokens = min(b.capacity, b.tokens+now.Sub(b.last).Seconds()*b.rate)
	b.last = now
	if b.tokens >= 1 {
		b.tokens--
		return true, 0
	}
	return false, int(math.Ceil((1 - b.tokens) / b.rate))
}

func (b *Bucket) Reset() {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.tokens, b.last = b.capacity, b.now()
}

func (b *Bucket) Limit(c *gin.Context) {
	ok, wait := b.take()
	if !ok {
		c.Header("Retry-After", strconv.Itoa(wait))
		c.AbortWithStatusJSON(429, gin.H{"error": "too many requests"})
		return
	}
	c.Next()
}
