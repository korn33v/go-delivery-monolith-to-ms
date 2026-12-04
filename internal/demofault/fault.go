// Package demofault injects reversible faults into selected read-only handlers.
package demofault

import (
	"log/slog"
	"sync"
	"time"

	"github.com/gin-gonic/gin"
)

type Fault struct {
	mu        sync.Mutex
	mode      string
	remaining int
}

func (f *Fault) Register(r *gin.Engine, enabled bool) gin.HandlerFunc {
	if !enabled {
		return func(c *gin.Context) { c.Next() }
	}
	r.PUT("/__demo/fault", f.configure)
	return f.inject
}

func (f *Fault) configure(c *gin.Context) {
	var input struct {
		Mode  string `json:"mode"`
		Count int    `json:"count"`
	}
	if c.ShouldBindJSON(&input) != nil || input.Count < 0 || input.Count > 100 {
		c.AbortWithStatus(400)
		return
	}
	switch input.Mode {
	case "off", "temporary", "down", "slow":
	default:
		c.AbortWithStatus(400)
		return
	}
	f.mu.Lock()
	f.mode, f.remaining = input.Mode, input.Count
	f.mu.Unlock()
	c.Status(204)
}

func (f *Fault) inject(c *gin.Context) {
	f.mu.Lock()
	mode := f.mode
	fail := mode == "down" || mode == "temporary" && f.remaining > 0
	if mode == "temporary" && fail {
		f.remaining--
	}
	remaining := f.remaining
	f.mu.Unlock()
	if fail {
		slog.Warn("demo read failure", "mode", mode, "remaining", remaining)
		c.AbortWithStatusJSON(503, gin.H{"error": "demo dependency unavailable"})
		return
	}
	if mode == "slow" {
		timer := time.NewTimer(3 * time.Second)
		defer timer.Stop()
		select {
		case <-timer.C:
		case <-c.Request.Context().Done():
			c.Abort()
			return
		}
	}
	c.Next()
}
