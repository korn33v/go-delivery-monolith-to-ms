// Package catalogcache contains infrastructure shared by the Stock and Gateway views.
package catalogcache

import (
	"context"
	"sync"
	"time"
)

type Store interface {
	Get(context.Context, string) (string, bool, error)
	Set(context.Context, string, string, time.Duration) error
	Delete(context.Context, string) error
}

type entry struct {
	value   string
	expires time.Time
}

type Local struct {
	mu      sync.Mutex
	entries map[string]entry
	now     func() time.Time
}

func NewLocal(now func() time.Time) *Local { return &Local{entries: make(map[string]entry), now: now} }
func (c *Local) Get(_ context.Context, key string) (string, bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	e, ok := c.entries[key]
	if ok && !c.now().Before(e.expires) {
		delete(c.entries, key)
		ok = false
	}
	if !ok {
		return "", false, nil
	}
	return e.value, true, nil
}

func (c *Local) Set(_ context.Context, key, value string, ttl time.Duration) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	// Bound the classroom cache, including expired keys that are never read again.
	if _, exists := c.entries[key]; !exists && len(c.entries) >= 256 {
		for victim := range c.entries {
			delete(c.entries, victim)
			break
		}
	}
	c.entries[key] = entry{value, c.now().Add(ttl)}
	return nil
}

func (c *Local) Delete(_ context.Context, key string) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.entries, key)
	return nil
}
