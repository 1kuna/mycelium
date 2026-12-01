package myce

import (
	"sync"
	"time"
)

// Safe for concurrent queue observation and worker I/O, including time advances.
type workerFakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *workerFakeClock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *workerFakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}
