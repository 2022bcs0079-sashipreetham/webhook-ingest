package stats

import "sync"

// AccountStats is a point-in-time view of one account's totals.
type AccountStats struct {
	CallCount        int64
	TotalDurationSec int64
}

// Cache holds per-account running totals.
type Cache struct {
	mu sync.RWMutex
	m  map[string]*AccountStats
}

// NewCache returns an empty cache.
func NewCache() *Cache {
	return &Cache{m: make(map[string]*AccountStats)}
}

// Load replaces the cache contents with the supplied durable statistics.
func (c *Cache) Load(accountStats map[string]AccountStats) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.m = make(map[string]*AccountStats, len(accountStats))

	for accountID, s := range accountStats {
		stats := s
		c.m[accountID] = &stats
	}
}

// Get returns a snapshot of an account's totals. Unknown accounts read as zero.
func (c *Cache) Get(accountID string) AccountStats {
	c.mu.RLock()
	defer c.mu.RUnlock()

	s, ok := c.m[accountID]
	if !ok {
		return AccountStats{}
	}

	return *s
}

// Record folds one completed call into an account's running totals.
func (c *Cache) Record(accountID string, durationSec int) {
	c.mu.Lock()
	defer c.mu.Unlock()

	s, ok := c.m[accountID]
	if !ok {
		s = &AccountStats{}
		c.m[accountID] = s
	}

	s.CallCount++
	s.TotalDurationSec += int64(durationSec)
}
