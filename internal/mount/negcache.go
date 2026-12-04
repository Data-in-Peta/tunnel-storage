// Organization: Data in Peta
// Author: Arpana Shrivastva

package mount

import (
	"sync"
	"time"
)

// negativeTTL is how long a missing path is remembered. Explorer and other
// Windows programs probe the same missing files (desktop.ini, Thumbs.db,
// autorun.inf, ...) over and over; changes made through this drive clear
// the cache at once, changes by other clients show up within the TTL.
const negativeTTL = time.Second

// negCache remembers paths the storage reported missing.
type negCache struct {
	mu      sync.Mutex
	missing map[string]time.Time // path -> expiry
}

func (c *negCache) has(p string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	exp, ok := c.missing[p]
	if ok && time.Now().After(exp) {
		delete(c.missing, p)
		return false
	}
	return ok
}

func (c *negCache) add(p string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.missing == nil || len(c.missing) > 4096 {
		c.missing = map[string]time.Time{}
	}
	c.missing[p] = time.Now().Add(negativeTTL)
}

// clear forgets everything, after a change made through this drive.
func (c *negCache) clear() {
	c.mu.Lock()
	c.missing = nil
	c.mu.Unlock()
}
