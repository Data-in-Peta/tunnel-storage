// Organization: Data in Peta
// Author: Arpana Shrivastva

package relay

import (
	"net"
	"sync"
	"time"
)

// Limits protect the server from floods and guessing. Rejections are
// silent: the connection is closed, or a claim is ignored, without saying
// why.
type Limits struct {
	// ConnRate and ConnBurst limit new connections per source IP.
	ConnRate  float64
	ConnBurst float64
	// FailCost is charged to the source IP for a failed handshake, so
	// repeated bad attempts lock it out quickly.
	FailCost float64
	// MaxHandshakes caps handshakes in progress at once.
	MaxHandshakes int
	// ReqRate and ReqBurst limit server requests (announce, listings) per
	// session.
	ReqRate  float64
	ReqBurst float64
	// Caps on what one announcement may contain.
	MaxClients  int
	MaxShares   int
	MaxReplicas int
	MaxSettings int
	// MaxHolders caps the storages keeping copies of one folder.
	MaxHolders int
}

func DefaultLimits() Limits {
	return Limits{
		ConnRate: 20, ConnBurst: 200, FailCost: 20, MaxHandshakes: 512,
		ReqRate: 20, ReqBurst: 100,
		MaxClients: 10000, MaxShares: 256, MaxReplicas: 64, MaxSettings: 64,
		MaxHolders: 16,
	}
}

// bucket is a token bucket; tokens refill at rate per second up to burst.
type bucket struct {
	mu     sync.Mutex
	tokens float64
	last   time.Time
}

func (b *bucket) take(cost, rate, burst float64, now time.Time) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.last.IsZero() {
		b.tokens = burst
	} else {
		b.tokens = min(burst, b.tokens+now.Sub(b.last).Seconds()*rate)
	}
	b.last = now
	if b.tokens < cost {
		return false
	}
	b.tokens -= cost
	return true
}

// charge takes cost even if that leaves the bucket negative (a penalty).
func (b *bucket) charge(cost, rate, burst float64, now time.Time) {
	b.take(0, rate, burst, now)
	b.mu.Lock()
	b.tokens -= cost
	b.mu.Unlock()
}

// ipLimiter keeps one bucket per source IP in a sharded map.
type ipLimiter struct {
	buckets *shardMap[string, *bucket]
}

func newIPLimiter() *ipLimiter { return &ipLimiter{buckets: newShardMap[string, *bucket]()} }

func (l *ipLimiter) get(ip string) *bucket {
	if b, ok := l.buckets.Load(ip); ok {
		return b
	}
	var b *bucket
	l.buckets.Update(ip, func(old *bucket, ok bool) (*bucket, bool) {
		if ok {
			b = old
		} else {
			b = &bucket{}
		}
		return b, true
	})
	return b
}

// sweep drops buckets idle for longer than idle.
func (l *ipLimiter) sweep(idle time.Duration) {
	cutoff := time.Now().Add(-idle)
	var stale []string
	l.buckets.Range(func(ip string, b *bucket) bool {
		b.mu.Lock()
		old := b.last.Before(cutoff)
		b.mu.Unlock()
		if old {
			stale = append(stale, ip)
		}
		return true
	})
	for _, ip := range stale {
		l.buckets.DeleteIf(ip, func(b *bucket) bool {
			b.mu.Lock()
			defer b.mu.Unlock()
			return b.last.Before(cutoff)
		})
	}
}

func hostOf(addr net.Addr) string {
	if h, _, err := net.SplitHostPort(addr.String()); err == nil {
		return h
	}
	return addr.String()
}
