// Organization: Data in Peta
// Author: Arpana Shrivastva

package storage

import (
	"io/fs"
	"log/slog"
	"path/filepath"
	"sync/atomic"
	"time"
)

const quotaRefresh = 5 * time.Minute

// usageCache measures the bytes used by an export in the background, since
// walking a large folder on every "df" would be far too slow.
type usageCache struct {
	path  string
	log   *slog.Logger
	bytes atomic.Uint64
	done  chan struct{}
}

func newUsageCache(path string, log *slog.Logger) *usageCache {
	u := &usageCache{path: path, log: log, done: make(chan struct{})}
	go u.loop()
	return u
}

func (u *usageCache) used() uint64 { return u.bytes.Load() }
func (u *usageCache) stop()        { close(u.done) }

func (u *usageCache) loop() {
	t := time.NewTicker(quotaRefresh)
	defer t.Stop()
	for {
		u.measure()
		select {
		case <-u.done:
			return
		case <-t.C:
		}
	}
}

func (u *usageCache) measure() {
	start := time.Now()
	var total uint64
	_ = filepath.WalkDir(u.path, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.Type().IsRegular() {
			if fi, err := d.Info(); err == nil {
				total += uint64(fi.Size())
			}
		}
		return nil
	})
	u.bytes.Store(total)
	u.log.Debug("measured export usage", "path", u.path, "bytes", total, "took", time.Since(start))
}
