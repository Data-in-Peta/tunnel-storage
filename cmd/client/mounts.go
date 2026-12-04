// Organization: Data in Peta
// Author: Arpana Shrivastva

package main

import (
	"fmt"
	"log/slog"
	"sync"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/mount"
	"storage-tunnel/internal/transfer"
)

// pools holds the transfer pool of every online storage; mounts read it on
// each request, so they keep working across reconnects.
type pools struct {
	mu sync.RWMutex
	m  map[string]*transfer.Pool
}

func newPools() *pools { return &pools{m: map[string]*transfer.Pool{}} }

func (p *pools) get(id string) *transfer.Pool {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.m[id]
}

func (p *pools) set(id string, pool *transfer.Pool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if pool == nil {
		delete(p.m, id)
	} else {
		p.m[id] = pool
	}
}

// mounts keeps one mounted partition per configured share. Mounts stay up
// while a storage or the server is offline; requests then fail with "Host
// is down" until it is back.
type mounts struct {
	log    *slog.Logger
	pools  *pools
	mu     sync.Mutex
	active map[string]*activeMount // by target
	failed map[string]string       // by target: why mounting failed
	warned bool
}

type activeMount struct {
	m        *mount.Mount
	storage  string
	share    string
	volume   string
	readOnly bool
}

func newMounts(p *pools, log *slog.Logger) *mounts {
	return &mounts{log: log, pools: p, active: map[string]*activeMount{}, failed: map[string]string{}}
}

// sync mounts new shares and unmounts removed or changed ones.
func (ms *mounts) sync(cfg *config.Client) {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	if err := mount.Supported(); err != nil {
		if !ms.warned {
			ms.log.Warn("shares are not mounted as partitions", "reason", err)
			ms.warned = true
		}
		return
	}
	want := map[string]bool{}
	for _, st := range cfg.Storages {
		for _, m := range st.Mounts {
			if m.Disabled {
				continue
			}
			key := config.TargetKey(m.Target)
			want[key] = true
			if a := ms.active[key]; a != nil {
				if a.storage == st.ID && a.share == m.Share && a.volume == m.VolumeName && a.readOnly == m.ReadOnly {
					continue
				}
				a.m.Unmount()
				delete(ms.active, key)
			}
			id := st.ID
			mt, err := mount.New(mount.Options{
				Target: m.Target, Share: m.Share, Volume: m.VolumeName, ReadOnly: m.ReadOnly,
				Source: func() *transfer.Pool { return ms.pools.get(id) },
				Log:    ms.log,
			})
			if err != nil {
				msg := fmt.Sprintf("share %s of %s: cannot mount on %s: %v", m.Share, st.Name, m.Target, err)
				if ms.failed[key] != msg {
					ms.log.Warn("could not mount share", "storage", st.Name, "share", m.Share, "target", m.Target, "err", err)
				}
				ms.failed[key] = msg
				continue
			}
			delete(ms.failed, key)
			ms.log.Info("share mounted", "storage", st.Name, "share", m.Share, "drive", m.VolumeName, "target", m.Target, "read_only", m.ReadOnly)
			ms.active[key] = &activeMount{m: mt, storage: st.ID, share: m.Share, volume: m.VolumeName, readOnly: m.ReadOnly}
		}
	}
	for key, a := range ms.active {
		if !want[key] {
			a.m.Unmount()
			delete(ms.active, key)
			ms.log.Info("share unmounted", "share", a.share)
		}
	}
	for key := range ms.failed {
		if !want[key] {
			delete(ms.failed, key)
		}
	}
}

// problems lists shares that could not be mounted.
func (ms *mounts) problems() []string {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	out := make([]string, 0, len(ms.failed))
	for _, p := range ms.failed {
		out = append(out, p)
	}
	return out
}

// close unmounts everything (the agent is stopping).
func (ms *mounts) close() {
	ms.mu.Lock()
	defer ms.mu.Unlock()
	for key, a := range ms.active {
		a.m.Unmount()
		delete(ms.active, key)
	}
}
