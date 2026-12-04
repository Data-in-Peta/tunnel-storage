// Organization: Data in Peta
// Author: Arpana Shrivastva

package relay

import (
	"hash/maphash"
	"sync"
)

// shardCount spreads keys over independent locks, so lookups and updates
// for different agents never wait on each other.
const shardCount = 64

// shardMap is a concurrent map split into shards, each with its own lock.
type shardMap[K comparable, V any] struct {
	seed   maphash.Seed
	shards [shardCount]shard[K, V]
}

type shard[K comparable, V any] struct {
	mu sync.RWMutex
	m  map[K]V
	_  [32]byte // keeps neighbouring shard locks off the same cache line
}

func newShardMap[K comparable, V any]() *shardMap[K, V] {
	sm := &shardMap[K, V]{seed: maphash.MakeSeed()}
	for i := range sm.shards {
		sm.shards[i].m = map[K]V{}
	}
	return sm
}

func (sm *shardMap[K, V]) shard(k K) *shard[K, V] {
	return &sm.shards[maphash.Comparable(sm.seed, k)%shardCount]
}

func (sm *shardMap[K, V]) Load(k K) (V, bool) {
	sh := sm.shard(k)
	sh.mu.RLock()
	v, ok := sh.m[k]
	sh.mu.RUnlock()
	return v, ok
}

// Swap stores v and returns the previous value, if any.
func (sm *shardMap[K, V]) Swap(k K, v V) (V, bool) {
	sh := sm.shard(k)
	sh.mu.Lock()
	old, ok := sh.m[k]
	sh.m[k] = v
	sh.mu.Unlock()
	return old, ok
}

func (sm *shardMap[K, V]) Store(k K, v V) { sm.Swap(k, v) }

// DeleteIf removes k when match approves its current value.
func (sm *shardMap[K, V]) DeleteIf(k K, match func(V) bool) bool {
	sh := sm.shard(k)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	if v, ok := sh.m[k]; ok && match(v) {
		delete(sh.m, k)
		return true
	}
	return false
}

// Update replaces the value of k with fn's result atomically; keep=false
// deletes it.
func (sm *shardMap[K, V]) Update(k K, fn func(old V, ok bool) (v V, keep bool)) {
	sh := sm.shard(k)
	sh.mu.Lock()
	defer sh.mu.Unlock()
	old, ok := sh.m[k]
	if v, keep := fn(old, ok); keep {
		sh.m[k] = v
	} else if ok {
		delete(sh.m, k)
	}
}

// Range calls fn for every entry, one shard at a time; fn must not modify
// the map. Entries added or removed meanwhile may or may not be seen.
func (sm *shardMap[K, V]) Range(fn func(K, V) bool) {
	for i := range sm.shards {
		sh := &sm.shards[i]
		sh.mu.RLock()
		type kv struct {
			k K
			v V
		}
		items := make([]kv, 0, len(sh.m))
		for k, v := range sh.m {
			items = append(items, kv{k, v})
		}
		sh.mu.RUnlock()
		for _, it := range items {
			if !fn(it.k, it.v) {
				return
			}
		}
	}
}

// set is an immutable set of strings; updates copy it, so readers never lock.
type set map[string]struct{}

func (s set) has(k string) bool { _, ok := s[k]; return ok }

func newSet(items []string) set {
	out := make(set, len(items))
	for _, it := range items {
		out[it] = struct{}{}
	}
	return out
}

// addMember adds member to the set stored under k.
func addMember(sm *shardMap[string, set], k, member string) {
	sm.Update(k, func(old set, _ bool) (set, bool) {
		if old.has(member) {
			return old, true
		}
		next := make(set, len(old)+1)
		for m := range old {
			next[m] = struct{}{}
		}
		next[member] = struct{}{}
		return next, true
	})
}

// removeMember removes member from the set under k, dropping empty sets.
func removeMember(sm *shardMap[string, set], k, member string) {
	sm.Update(k, func(old set, ok bool) (set, bool) {
		if !ok || !old.has(member) {
			return old, ok
		}
		next := make(set, len(old))
		for m := range old {
			if m != member {
				next[m] = struct{}{}
			}
		}
		return next, len(next) > 0
	})
}
