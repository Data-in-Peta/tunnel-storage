// Organization: Data in Peta
// Author: Arpana Shrivastva

package relay

import (
	"fmt"
	"sync"
	"testing"
)

// Many goroutines add, remove, read and list members of shared sets at
// once; run with -race.
func TestShardMapConcurrent(t *testing.T) {
	sm := newShardMap[string, set]()
	const workers, keys, rounds = 32, 50, 400
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			member := fmt.Sprintf("m%d", w)
			for i := range rounds {
				k := fmt.Sprintf("k%d", i%keys)
				addMember(sm, k, member)
				if s, ok := sm.Load(k); !ok || !s.has(member) {
					t.Errorf("%s missing %s right after adding it", k, member)
					return
				}
				if i%3 == 0 {
					removeMember(sm, k, member)
				}
				if i%50 == 0 {
					sm.Range(func(string, set) bool { return true })
				}
			}
		})
	}
	wg.Wait()
	for i := range keys {
		k := fmt.Sprintf("k%d", i)
		// Every worker's last round on key i decides whether it stayed.
		want := 0
		if last := rounds - keys + i; last%3 != 0 {
			want = workers
		}
		s, _ := sm.Load(k)
		if len(s) != want {
			t.Errorf("%s has %d members, want %d", k, len(s), want)
		}
	}
	n := 0
	sm.Range(func(string, set) bool { n++; return true })
	if n == 0 || n > keys {
		t.Errorf("range saw %d keys", n)
	}
	if !sm.DeleteIf("k0", func(set) bool { return true }) {
		t.Error("DeleteIf did not delete")
	}
	if _, ok := sm.Load("k0"); ok {
		t.Error("k0 still present")
	}
}

func BenchmarkShardMapLoadParallel(b *testing.B) {
	sm := newShardMap[string, int]()
	for i := range 10000 {
		sm.Store(fmt.Sprint(i), i)
	}
	b.RunParallel(func(pb *testing.PB) {
		i := 0
		for pb.Next() {
			sm.Load(fmt.Sprint(i % 10000))
			if i%10 == 0 {
				sm.Store(fmt.Sprint(i%10000), i)
			}
			i++
		}
	})
}
