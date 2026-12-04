// Organization: Data in Peta
// Author: Arpana Shrivastva

package transfer

import "testing"

func TestProgressTracksTheUnbrokenRun(t *testing.T) {
	var saved []int64
	pr := newProgress(100, func(d int64) { saved = append(saved, d) })
	pr.complete(300, 100) // out of order: nothing before it yet
	if pr.flush() != 100 {
		t.Fatalf("base moved past a gap: %d", pr.base)
	}
	pr.complete(100, 100)
	pr.complete(200, 100)
	if got := pr.flush(); got != 400 {
		t.Fatalf("base = %d, want 400", got)
	}
	if len(saved) == 0 || saved[len(saved)-1] != 400 {
		t.Fatalf("saved %v", saved)
	}
	if len(pr.ahead) != 0 {
		t.Fatalf("spans left: %v", pr.ahead)
	}
}
