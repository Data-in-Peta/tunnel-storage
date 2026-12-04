// Organization: Data in Peta
// Author: Arpana Shrivastva

package transfer

import (
	"context"
	"testing"
	"time"
)

// complete simulates one request that took d, started after the last change.
func complete(t *testing.T, w *window, d time.Duration) {
	t.Helper()
	if _, err := w.acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
	w.mu.Lock()
	w.changed = time.Time{}
	w.mu.Unlock()
	w.release(time.Now().Add(-d), true)
}

func TestWindowAdapts(t *testing.T) {
	w := newWindow(8, 1<<20)
	if l, c := w.snapshot(); l != 8 || c != startChunk {
		t.Fatalf("start = %d x %d", l, c)
	}
	// Fast link: grows to full chunks, one per worker.
	for range 50 {
		complete(t, w, time.Millisecond)
	}
	if l, c := w.snapshot(); l != 8 || c != 1<<20 {
		t.Fatalf("fast link = %d x %d, want 8 x 1MiB", l, c)
	}
	// Slow link: shrinks chunks first, then the number in flight, to a floor.
	for range 50 {
		complete(t, w, 10*time.Second)
	}
	if l, c := w.snapshot(); l != 4 || c != minChunkSize {
		t.Fatalf("slow link = %d x %d, want 4 x %d", l, c, minChunkSize)
	}
	// And recovers when the link gets fast again.
	for range 50 {
		complete(t, w, time.Millisecond)
	}
	if l, c := w.snapshot(); l != 8 || c != 1<<20 {
		t.Fatalf("recovered = %d x %d, want 8 x 1MiB", l, c)
	}
}

func TestWindowOneChangePerRound(t *testing.T) {
	w := newWindow(8, 1<<20)
	start := time.Now().Add(-2 * targetLatency)
	for range 8 {
		w.acquire(context.Background())
	}
	// Eight slow requests from the same round shrink the window only once.
	for range 8 {
		w.release(start, true)
	}
	if _, c := w.snapshot(); c != startChunk/2 {
		t.Fatalf("chunk = %d, want %d", c, startChunk/2)
	}
}

func TestWindowAcquireBlocksAndCancels(t *testing.T) {
	w := newWindow(1, 1<<20)
	w.acquire(context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := w.acquire(ctx); err == nil {
		t.Fatal("acquire beyond the limit should block until cancelled")
	}
	go w.release(time.Now(), true)
	if _, err := w.acquire(context.Background()); err != nil {
		t.Fatal(err)
	}
}
