// Organization: Data in Peta
// Author: Arpana Shrivastva

package transfer

import (
	"context"
	"sync"
	"time"
)

// window limits how much bulk data a pool keeps in flight, so that on a slow
// link requests do not queue behind megabytes of other chunks (which would
// also delay heartbeats and stream setup on the shared connection).
//
// It starts small and grows while chunks complete quickly, like TCP slow
// start: first the chunk size up to the configured maximum, then the number
// of chunks in flight. When a chunk takes longer than targetLatency it
// shrinks again, but never below minChunk x minLimit: on lossy links small
// bursts suffer most from retransmission timeouts, so shrinking further
// makes chunks slower, not faster. Changes are applied at most once per
// round trip: only requests that started after the last change may trigger
// the next one.
type window struct {
	mu       sync.Mutex
	wake     chan struct{}
	inflight int
	limit    int
	chunk    int
	changed  time.Time

	minLimit, maxLimit int
	minChunk, maxChunk int
}

const (
	targetLatency = 4 * time.Second
	minChunkSize  = 128 << 10
	startChunk    = 256 << 10
)

// newWindow allows at most one chunk per worker in flight; more would only
// wait for a free worker and make the latency signal meaningless.
func newWindow(workers, maxChunk int) *window {
	w := &window{
		wake:     make(chan struct{}),
		minLimit: max(1, workers/2),
		maxLimit: workers,
		minChunk: min(minChunkSize, maxChunk),
		maxChunk: maxChunk,
	}
	w.limit = workers
	w.chunk = min(startChunk, maxChunk)
	return w
}

// acquire waits for a free slot and returns the chunk size to use.
func (w *window) acquire(ctx context.Context) (int, error) {
	for {
		w.mu.Lock()
		if w.inflight < w.limit {
			w.inflight++
			c := w.chunk
			w.mu.Unlock()
			return c, nil
		}
		ch := w.wake
		w.mu.Unlock()
		select {
		case <-ch:
		case <-ctx.Done():
			return 0, ctx.Err()
		}
	}
}

// release frees a slot and adapts the window to a request that started at
// start; ok is false for failed requests, which carry no timing signal.
func (w *window) release(start time.Time, ok bool) {
	took := time.Since(start)
	w.mu.Lock()
	defer w.mu.Unlock()
	w.inflight--
	close(w.wake)
	w.wake = make(chan struct{})
	if !ok || start.Before(w.changed) {
		return
	}
	switch {
	case took > targetLatency:
		if w.chunk > w.minChunk {
			w.chunk = max(w.minChunk, w.chunk/2)
		} else if w.limit > w.minLimit {
			w.limit = max(w.minLimit, w.limit*3/4)
		} else {
			return
		}
	case took < targetLatency/4:
		if w.chunk < w.maxChunk {
			w.chunk = min(w.maxChunk, w.chunk*2)
		} else if w.limit < w.maxLimit {
			w.limit++
		} else {
			return
		}
	default:
		return
	}
	w.changed = time.Now()
}

func (w *window) snapshot() (limit, chunk int) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.limit, w.chunk
}

// bulk calls fn for consecutive spans covering [off, off+size), as many at
// once as the window allows. The first error cancels the rest.
func (p *Pool) bulk(ctx context.Context, off, size int64, fn func(ctx context.Context, s span) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	var wg sync.WaitGroup
	for done := int64(0); done < size; {
		chunk, err := p.win.acquire(ctx)
		if err != nil {
			break
		}
		s := span{off + done, int(min(int64(chunk), size-done))}
		done += int64(s.len)
		wg.Go(func() {
			start := time.Now()
			err := fn(ctx, s)
			p.win.release(start, err == nil)
			if err != nil {
				cancel(err)
			}
		})
	}
	wg.Wait()
	if err := context.Cause(ctx); err != nil && err != context.Canceled {
		return err
	}
	return ctx.Err()
}
