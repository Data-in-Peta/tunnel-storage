// Organization: Data in Peta
// Author: Arpana Shrivastva

package mount

import (
	"context"
	"sync"
	"syscall"
	"time"

	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/transfer"
)

// opTimeout bounds one request so a stalled link shows up as an error
// instead of a hung program.
const opTimeout = 60 * time.Second

// writesInFlight is how many writes of one open file run at once.
const writesInFlight = 16

// coalesceMax is the largest write built from consecutive small writes.
const coalesceMax = 1 << 20

// A sequential reader fetches readAheadWindow at once (the pool splits it
// into parallel chunk requests), doubling with every window read through,
// up to readAheadMax, so long copies over slow links keep enough in flight.
const (
	readAheadWindow = 4 << 20
	readAheadMax    = 16 << 20
)

// fileOptions tune a file for what the local file system sends.
type fileOptions struct {
	// coalesce joins consecutive small writes into larger requests.
	coalesce bool
	// readAhead fetches ahead of sequential readers of read-only handles.
	readAhead bool
}

func newFile(pool *transfer.Pool, handle uint64, p string, flags uint32, attr protocol.Attr, o fileOptions) *file {
	f := &file{pool: pool, handle: handle, path: p, attr: attr,
		writable: flags&protocol.OpenAccMask != protocol.OpenRead,
		append:   flags&protocol.OpenAppend != 0,
		coalesce: o.coalesce,
		sem:      make(chan struct{}, writesInFlight)}
	f.readAhead = o.readAhead && !f.writable
	return f
}

// file is an open remote file. Writes are sent in the background, several
// at once, so a high-latency link still moves data quickly; the first error
// is reported by the next write, flush, fsync or close.
type file struct {
	pool      *transfer.Pool
	handle    uint64
	path      string
	writable  bool
	append    bool
	coalesce  bool
	readAhead bool

	sem chan struct{}
	wg  sync.WaitGroup

	mu      sync.Mutex
	err     error
	pending map[int64]int64 // offset -> end of writes in flight
	closed  bool
	wbuf    []byte // consecutive writes not sent yet, starting at woff
	woff    int64
	attr    protocol.Attr // at open, then size and times as written locally

	rmu     sync.Mutex
	cur     *block // read-ahead blocks
	ahead   *block
	lastEnd int64
	window  int // current read-ahead size
}

// wait sends buffered writes, blocks until every write in flight is done
// and returns the first error since the last wait.
func (f *file) wait() syscall.Errno {
	f.mu.Lock()
	bo, b := f.woff, f.wbuf
	f.wbuf = nil
	f.mu.Unlock()
	if len(b) > 0 {
		f.send(bo, b)
	}
	f.wg.Wait()
	f.mu.Lock()
	defer f.mu.Unlock()
	err := f.err
	f.err = nil
	return errno(err)
}

func (f *file) overlaps(off, end int64) bool {
	for o, e := range f.pending {
		if off < e && o < end {
			return true
		}
	}
	return false
}

// localAttr is the file's attributes including writes still in flight.
func (f *file) localAttr() protocol.Attr {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.attr
}

// wrote extends the local size after a write accepted at off.
func (f *file) wrote(off int64, n int) {
	f.mu.Lock()
	if end := uint64(off) + uint64(n); end > f.attr.Size {
		f.attr.Size = end
	}
	f.attr.MTime = time.Now().UnixNano()
	f.mu.Unlock()
}

// truncated records a size set explicitly.
func (f *file) truncated(size uint64) {
	f.mu.Lock()
	f.attr.Size, f.attr.MTime = size, time.Now().UnixNano()
	f.mu.Unlock()
}

func (f *file) writeAt(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	n, e := f.write(ctx, data, off)
	if e == 0 {
		f.wrote(off, int(n))
	}
	return n, e
}

func (f *file) write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	if !f.writable {
		return 0, syscall.EBADF
	}
	if f.append {
		// Appends must land in order.
		if e := f.wait(); e != 0 {
			return 0, e
		}
		wctx, cancel := context.WithTimeout(ctx, opTimeout)
		defer cancel()
		resp, err := f.pool.Do(wctx, &protocol.Write{Handle: f.handle, Offset: off, Data: data})
		if err != nil {
			return 0, errno(err)
		}
		return writtenOf(resp, len(data))
	}
	for {
		f.mu.Lock()
		if err := f.err; err != nil {
			f.err = nil
			f.mu.Unlock()
			return 0, errno(err)
		}
		if f.coalesce {
			if len(f.wbuf) > 0 && off == f.woff+int64(len(f.wbuf)) && len(f.wbuf)+len(data) <= coalesceMax {
				f.wbuf = append(f.wbuf, data...)
				f.mu.Unlock()
				return uint32(len(data)), 0
			}
			if len(f.wbuf) == 0 && len(data) < coalesceMax {
				f.wbuf = append(make([]byte, 0, coalesceMax), data...)
				f.woff = off
				f.mu.Unlock()
				return uint32(len(data)), 0
			}
		}
		bo, b := f.woff, f.wbuf
		f.wbuf = nil
		f.mu.Unlock()
		if len(b) > 0 {
			if e := f.send(bo, b); e != 0 {
				return 0, e
			}
			continue
		}
		if e := f.send(off, append([]byte(nil), data...)); e != 0 {
			return 0, e
		}
		return uint32(len(data)), 0
	}
}

// send writes buf at off in the background; buf must not be reused.
func (f *file) send(off int64, buf []byte) syscall.Errno {
	end := off + int64(len(buf))
	f.mu.Lock()
	busy := f.overlaps(off, end)
	f.mu.Unlock()
	if busy {
		// Rewriting a range still in flight: let it land first.
		f.wg.Wait()
	}
	f.sem <- struct{}{}
	f.mu.Lock()
	if f.pending == nil {
		f.pending = map[int64]int64{}
	}
	f.pending[off] = end
	f.mu.Unlock()
	f.wg.Add(1)
	go func() {
		defer f.wg.Done()
		defer func() { <-f.sem }()
		wctx, cancel := context.WithTimeout(context.Background(), opTimeout)
		defer cancel()
		resp, err := f.pool.Do(wctx, &protocol.Write{Handle: f.handle, Offset: off, Data: buf})
		if err == nil {
			if _, e := writtenOf(resp, len(buf)); e != 0 {
				err = e
			}
		}
		f.mu.Lock()
		delete(f.pending, off)
		if err != nil && f.err == nil {
			f.err = err
		}
		f.mu.Unlock()
	}()
	return 0
}

func writtenOf(resp protocol.Message, want int) (uint32, syscall.Errno) {
	r, ok := resp.(*protocol.WriteResp)
	if !ok {
		return 0, syscall.EIO
	}
	if int(r.Written) != want {
		return r.Written, syscall.EIO
	}
	return r.Written, 0
}

func (f *file) readAt(ctx context.Context, size int, off int64) ([]byte, syscall.Errno) {
	if f.writable {
		if e := f.wait(); e != 0 {
			return nil, e
		}
	}
	if f.readAhead {
		return f.readCached(ctx, size, off)
	}
	return f.fetch(ctx, size, off)
}

func (f *file) fetch(ctx context.Context, size int, off int64) ([]byte, syscall.Errno) {
	rctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	data, err := f.pool.ReadAt(rctx, f.handle, off, size)
	if err != nil && len(data) == 0 {
		return nil, errno(err)
	}
	return data, 0
}

// block is a range fetched (or being fetched) for a sequential reader. A
// block shorter than want ends at the end of the file.
type block struct {
	off  int64
	want int
	data []byte
	err  syscall.Errno
	done chan struct{}
}

func (f *file) startBlock(off int64, want int) *block {
	b := &block{off: off, want: want, done: make(chan struct{})}
	go func() {
		defer close(b.done)
		b.data, b.err = f.fetch(context.Background(), want, off)
	}()
	return b
}

func (b *block) covers(pos int64) bool { return pos >= b.off && pos < b.off+int64(b.want) }

// readCached serves reads from read-ahead blocks: sequential readers get
// whole windows fetched in parallel, the next one while they read.
func (f *file) readCached(ctx context.Context, size int, off int64) ([]byte, syscall.Errno) {
	f.rmu.Lock()
	defer f.rmu.Unlock()
	seq := off == f.lastEnd
	if !seq || f.window == 0 {
		f.window = readAheadWindow
	}
	out := make([]byte, 0, size)
	pos := off
	for len(out) < size {
		var b *block
		switch {
		case f.cur != nil && f.cur.covers(pos):
			b = f.cur
		case f.ahead != nil && f.ahead.covers(pos):
			f.cur, f.ahead = f.ahead, nil
			b = f.cur
		default:
			want := size - len(out)
			if seq {
				want = max(want, f.window)
			}
			f.cur, f.ahead = f.startBlock(pos, want), nil
			b = f.cur
		}
		select {
		case <-b.done:
		case <-ctx.Done():
			return nil, syscall.EINTR
		}
		if b.err != 0 {
			f.cur = nil
			if len(out) > 0 {
				break
			}
			return nil, b.err
		}
		start := int(pos - b.off)
		if start >= len(b.data) {
			break // end of file
		}
		n := min(len(b.data)-start, size-len(out))
		out = append(out, b.data[start:start+n]...)
		pos += int64(n)
		if len(b.data) < b.want && pos >= b.off+int64(len(b.data)) {
			break // end of file
		}
	}
	f.lastEnd = pos
	if seq && f.ahead == nil && f.cur != nil && pos >= f.cur.off+int64(f.cur.want)/2 {
		f.window = min(f.window*2, readAheadMax)
		f.ahead = f.startBlock(f.cur.off+int64(f.cur.want), f.window)
	}
	return out, 0
}

func (f *file) fsync(ctx context.Context) syscall.Errno {
	if e := f.wait(); e != 0 {
		return e
	}
	sctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	_, err := f.pool.Do(sctx, &protocol.Fsync{Handle: f.handle})
	return errno(err)
}

func (f *file) release() syscall.Errno {
	e := f.wait()
	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return e
	}
	f.closed = true
	f.mu.Unlock()
	f.rmu.Lock()
	for _, b := range []*block{f.cur, f.ahead} {
		if b != nil {
			<-b.done
		}
	}
	f.cur, f.ahead = nil, nil
	f.rmu.Unlock()
	cctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	if _, err := f.pool.Do(cctx, &protocol.Close{Handle: f.handle}); err != nil && e == 0 {
		e = errno(err)
	}
	return e
}
