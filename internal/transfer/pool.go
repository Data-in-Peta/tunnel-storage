// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package transfer moves file data between client and storage in parallel.
//
// A Pool owns a fixed number of worker goroutines (8 by default). Each
// worker holds its own multiplexed stream and sends requests on it one at a
// time, so streams are never shared between goroutines. Callers submit work
// from any number of goroutines; the pool caps how many requests are on the
// wire at once.
package transfer

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/protocol"
)

var ErrClosed = errors.New("transfer: pool closed")

type result struct {
	msg protocol.Message
	err error
}

type job struct {
	ctx context.Context
	req protocol.Message
	out chan result
}

// Pool is safe for concurrent use.
type Pool struct {
	opener   protocol.Opener
	workers  int
	chunk    int
	compress string // "auto", "on" or "off"
	// resumeDir keeps the progress of large transfers; "" = no resuming.
	resumeDir string
	log       *slog.Logger

	peerZstd atomic.Int32 // storage reads compressed frames: 0 unknown, 1 yes, -1 no
	probing  atomic.Bool

	win       *window
	jobs      chan *job
	done      chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup
	bufs      sync.Pool

	mirrors  atomic.Pointer[MirrorSet]
	backlog  atomic.Pointer[Backlog]
	inFlight atomic.Int32
	requests atomic.Uint64
	bytesOut atomic.Uint64
	bytesIn  atomic.Uint64
}

// NewPool starts cfg.Workers workers that open streams with o.
func NewPool(o protocol.Opener, cfg config.Transfer, log *slog.Logger) *Pool {
	cfg.SetDefaults()
	p := &Pool{
		opener:   o,
		workers:  cfg.Workers,
		chunk:    cfg.ChunkSize,
		compress: cfg.Compression,
		log:      log.With("component", "transfer"),
		win:      newWindow(cfg.Workers, cfg.ChunkSize),
		// Unbuffered: a successful send means a worker owns the job and
		// will always answer it.
		jobs: make(chan *job),
		done: make(chan struct{}),
	}
	p.bufs.New = func() any {
		b := make([]byte, p.chunk)
		return &b
	}
	p.wg.Add(p.workers)
	for i := range p.workers {
		go p.worker(i)
	}
	return p
}

func (p *Pool) Workers() int   { return p.workers }
func (p *Pool) ChunkSize() int { return p.chunk }

type Stats struct {
	Workers  int
	Window   int // chunks allowed in flight right now
	Chunk    int // current chunk size in bytes
	InFlight int
	Requests uint64
	BytesOut uint64
	BytesIn  uint64
}

func (p *Pool) Stats() Stats {
	limit, chunk := p.win.snapshot()
	return Stats{
		Workers:  p.workers,
		Window:   limit,
		Chunk:    chunk,
		InFlight: int(p.inFlight.Load()),
		Requests: p.requests.Load(),
		BytesOut: p.bytesOut.Load(),
		BytesIn:  p.bytesIn.Load(),
	}
}

// Close stops the workers after their current request finishes.
func (p *Pool) Close() {
	p.closeOnce.Do(func() { close(p.done) })
	p.wg.Wait()
}

// Do runs req on the next free worker and returns the response. A peer
// error reply is returned as *protocol.RemoteError. Creates and writes are
// also copied to the folder's healthy replicas (see SetMirrors).
func (p *Pool) Do(ctx context.Context, req protocol.Message) (protocol.Message, error) {
	if ms := p.mirrorsFor(req); len(ms) > 0 {
		return p.doMirrored(ctx, req, ms)
	}
	msg, err := p.do(ctx, req)
	if err == nil {
		p.recordMissed(req, nil)
	}
	return msg, err
}

func (p *Pool) do(ctx context.Context, req protocol.Message) (protocol.Message, error) {
	j := &job{ctx: ctx, req: req, out: make(chan result, 1)}
	select {
	case p.jobs <- j:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.done:
		return nil, ErrClosed
	}
	r := <-j.out
	return r.msg, r.err
}

func (p *Pool) worker(id int) {
	defer p.wg.Done()
	w := &workerStream{opener: p.opener, pool: p}
	defer w.reset()
	for {
		select {
		case <-p.done:
			return
		case j := <-p.jobs:
			p.inFlight.Add(1)
			msg, err := w.roundTrip(j.ctx, j.req)
			for attempt := 1; attempt < maxAttempts && retryable(j, err); attempt++ {
				p.log.Debug("retrying after connection error", "worker", id, "type", j.req.Type(), "err", err)
				select {
				case <-time.After(time.Duration(attempt) * 200 * time.Millisecond):
				case <-j.ctx.Done():
				}
				msg, err = w.roundTrip(j.ctx, j.req)
				if _, ok := j.req.(*protocol.Close); ok && isCode(err, protocol.CodeBadHandle) {
					// The first attempt closed it before the link broke.
					msg, err = &protocol.OK{}, nil
				}
			}
			p.inFlight.Add(-1)
			p.requests.Add(1)
			if err != nil && j.ctx.Err() == nil {
				p.log.Debug("request failed", "worker", id, "type", j.req.Type(), "err", err)
			}
			j.out <- result{msg, err}
		}
	}
}

const maxAttempts = 4

// retryable reports whether a failed request may simply be sent again on a
// new stream: the link broke (not a reply from the storage) and repeating
// the request has the same effect as sending it once.
func retryable(j *job, err error) bool {
	if err == nil || j.ctx.Err() != nil {
		return false
	}
	var re *protocol.RemoteError
	if errors.As(err, &re) {
		return false
	}
	return retryableType(j.req)
}

// retryableType reports whether sending req twice has the same effect as
// sending it once.
func retryableType(req protocol.Message) bool {
	switch req.(type) {
	case *protocol.Read, *protocol.Write, *protocol.Stat, *protocol.ReadDir,
		*protocol.StatFS, *protocol.ListExports, *protocol.SetAttr,
		*protocol.PutFile, *protocol.GetFile, *protocol.Close:
		return true
	}
	return false
}

// workerStream is a persistent stream used by exactly one worker.
type workerStream struct {
	opener protocol.Opener
	pool   *Pool
	st     net.Conn
	c      *protocol.Conn
	seq    uint32
}

func (w *workerStream) reset() {
	if w.st != nil {
		w.st.Close()
		w.st, w.c = nil, nil
	}
}

func (w *workerStream) roundTrip(ctx context.Context, req protocol.Message) (protocol.Message, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if w.st != nil && !retryableType(req) && w.c.IdleClosed(w.st) {
		// The storage restarted or the link dropped while this stream was
		// idle; a request that cannot be repeated must not be sent on it.
		w.reset()
	}
	if w.st == nil {
		st, err := w.opener.Open()
		if err != nil {
			return nil, fmt.Errorf("open stream: %w", err)
		}
		w.st, w.c = st, protocol.NewConn(st)
	}
	st := w.st
	dl, _ := ctx.Deadline()
	_ = st.SetDeadline(dl)
	stop := context.AfterFunc(ctx, func() { st.SetDeadline(time.Unix(1, 0)) })

	w.seq++
	w.c.SetCompress(w.pool.wantCompress())
	err := w.c.WriteMsg(w.seq, req)
	var resp protocol.Message
	if err == nil {
		var rid uint32
		rid, resp, err = w.c.ReadMsg()
		if err == nil && rid != w.seq {
			err = fmt.Errorf("protocol: response id %d for request %d", rid, w.seq)
		}
	}
	interrupted := !stop()
	if err != nil || interrupted {
		// The stream may hold a half-read frame; never reuse it.
		w.reset()
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if err != nil {
			return nil, err
		}
	}
	if e, ok := resp.(*protocol.Error); ok {
		return nil, e.Err()
	}
	if l, ok := resp.(*protocol.ListExportsResp); ok {
		w.pool.learn(l.Features)
	}
	return resp, nil
}

// wantCompress reports whether large requests should be compressed now:
// the storage must read compressed frames, and in "auto" mode streams must
// go through the relay (a LAN is usually faster than compressing).
func (p *Pool) wantCompress() bool {
	if p.compress == "off" || p.compress == "" {
		return false
	}
	switch p.peerZstd.Load() {
	case -1:
		return false
	case 0:
		p.probe()
		return false
	}
	if p.compress == "auto" {
		if d, ok := p.opener.(interface{ Direct() bool }); ok && d.Direct() {
			return false
		}
	}
	return true
}

// probe asks the storage once for its features.
func (p *Pool) probe() {
	if !p.probing.CompareAndSwap(false, true) {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		if _, err := p.Do(ctx, &protocol.ListExports{}); err != nil {
			p.probing.Store(false) // try again with a later request
		}
	}()
}

func (p *Pool) learn(features []string) {
	if slices.Contains(features, protocol.FeatureZstd) {
		p.peerZstd.Store(1)
	} else {
		p.peerZstd.Store(-1)
	}
}

func (p *Pool) getBuf() *[]byte  { return p.bufs.Get().(*[]byte) }
func (p *Pool) putBuf(b *[]byte) { p.bufs.Put(b) }

// forEach calls fn for 0..n-1 with at most limit calls running at once. The
// first error cancels the remaining calls and is returned.
func forEach(ctx context.Context, n, limit int, fn func(ctx context.Context, i int) error) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	sem := make(chan struct{}, limit)
	var wg sync.WaitGroup
loop:
	for i := range n {
		select {
		case sem <- struct{}{}:
		case <-ctx.Done():
			break loop
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if err := fn(ctx, i); err != nil {
				cancel(err)
			}
		}()
	}
	wg.Wait()
	if ctx.Err() != nil {
		return context.Cause(ctx)
	}
	return nil
}

func isCode(err error, code protocol.ErrCode) bool {
	var re *protocol.RemoteError
	return errors.As(err, &re) && re.Code == code
}
