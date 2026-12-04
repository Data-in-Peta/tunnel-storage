// Organization: Data in Peta
// Author: Arpana Shrivastva

package transfer

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"path"
	"regexp"
	"sync"
	"sync/atomic"
	"time"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/protocol"
)

// Mirror sends copies of one folder's writes to a replica storage. The
// replica addresses the folder by its replica ID.
type Mirror struct {
	StorageID string
	Name      string
	Tag       string
	pool      *Pool
	log       *slog.Logger

	handles sync.Map // main handle -> *mirrorHandle
	backlog Backlog  // records files whose copy broke off; may be nil
	down    atomic.Bool
	copies  atomic.Uint64
	fails   atomic.Uint64
}

type mirrorHandle struct {
	handle uint64
	path   string
}

// mirrorTimeout bounds each copy so a slow replica cannot stall writes to
// the main storage for long; it is dropped instead.
const mirrorTimeout = 30 * time.Second

func NewMirror(o protocol.Opener, storageID, name, tag string, cfg config.Transfer, log *slog.Logger) *Mirror {
	log = log.With("replica", name, "replica_storage", storageID)
	return &Mirror{StorageID: storageID, Name: name, Tag: tag, log: log,
		pool: NewPool(o, cfg, log)}
}

// SetBacklog makes the mirror record files whose copy broke off.
func (m *Mirror) SetBacklog(b Backlog) { m.backlog = b }

// Healthy is false after the replica stopped answering; it then gets no
// more copies until it is replaced by a fresh Mirror.
func (m *Mirror) Healthy() bool { return !m.down.Load() }

// Copies and Failures count requests copied to the replica.
func (m *Mirror) Copies() uint64   { return m.copies.Load() }
func (m *Mirror) Failures() uint64 { return m.fails.Load() }

// Pool is the replica's own transfer pool.
func (m *Mirror) Pool() *Pool { return m.pool }

func (m *Mirror) Close() { m.pool.Close() }

// MirrorSet maps a main folder (export name) to its replicas.
type MirrorSet map[string][]*Mirror

// SetMirrors replaces the replicas that receive copies of writes.
func (p *Pool) SetMirrors(ms MirrorSet) { p.mirrors.Store(&ms) }

// Mirrors returns the current replicas.
func (p *Pool) Mirrors() MirrorSet {
	if ms := p.mirrors.Load(); ms != nil {
		return *ms
	}
	return nil
}

var tempName = regexp.MustCompile(`^\.(.+)\.st-[0-9a-f]{8}\.tmp$`)

// translate returns req addressed to the replica, or nil when req is not
// copied: reads, and deletes or renames other than an upload's own
// temporary file.
func (m *Mirror) translate(req protocol.Message) protocol.Message {
	switch r := req.(type) {
	case *protocol.Mkdir:
		c := *r
		c.Export = m.Tag
		return &c
	case *protocol.PutFile:
		c := *r
		c.Export = m.Tag
		return &c
	case *protocol.SetAttr:
		c := *r
		c.Export = m.Tag
		return &c
	case *protocol.Open:
		if r.Flags&protocol.OpenAccMask == protocol.OpenRead {
			return nil
		}
		c := *r
		c.Export = m.Tag
		c.Flags = c.Flags&^protocol.OpenAccMask | protocol.OpenWrite
		return &c
	case *protocol.Rename:
		if !tempName.MatchString(path.Base(r.OldPath)) {
			return nil
		}
		c := *r
		c.Export = m.Tag
		return &c
	case *protocol.Remove:
		if !tempName.MatchString(path.Base(r.Path)) {
			return nil
		}
		c := *r
		c.Export = m.Tag
		return &c
	case *protocol.Write:
		h, ok := m.handles.Load(r.Handle)
		if !ok {
			return nil
		}
		c := *r
		c.Handle = h.(*mirrorHandle).handle
		return &c
	case *protocol.Close:
		h, ok := m.handles.Load(r.Handle)
		if !ok {
			return nil
		}
		return &protocol.Close{Handle: h.(*mirrorHandle).handle}
	case *protocol.Fsync:
		h, ok := m.handles.Load(r.Handle)
		if !ok {
			return nil
		}
		return &protocol.Fsync{Handle: h.(*mirrorHandle).handle}
	}
	return nil
}

func exportOf(req protocol.Message) string {
	switch r := req.(type) {
	case *protocol.Mkdir:
		return r.Export
	case *protocol.PutFile:
		return r.Export
	case *protocol.SetAttr:
		return r.Export
	case *protocol.Open:
		return r.Export
	case *protocol.Rename:
		return r.Export
	case *protocol.Remove:
		return r.Export
	}
	return ""
}

// mirrorsFor returns the healthy replicas that get a copy of req.
func (p *Pool) mirrorsFor(req protocol.Message) []*Mirror {
	ms := p.Mirrors()
	if len(ms) == 0 {
		return nil
	}
	var out []*Mirror
	switch req.(type) {
	case *protocol.Write, *protocol.Close, *protocol.Fsync:
		// Handle requests go to every replica holding a matching handle.
		for _, list := range ms {
			out = append(out, list...)
		}
	default:
		if exp := exportOf(req); exp != "" {
			out = ms[exp]
		}
	}
	var healthy []*Mirror
	for _, m := range out {
		if m.Healthy() {
			healthy = append(healthy, m)
		}
	}
	return healthy
}

type mirrorResult struct {
	msg protocol.Message
	err error
}

// Backlog remembers changes that replicas known to keep copies of a folder
// did not receive (they were down, or the change is never copied, like a
// rename), so they can be caught up later.
type Backlog interface {
	// Replicas returns the folder's replica tag and the replica storages
	// known to keep copies of it.
	Replicas(export string) (tag string, ids []string)
	// Record notes that replicaID misses the current state of p.
	Record(tag, replicaID, p string)
}

// SetBacklog installs the backlog that records missed copies (nil = none).
func (p *Pool) SetBacklog(b Backlog) {
	if b == nil {
		p.backlog.Store(nil)
		return
	}
	p.backlog.Store(&b)
}

func (p *Pool) getBacklog() Backlog {
	if b := p.backlog.Load(); b != nil {
		return *b
	}
	return nil
}

// changedPath is the path whose content or existence req changes in a way
// replicas should have, or "" (reads, deletes, an upload's temporary file).
func changedPath(req protocol.Message) string {
	var p string
	switch r := req.(type) {
	case *protocol.Mkdir:
		p = r.Path
	case *protocol.PutFile:
		p = r.Path
	case *protocol.SetAttr:
		p = r.Path
	case *protocol.Open:
		if r.Flags&protocol.OpenAccMask == protocol.OpenRead {
			return ""
		}
		p = r.Path
	case *protocol.Rename:
		p = r.NewPath
	default:
		return ""
	}
	if tempName.MatchString(path.Base(p)) {
		return ""
	}
	return path.Clean("/" + p)
}

// createsEntry reports whether req makes a new file or folder. Those run on
// the main storage first and are copied only if it succeeded, so a refused
// create never leaves a file or folder on a replica alone.
func createsEntry(req protocol.Message) bool {
	switch r := req.(type) {
	case *protocol.Mkdir, *protocol.PutFile:
		return true
	case *protocol.Open:
		return r.Flags&protocol.OpenCreate != 0
	}
	return false
}

// doMirrored runs req on the main storage and its copies on the replicas.
// Data goes to all at the same time; creates go to the main storage first.
// The main storage's answer is returned; a replica that fails only loses
// its copy, which is recorded in the backlog.
func (p *Pool) doMirrored(ctx context.Context, req protocol.Message, ms []*Mirror) (protocol.Message, error) {
	type pending struct {
		m    *Mirror
		mreq protocol.Message
		out  chan mirrorResult
	}
	var copies []pending
	for _, m := range ms {
		if mreq := m.translate(req); mreq != nil {
			copies = append(copies, pending{m, mreq, make(chan mirrorResult, 1)})
		}
	}
	start := func(pd pending) {
		go func() {
			msg, err := pd.m.do(ctx, pd.mreq)
			pd.out <- mirrorResult{msg, err}
		}()
	}
	sequential := createsEntry(req)
	if !sequential {
		for _, pd := range copies {
			start(pd)
		}
	}
	msg, err := p.do(ctx, req)
	if sequential {
		for _, pd := range copies {
			if err == nil {
				start(pd)
			} else {
				pd.out <- mirrorResult{err: errSkipped}
			}
		}
	}
	got := map[string]bool{}
	for _, pd := range copies {
		r := <-pd.out
		if r.err == errSkipped {
			continue
		}
		if pd.m.settle(req, msg, err, r) {
			got[pd.m.StorageID] = true
		}
	}
	if err == nil {
		p.recordMissed(req, got)
	}
	return msg, err
}

// errSkipped marks a copy not sent because the main storage refused req.
var errSkipped = errors.New("transfer: copy skipped")

// recordMissed notes req's path for every known replica that did not get
// the change. Renames are never copied (replicas only gain entries), so
// the new name is caught up from the main storage later.
func (p *Pool) recordMissed(req protocol.Message, got map[string]bool) {
	b := p.getBacklog()
	if b == nil {
		return
	}
	cp := changedPath(req)
	if cp == "" {
		return
	}
	tag, ids := b.Replicas(exportOf(req))
	if tag == "" {
		return
	}
	r, isRename := req.(*protocol.Rename)
	userRename := isRename && !tempName.MatchString(path.Base(r.OldPath))
	for _, id := range ids {
		if userRename || !got[id] {
			b.Record(tag, id, cp)
		}
	}
}

// do runs one copy, creating missing parent folders on the replica (it
// may have joined after they were made on the main storage).
func (m *Mirror) do(ctx context.Context, req protocol.Message) (protocol.Message, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), mirrorTimeout)
	defer cancel()
	msg, err := m.pool.do(ctx, req)
	if !errors.Is(err, fs.ErrNotExist) {
		return msg, err
	}
	var parent string
	switch r := req.(type) {
	case *protocol.Mkdir:
		parent = path.Dir(r.Path)
	case *protocol.PutFile:
		parent = path.Dir(r.Path)
	case *protocol.Open:
		parent = path.Dir(r.Path)
	default:
		return msg, err
	}
	if perr := m.pool.MkdirAll(ctx, m.Tag, parent); perr != nil {
		return msg, err
	}
	return m.pool.do(ctx, req)
}

// settle records the outcome of one copy given the main storage's result
// and reports whether the replica has the change.
func (m *Mirror) settle(req, mainMsg protocol.Message, mainErr error, r mirrorResult) bool {
	switch q := req.(type) {
	case *protocol.Open:
		if o, ok := r.msg.(*protocol.OpenResp); ok && r.err == nil {
			h := &mirrorHandle{handle: o.Handle, path: q.Path}
			if mo, ok := mainMsg.(*protocol.OpenResp); ok && mainErr == nil {
				m.handles.Store(mo.Handle, h)
			} else {
				m.drop(h)
			}
		}
	case *protocol.Close:
		m.handles.Delete(q.Handle)
	case *protocol.Write, *protocol.Fsync:
		if r.err != nil {
			// The copy of this file is incomplete; stop writing to it and
			// catch the whole file up later.
			if h, ok := m.handles.LoadAndDelete(handleOf(q)); ok {
				m.drop(h.(*mirrorHandle))
				m.missed(h.(*mirrorHandle).path)
			}
		}
	}
	if r.err == nil {
		m.copies.Add(1)
		return true
	}
	if _, isMkdir := req.(*protocol.Mkdir); isMkdir && errors.Is(r.err, fs.ErrExist) {
		return true
	}
	m.fails.Add(1)
	var re *protocol.RemoteError
	if !errors.As(r.err, &re) {
		if !m.down.Swap(true) {
			m.log.Warn("replica stopped answering; no more copies until it is healthy again", "err", r.err)
		}
		return false
	}
	m.log.Warn("replica refused a copy", "request", req.Type(), "err", r.err)
	return false
}

func handleOf(req protocol.Message) uint64 {
	switch r := req.(type) {
	case *protocol.Write:
		return r.Handle
	case *protocol.Fsync:
		return r.Handle
	}
	return 0
}

// missed records a file whose copy broke off, for catching up later.
func (m *Mirror) missed(p string) {
	if m.backlog == nil || tempName.MatchString(path.Base(p)) {
		return
	}
	m.backlog.Record(m.Tag, m.StorageID, path.Clean("/"+p))
}

// drop closes a replica handle whose copy is abandoned and removes the
// file if it was an upload's temporary file.
func (m *Mirror) drop(h *mirrorHandle) {
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), mirrorTimeout)
		defer cancel()
		_, _ = m.pool.do(ctx, &protocol.Close{Handle: h.handle})
		if tempName.MatchString(path.Base(h.path)) {
			_, _ = m.pool.do(ctx, &protocol.Remove{Export: m.Tag, Path: h.path})
		}
	}()
}
