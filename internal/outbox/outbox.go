// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package outbox implements store-and-forward for a client: changes made
// while a storage is offline are queued on local disk and delivered in
// order when it comes back.
//
// Each entry is a JSON file named by its queue time, so several processes
// (the background client and one-off commands) can enqueue safely; uploads
// keep a private copy of the file data next to the entry.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"

	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/transfer"
)

type Op string

const (
	OpPut    Op = "put"
	OpMkdir  Op = "mkdir"
	OpRemove Op = "remove"
	OpRmdir  Op = "rmdir"
	OpRename Op = "rename"
)

type Entry struct {
	Name      string    `json:"-"` // file name stem; defines the order
	Op        Op        `json:"op"`
	Share     string    `json:"share"`
	Path      string    `json:"path"`
	NewPath   string    `json:"new_path,omitempty"`
	Size      int64     `json:"size,omitempty"`
	Mode      uint32    `json:"mode,omitempty"` // permission bits of the original file
	Queued    time.Time `json:"queued"`
	Attempts  int       `json:"attempts,omitempty"`
	LastError string    `json:"last_error,omitempty"`
}

func (e Entry) String() string {
	switch e.Op {
	case OpRename:
		return fmt.Sprintf("rename %s:%s -> %s", e.Share, e.Path, e.NewPath)
	case OpPut:
		return fmt.Sprintf("upload %s:%s (%d bytes)", e.Share, e.Path, e.Size)
	}
	return fmt.Sprintf("%s %s:%s", e.Op, e.Share, e.Path)
}

// Outbox is the queue for one storage. It is safe for concurrent use.
type Outbox struct {
	dir string
	mu  sync.Mutex
}

func Open(dir string) (*Outbox, error) {
	if err := os.MkdirAll(filepath.Join(dir, "failed"), 0o700); err != nil {
		return nil, err
	}
	return &Outbox{dir: dir}, nil
}

func (o *Outbox) Dir() string { return o.dir }

// newName returns a unique, time-ordered entry name.
func (o *Outbox) newName() string {
	return fmt.Sprintf("%020d-%d", time.Now().UnixNano(), os.Getpid())
}

func (o *Outbox) writeEntry(dir string, e Entry) error {
	data, err := json.MarshalIndent(e, "", "  ")
	if err != nil {
		return err
	}
	final := filepath.Join(dir, e.Name+".json")
	tmp := final + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, final)
}

func (o *Outbox) dataFile(name string) string { return filepath.Join(o.dir, name+".data") }

// Enqueue queues an operation that carries no file data.
func (o *Outbox) Enqueue(op Op, share, p, newPath string) (Entry, error) {
	if op == OpPut {
		return Entry{}, errors.New("use EnqueuePut for uploads")
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	e := Entry{Name: o.newName(), Op: op, Share: share, Path: p, NewPath: newPath, Queued: time.Now()}
	return e, o.writeEntry(o.dir, e)
}

// EnqueuePut copies local into the outbox so later edits to the original do
// not change what gets delivered.
func (o *Outbox) EnqueuePut(share, local, remote string) (Entry, error) {
	src, err := os.Open(local)
	if err != nil {
		return Entry{}, err
	}
	defer src.Close()
	st, err := src.Stat()
	if err != nil {
		return Entry{}, err
	}
	if !st.Mode().IsRegular() {
		return Entry{}, fmt.Errorf("%s: not a regular file", local)
	}

	o.mu.Lock()
	name := o.newName()
	o.mu.Unlock()
	data := o.dataFile(name)
	tmp := data + ".tmp"
	dst, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return Entry{}, err
	}
	n, err := io.Copy(dst, src)
	if cerr := dst.Close(); err == nil {
		err = cerr
	}
	if err == nil {
		err = os.Chtimes(tmp, st.ModTime(), st.ModTime())
	}
	if err == nil {
		err = os.Rename(tmp, data)
	}
	if err != nil {
		os.Remove(tmp)
		return Entry{}, fmt.Errorf("queue %s: %w", local, err)
	}
	e := Entry{Name: name, Op: OpPut, Share: share, Path: remote, Size: n, Mode: uint32(st.Mode().Perm()), Queued: time.Now()}
	if err := o.writeEntry(o.dir, e); err != nil {
		os.Remove(data)
		return Entry{}, err
	}
	return e, nil
}

// EnqueueTree queues a whole local folder: its directories, then its files.
func (o *Outbox) EnqueueTree(share, localDir, remoteDir string) (files int, bytes int64, err error) {
	err = filepath.WalkDir(localDir, func(lp string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(localDir, lp)
		if err != nil {
			return err
		}
		rp := path.Join(remoteDir, filepath.ToSlash(rel))
		switch {
		case d.IsDir():
			_, err = o.Enqueue(OpMkdir, share, rp, "")
		case d.Type().IsRegular():
			var e Entry
			if e, err = o.EnqueuePut(share, lp, rp); err == nil {
				files++
				bytes += e.Size
			}
		}
		return err
	})
	return files, bytes, err
}

func (o *Outbox) list(dir string) ([]Entry, error) {
	ents, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var out []Entry
	for _, d := range ents {
		name, ok := strings.CutSuffix(d.Name(), ".json")
		if !ok || d.IsDir() {
			continue
		}
		data, err := os.ReadFile(filepath.Join(dir, d.Name()))
		if err != nil {
			continue // removed by a concurrent delivery
		}
		var e Entry
		if err := json.Unmarshal(data, &e); err != nil {
			continue
		}
		e.Name = name
		out = append(out, e)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

// Pending lists queued entries in delivery order.
func (o *Outbox) Pending() ([]Entry, error) { return o.list(o.dir) }

// Failed lists entries the storage refused; they are kept for inspection.
func (o *Outbox) Failed() ([]Entry, error) { return o.list(filepath.Join(o.dir, "failed")) }

func (o *Outbox) remove(e Entry) {
	os.Remove(filepath.Join(o.dir, e.Name+".json"))
	os.Remove(o.dataFile(e.Name))
}

func (o *Outbox) fail(e Entry, err error) {
	e.LastError = err.Error()
	failed := filepath.Join(o.dir, "failed")
	if e.Op == OpPut {
		os.Rename(o.dataFile(e.Name), filepath.Join(failed, e.Name+".data"))
	}
	if o.writeEntry(failed, e) == nil {
		os.Remove(filepath.Join(o.dir, e.Name+".json"))
	}
}

// ErrBusy means another process is delivering this outbox right now.
var ErrBusy = errors.New("outbox is being delivered by another process")

const lockStale = 2 * time.Minute

// lock takes a cross-process lock file, breaking it when its owner stopped
// refreshing it (crash).
func (o *Outbox) lock() (func(), error) {
	p := filepath.Join(o.dir, "deliver.lock")
	f, err := os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if errors.Is(err, fs.ErrExist) {
		if st, serr := os.Stat(p); serr == nil && time.Since(st.ModTime()) > lockStale {
			os.Remove(p)
			f, err = os.OpenFile(p, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
		}
	}
	if err != nil {
		if errors.Is(err, fs.ErrExist) {
			return nil, ErrBusy
		}
		return nil, err
	}
	fmt.Fprintf(f, "%d\n", os.Getpid())
	f.Close()
	done := make(chan struct{})
	go func() {
		t := time.NewTicker(lockStale / 4)
		defer t.Stop()
		for {
			select {
			case <-done:
				return
			case now := <-t.C:
				os.Chtimes(p, now, now)
			}
		}
	}()
	return func() { close(done); os.Remove(p) }, nil
}

// Result summarises one delivery run.
type Result struct {
	Delivered int
	Failed    int
	Bytes     int64
}

// Deliver sends queued entries in order through pool. Consecutive uploads
// go out in parallel; other operations act as barriers so order is kept.
// It stops at the first error that suggests the storage is unreachable and
// leaves the rest queued.
func (o *Outbox) Deliver(ctx context.Context, pool *transfer.Pool, log *slog.Logger) (Result, error) {
	var res Result
	unlock, err := o.lock()
	if err != nil {
		return res, err
	}
	defer unlock()

	entries, err := o.Pending()
	if err != nil {
		return res, err
	}
	for i := 0; i < len(entries); {
		j := i + 1
		if entries[i].Op == OpPut {
			for j < len(entries) && entries[j].Op == OpPut {
				j++
			}
		}
		batch := entries[i:j]
		i = j

		errs := make([]error, len(batch))
		var wg sync.WaitGroup
		sem := make(chan struct{}, pool.Workers())
		for k := range batch {
			wg.Add(1)
			sem <- struct{}{}
			go func() {
				defer wg.Done()
				defer func() { <-sem }()
				errs[k] = o.deliverOne(ctx, pool, batch[k])
			}()
		}
		wg.Wait()

		var stop error
		for k, e := range batch {
			switch err := errs[k]; {
			case err == nil:
				o.remove(e)
				res.Delivered++
				res.Bytes += e.Size
				log.Info("delivered queued change", "change", e.String())
			case transient(err):
				if stop == nil {
					stop = err
				}
			default:
				o.fail(e, err)
				res.Failed++
				log.Error("storage refused queued change; moved to failed", "change", e.String(), "err", err)
			}
		}
		if stop != nil {
			return res, stop
		}
	}
	return res, nil
}

// transient reports errors after which retrying later can succeed.
func transient(err error) bool {
	var re *protocol.RemoteError
	if !errors.As(err, &re) {
		return true // network or local trouble
	}
	return re.Code == protocol.CodeUnavailable || re.Code == protocol.CodeIO
}

func (o *Outbox) deliverOne(ctx context.Context, pool *transfer.Pool, e Entry) error {
	switch e.Op {
	case OpPut:
		_, err := pool.Upload(ctx, e.Share, o.dataFile(e.Name), e.Path)
		if errors.Is(err, fs.ErrNotExist) {
			// Parent folder missing on the storage: create it and retry.
			if err := pool.MkdirAll(ctx, e.Share, path.Dir(e.Path)); err != nil {
				return err
			}
			_, err = pool.Upload(ctx, e.Share, o.dataFile(e.Name), e.Path)
		}
		if err != nil || e.Mode == 0 {
			return err
		}
		_, err = pool.Do(ctx, &protocol.SetAttr{Export: e.Share, Path: e.Path, Valid: protocol.SetMode, Mode: e.Mode})
		return err
	case OpMkdir:
		return pool.MkdirAll(ctx, e.Share, e.Path)
	case OpRemove:
		_, err := pool.Do(ctx, &protocol.Remove{Export: e.Share, Path: e.Path})
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	case OpRmdir:
		_, err := pool.Do(ctx, &protocol.Rmdir{Export: e.Share, Path: e.Path})
		if errors.Is(err, fs.ErrNotExist) {
			return nil
		}
		return err
	case OpRename:
		_, err := pool.Do(ctx, &protocol.Rename{Export: e.Share, OldPath: e.Path, NewPath: e.NewPath, Replace: true})
		return err
	}
	return fmt.Errorf("unknown queued operation %q", e.Op)
}
