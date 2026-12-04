// Organization: Data in Peta
// Author: Arpana Shrivastva

package transfer

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"io"
	"io/fs"
	"log/slog"
	"net"
	"os"
	"path"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/mux"
	"storage-tunnel/internal/protocol"
)

// fakeStorage serves a directory with the subset of operations the pool
// uses and records peak request concurrency.
type fakeStorage struct {
	root    string
	delay   time.Duration
	mu      sync.Mutex
	handles map[uint64]*os.File
	next    uint64
	active  atomic.Int32
	peak    atomic.Int32
}

func (f *fakeStorage) path(p string) string {
	return filepath.Join(f.root, filepath.FromSlash(path.Clean("/"+p)))
}

func (f *fakeStorage) file(h uint64) (*os.File, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if fh, ok := f.handles[h]; ok {
		return fh, nil
	}
	return nil, protocol.Errorf(protocol.CodeBadHandle, "%d", h)
}

func attrOf(st fs.FileInfo) protocol.Attr {
	return protocol.Attr{Size: uint64(st.Size()), Mode: uint32(st.Mode()), MTime: st.ModTime().UnixNano()}
}

func (f *fakeStorage) handle(_ context.Context, req protocol.Message) (protocol.Message, error) {
	n := f.active.Add(1)
	defer f.active.Add(-1)
	for {
		p := f.peak.Load()
		if n <= p || f.peak.CompareAndSwap(p, n) {
			break
		}
	}
	time.Sleep(f.delay)

	switch m := req.(type) {
	case *protocol.Open:
		flags := os.O_RDONLY
		if m.Flags&protocol.OpenAccMask == protocol.OpenWrite {
			flags = os.O_WRONLY
		}
		if m.Flags&protocol.OpenCreate != 0 {
			flags |= os.O_CREATE
		}
		if m.Flags&protocol.OpenTruncate != 0 {
			flags |= os.O_TRUNC
		}
		if m.Flags&protocol.OpenExclusive != 0 {
			flags |= os.O_EXCL
		}
		fh, err := os.OpenFile(f.path(m.Path), flags, fs.FileMode(m.Mode))
		if err != nil {
			return nil, err
		}
		st, _ := fh.Stat()
		f.mu.Lock()
		f.next++
		h := f.next
		f.handles[h] = fh
		f.mu.Unlock()
		return &protocol.OpenResp{Handle: h, Attr: attrOf(st)}, nil
	case *protocol.Read:
		fh, err := f.file(m.Handle)
		if err != nil {
			return nil, err
		}
		buf := make([]byte, m.Size)
		n, err := fh.ReadAt(buf, m.Offset)
		if err != nil && err != io.EOF {
			return nil, err
		}
		return &protocol.ReadResp{Data: buf[:n], EOF: err == io.EOF}, nil
	case *protocol.Write:
		fh, err := f.file(m.Handle)
		if err != nil {
			return nil, err
		}
		n, err := fh.WriteAt(m.Data, m.Offset)
		if err != nil {
			return nil, err
		}
		return &protocol.WriteResp{Written: uint32(n)}, nil
	case *protocol.Close:
		f.mu.Lock()
		fh := f.handles[m.Handle]
		delete(f.handles, m.Handle)
		f.mu.Unlock()
		if fh == nil {
			return nil, protocol.Errorf(protocol.CodeBadHandle, "%d", m.Handle)
		}
		return &protocol.OK{}, fh.Close()
	case *protocol.SetAttr:
		t := time.Unix(0, m.MTime)
		return &protocol.OK{}, os.Chtimes(f.path(m.Path), t, t)
	case *protocol.Mkdir:
		return &protocol.OK{}, os.Mkdir(f.path(m.Path), fs.FileMode(m.Mode))
	case *protocol.Rename:
		return &protocol.OK{}, os.Rename(f.path(m.OldPath), f.path(m.NewPath))
	case *protocol.Remove:
		return &protocol.OK{}, os.Remove(f.path(m.Path))
	case *protocol.ReadDir:
		ents, err := os.ReadDir(f.path(m.Path))
		if err != nil {
			return nil, err
		}
		resp := &protocol.ReadDirResp{}
		for _, e := range ents {
			st, err := e.Info()
			if err != nil {
				return nil, err
			}
			resp.Entries = append(resp.Entries, protocol.DirEntry{Name: e.Name(), Attr: attrOf(st)})
		}
		return resp, nil
	}
	return nil, protocol.Errorf(protocol.CodeUnsupported, "%T", req)
}

func newTestPool(t *testing.T, workers int, delay time.Duration) (*Pool, *fakeStorage) {
	t.Helper()
	log := slog.New(slog.DiscardHandler)
	a, b := net.Pipe()
	cli, err := mux.Client(a, log)
	if err != nil {
		t.Fatal(err)
	}
	srv, err := mux.Server(b, log)
	if err != nil {
		t.Fatal(err)
	}
	fake := &fakeStorage{root: t.TempDir(), delay: delay, handles: map[uint64]*os.File{}}
	ctx, cancel := context.WithCancel(context.Background())
	go protocol.Serve(ctx, srv, fake.handle, log)

	pool := NewPool(cli, config.Transfer{Workers: workers, ChunkSize: 64 << 10}, log)
	t.Cleanup(func() {
		pool.Close()
		cancel()
		cli.Close()
		srv.Close()
	})
	return pool, fake
}

func randomFile(t *testing.T, name string, size int) []byte {
	t.Helper()
	data := make([]byte, size)
	rand.Read(data)
	if err := os.WriteFile(name, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return data
}

func TestUploadDownloadUsesAllWorkers(t *testing.T) {
	pool, fake := newTestPool(t, 8, 5*time.Millisecond)
	ctx := context.Background()
	local := filepath.Join(t.TempDir(), "big.bin")
	data := randomFile(t, local, 3<<20+123) // 49 chunks, not chunk-aligned

	n, err := pool.Upload(ctx, "data", local, "big.bin")
	if err != nil || n != int64(len(data)) {
		t.Fatalf("Upload = %d, %v", n, err)
	}
	if got, _ := os.ReadFile(filepath.Join(fake.root, "big.bin")); !bytes.Equal(got, data) {
		t.Fatal("uploaded content differs")
	}
	if p := fake.peak.Load(); p != 8 {
		t.Fatalf("peak concurrent requests = %d, want 8", p)
	}

	back := filepath.Join(t.TempDir(), "back.bin")
	if _, err := pool.Download(ctx, "data", "big.bin", back); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(back); !bytes.Equal(got, data) {
		t.Fatal("downloaded content differs")
	}
	if s := pool.Stats(); s.InFlight != 0 || s.BytesOut != uint64(len(data)) || s.BytesIn != uint64(len(data)) {
		t.Fatalf("stats = %+v", s)
	}
}

func TestParallelReadWriteAt(t *testing.T) {
	pool, _ := newTestPool(t, 8, 0)
	ctx := context.Background()
	o, err := pool.open(ctx, "data", "f", protocol.OpenWrite|protocol.OpenCreate, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 1<<20+7)
	rand.Read(data)
	if n, err := pool.WriteAt(ctx, o.Handle, 10, data); err != nil || n != len(data) {
		t.Fatalf("WriteAt = %d, %v", n, err)
	}
	pool.closeHandle(ctx, o.Handle)

	r, err := pool.open(ctx, "data", "f", protocol.OpenRead, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.closeHandle(ctx, r.Handle)
	got, err := pool.ReadAt(ctx, r.Handle, 10, len(data)+500) // past EOF
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, data) {
		t.Fatalf("ReadAt returned %d bytes, want %d", len(got), len(data))
	}
}

func TestTreeTransferManyFiles(t *testing.T) {
	pool, fake := newTestPool(t, 8, time.Millisecond)
	ctx := context.Background()
	src := t.TempDir()
	want := map[string][]byte{}
	for i, rel := range []string{"a.txt", "sub/b.bin", "sub/deep/c.bin", "sub/deep/d.txt", "e.bin", "f.bin", "g.bin", "h.bin", "i.bin", "j.bin"} {
		p := filepath.Join(src, filepath.FromSlash(rel))
		os.MkdirAll(filepath.Dir(p), 0o755)
		want[rel] = randomFile(t, p, i*50_000)
	}
	os.Mkdir(filepath.Join(src, "empty"), 0o755)

	st, err := pool.UploadTree(ctx, "data", src, "copy")
	if err != nil {
		t.Fatal(err)
	}
	if st.Files != int64(len(want)) {
		t.Fatalf("uploaded %d files, want %d", st.Files, len(want))
	}
	if p := fake.peak.Load(); p != 8 {
		t.Fatalf("peak concurrent requests = %d, want 8", p)
	}

	dst := t.TempDir()
	if _, err := pool.DownloadTree(ctx, "data", "copy", dst); err != nil {
		t.Fatal(err)
	}
	for rel, data := range want {
		got, err := os.ReadFile(filepath.Join(dst, filepath.FromSlash(rel)))
		if err != nil || !bytes.Equal(got, data) {
			t.Errorf("%s: content mismatch (%v)", rel, err)
		}
	}
	if fi, err := os.Stat(filepath.Join(dst, "empty")); err != nil || !fi.IsDir() {
		t.Error("empty directory not recreated")
	}
}

func TestCancelStopsTransfer(t *testing.T) {
	pool, _ := newTestPool(t, 8, 20*time.Millisecond)
	local := filepath.Join(t.TempDir(), "big.bin")
	randomFile(t, local, 4<<20)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := pool.Upload(ctx, "data", local, "big.bin"); err == nil {
		t.Fatal("expected cancellation error")
	}
	// Workers must recover and serve new requests after the cancel.
	if _, err := pool.Upload(context.Background(), "data", local, "big2.bin"); err != nil {
		t.Fatalf("pool unusable after cancel: %v", err)
	}
}

func TestRemoteErrorPropagates(t *testing.T) {
	pool, _ := newTestPool(t, 8, 0)
	_, err := pool.Download(context.Background(), "data", "missing", filepath.Join(t.TempDir(), "x"))
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("want not-exist error, got %v", err)
	}
}
