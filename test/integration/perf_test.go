// Organization: Data in Peta
// Author: Arpana Shrivastva

package integration

import (
	"bytes"
	"context"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/identity"
	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/transfer"
)

// meter counts the bytes a client sends and receives on its storage
// streams, and can break the transfer once a limit is passed.
type meter struct {
	o         protocol.Opener
	out, in   atomic.Int64
	limit     int64 // cancel when out+in passes this (0 = never)
	cancel    context.CancelFunc
	cancelled atomic.Bool
}

func (m *meter) Open() (net.Conn, error) {
	c, err := m.o.Open()
	if err != nil {
		return nil, err
	}
	return &meteredConn{Conn: c, m: m}, nil
}

func (m *meter) add(n int64, counter *atomic.Int64) {
	counter.Add(n)
	if m.limit > 0 && m.out.Load()+m.in.Load() > m.limit && m.cancelled.CompareAndSwap(false, true) {
		m.cancel()
	}
}

type meteredConn struct {
	net.Conn
	m *meter
}

func (c *meteredConn) Write(p []byte) (int, error) {
	n, err := c.Conn.Write(p)
	c.m.add(int64(n), &c.m.out)
	return n, err
}

func (c *meteredConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.m.add(int64(n), &c.m.in)
	return n, err
}

type perfWorld struct {
	e   *env
	st  *identity.Identity
	dir string
	cli interface {
		Peer(string) protocol.Opener
	}
}

func newPerfWorld(t *testing.T, encrypt bool) *perfWorld {
	t.Helper()
	e := startRelay(t)
	st, pc := newIdentity(t), newIdentity(t)
	dir := t.TempDir()
	startStorageEnc(t, e, "nas", st, []config.Share{{Name: "data", Path: dir, Clients: []config.Grant{{ID: pc.ID()}}}}, encrypt)
	cli := connect(t, relaxed(e.options(t, protocol.RoleClient, "pc", pc)))
	if cli == nil {
		t.Fatal("client did not connect")
	}
	waitStorages(t, cli, st.ID())
	return &perfWorld{e: e, st: st, dir: dir, cli: cli}
}

func (w *perfWorld) pool(t *testing.T, m *meter, compression string) *transfer.Pool {
	m.o = w.cli.Peer(w.st.ID())
	p := transfer.NewPool(m, config.Transfer{Workers: 4, ChunkSize: 64 << 10, Compression: compression}, quiet)
	t.Cleanup(p.Close)
	return p
}

func TestCompressionOverRelay(t *testing.T) {
	for _, encrypt := range []bool{false, true} {
		t.Run(map[bool]string{false: "plain", true: "encrypted"}[encrypt], func(t *testing.T) {
			w := newPerfWorld(t, encrypt)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			text := []byte(strings.Repeat("2026-12-04T10:00:00Z sensor=17 value=0.0042 status=ok\n", 40000))
			src := filepath.Join(t.TempDir(), "log.txt")
			if err := os.WriteFile(src, text, 0o644); err != nil {
				t.Fatal(err)
			}

			sent := map[string]int64{}
			for _, mode := range []string{"off", "on"} {
				m := &meter{}
				p := w.pool(t, m, mode)
				if mode == "on" {
					// The pool learns that the storage reads compressed frames.
					if _, err := p.Do(ctx, &protocol.ListExports{}); err != nil {
						t.Fatal(err)
					}
				}
				if _, err := p.Upload(ctx, "data", src, "/"+mode+".txt"); err != nil {
					t.Fatal(err)
				}
				fileIs(t, w.dir, mode+".txt", text)
				back := filepath.Join(t.TempDir(), "back.txt")
				if _, err := p.Download(ctx, "data", "/"+mode+".txt", back); err != nil {
					t.Fatal(err)
				}
				fileIs(t, filepath.Dir(back), "back.txt", text)
				sent[mode] = m.out.Load() + m.in.Load()
			}
			if sent["on"]*5 > sent["off"] {
				t.Fatalf("compression saved too little: %d bytes with, %d without", sent["on"], sent["off"])
			}
		})
	}
}

func TestUploadResumesAfterBreak(t *testing.T) {
	w := newPerfWorld(t, false)
	resume := t.TempDir()
	src, data := randomFile(t, t.TempDir(), "big.bin", 8<<20)

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	breakCtx, breakIt := context.WithCancel(ctx)
	m := &meter{limit: 5 << 20, cancel: breakIt}
	p := w.pool(t, m, "off")
	p.SetResumeDir(resume)
	if _, err := p.Upload(breakCtx, "data", src, "/big.bin"); err == nil {
		t.Fatal("upload was not interrupted")
	}
	if _, err := os.Stat(filepath.Join(w.dir, "big.bin")); err == nil {
		t.Fatal("partial upload visible under the real name")
	}

	m2 := &meter{}
	p2 := w.pool(t, m2, "off")
	p2.SetResumeDir(resume)
	if _, err := p2.Upload(ctx, "data", src, "/big.bin"); err != nil {
		t.Fatal(err)
	}
	fileIs(t, w.dir, "big.bin", data)
	if got := m2.out.Load(); got > 6<<20 {
		t.Fatalf("resumed upload sent %d bytes of 8 MiB (did not resume)", got)
	}
	ents, _ := os.ReadDir(w.dir)
	if len(ents) != 1 {
		t.Fatalf("leftovers on the storage: %v", ents)
	}
	if left, _ := os.ReadDir(resume); len(left) != 0 {
		t.Fatalf("resume records left: %v", left)
	}

	// A changed file starts over instead of mixing old and new data.
	src2, data2 := randomFile(t, t.TempDir(), "big.bin", 8<<20)
	breakCtx, breakIt = context.WithCancel(ctx)
	m3 := &meter{limit: 5 << 20, cancel: breakIt}
	p3 := w.pool(t, m3, "off")
	p3.SetResumeDir(resume)
	p3.Upload(breakCtx, "data", src2, "/big.bin")
	os.Chtimes(src2, time.Now().Add(time.Hour), time.Now().Add(time.Hour))
	if _, err := p2.Upload(ctx, "data", src2, "/big.bin"); err != nil {
		t.Fatal(err)
	}
	fileIs(t, w.dir, "big.bin", data2)
	if ents, _ := os.ReadDir(w.dir); len(ents) != 1 {
		t.Fatalf("leftovers on the storage after a changed file: %v", ents)
	}
}

func TestDownloadResumesAfterBreak(t *testing.T) {
	w := newPerfWorld(t, false)
	resume := t.TempDir()
	_, data := randomFile(t, w.dir, "big.bin", 8<<20)
	local := filepath.Join(t.TempDir(), "big.bin")

	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	breakCtx, breakIt := context.WithCancel(ctx)
	m := &meter{limit: 5 << 20, cancel: breakIt}
	p := w.pool(t, m, "off")
	p.SetResumeDir(resume)
	if _, err := p.Download(breakCtx, "data", "/big.bin", local); err == nil {
		t.Fatal("download was not interrupted")
	}
	if _, err := os.Stat(local); err == nil {
		t.Fatal("partial download visible under the real name")
	}

	m2 := &meter{}
	p2 := w.pool(t, m2, "off")
	p2.SetResumeDir(resume)
	if _, err := p2.Download(ctx, "data", "/big.bin", local); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(local)
	if !bytes.Equal(got, data) {
		t.Fatal("resumed download differs")
	}
	if n := m2.in.Load(); n > 6<<20 {
		t.Fatalf("resumed download received %d bytes of 8 MiB (did not resume)", n)
	}
	if _, err := os.Stat(local + ".st-part"); err == nil {
		t.Fatal("part file left")
	}

	// Without a resume folder a broken download leaves nothing behind.
	os.Remove(local)
	breakCtx, breakIt = context.WithCancel(ctx)
	m3 := &meter{limit: 2 << 20, cancel: breakIt}
	p3 := w.pool(t, m3, "off")
	p3.Download(breakCtx, "data", "/big.bin", local)
	if ents, _ := os.ReadDir(filepath.Dir(local)); len(ents) != 0 {
		t.Fatalf("leftovers after a broken download: %v", ents)
	}
}
