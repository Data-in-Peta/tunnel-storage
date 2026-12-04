// Organization: Data in Peta
// Author: Arpana Shrivastva

package integration

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/transfer"
)

// BenchmarkTransfer moves a file between client and storage through the
// server, with and without end-to-end encryption:
//
//	go test ./test/integration -run '^$' -bench Transfer
//
// "loopback" shows the CPU cost of the tunnel itself. "slow-link" limits
// every TCP connection to 2 MiB/s per direction, like a lossy WAN path
// where one connection cannot use the whole line, and compares one
// connection with the default of several.
func BenchmarkTransfer(b *testing.B) {
	for _, link := range []struct {
		name  string
		size  int
		rate  int
		lanes []int
	}{
		{"loopback", 64 << 20, 0, []int{config.DefaultConnections}},
		{"slow-link", 8 << 20, 2 << 20, []int{1, config.DefaultConnections}},
	} {
		for _, lanes := range link.lanes {
			for _, encrypt := range []bool{false, true} {
				mode := "plain"
				if encrypt {
					mode = "encrypted"
				}
				name := fmt.Sprintf("%s/connections=%d/%s", link.name, lanes, mode)
				b.Run(name, func(b *testing.B) {
					benchTransfer(b, link.size, link.rate, lanes, encrypt)
				})
			}
		}
	}
}

func benchTransfer(b *testing.B, size, rate, lanes int, encrypt bool) {
	e := startRelay(b)
	e.srv.SetIdleLimit(time.Minute)
	addr := e.addr
	if rate > 0 {
		addr = startProxy(b, e.addr, rate).addr
	}
	me, nas := newIdentity(b), newIdentity(b)
	dir := b.TempDir()
	shares := []config.Share{{Name: "data", Path: dir, Clients: []config.Grant{{ID: me.ID()}}}}

	so := via(storageOptions(b, e, nas, shares, encrypt), addr)
	so.Upstream.Connections = lanes
	so.Upstream.Heartbeat = time.Second
	runAgent(b, so)
	co := via(e.options(b, protocol.RoleClient, "pc", me), addr)
	co.Upstream.Connections = lanes
	co.Upstream.Heartbeat = time.Second
	cli := runAgent(b, co)
	deadline := time.Now().Add(5 * time.Second)
	for cli.cur.Load() == nil || len(storagesOf(b, cli.cur.Load())) == 0 {
		if time.Now().After(deadline) {
			b.Fatal("client did not see the storage")
		}
		time.Sleep(10 * time.Millisecond)
	}
	s := cli.cur.Load()

	src := filepath.Join(b.TempDir(), "src.bin")
	data := make([]byte, size)
	rand.Read(data)
	if err := os.WriteFile(src, data, 0o644); err != nil {
		b.Fatal(err)
	}
	pool := transfer.NewPool(s.Peer(nas.ID()), config.Transfer{}, quiet)
	defer pool.Close()
	ctx := context.Background()
	if _, err := pool.Upload(ctx, "data", src, "/f.bin"); err != nil { // warm up streams
		b.Fatal(err)
	}
	if sec := s.Security(nas.ID()); (sec != "none") != encrypt {
		b.Fatalf("security %q, encrypt=%v", sec, encrypt)
	}

	b.Run("upload", func(b *testing.B) {
		b.SetBytes(int64(size))
		for b.Loop() {
			if _, err := pool.Upload(ctx, "data", src, "/f.bin"); err != nil {
				b.Fatal(err)
			}
		}
	})
	dst := filepath.Join(b.TempDir(), "dst.bin")
	b.Run("download", func(b *testing.B) {
		b.SetBytes(int64(size))
		for b.Loop() {
			if _, err := pool.Download(ctx, "data", "/f.bin", dst); err != nil {
				b.Fatal(err)
			}
		}
	})
}
