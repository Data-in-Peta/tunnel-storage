// Organization: Data in Peta
// Author: Arpana Shrivastva

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"storage-tunnel/internal/agent"
	"storage-tunnel/internal/config"
	"storage-tunnel/internal/identity"
	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/storage"
	"storage-tunnel/internal/transfer"
)

// liveAgent is a running agent (like the service) and its current session.
type liveAgent struct {
	cur     atomic.Pointer[agent.Session]
	stop    context.CancelFunc
	encrypt *atomic.Bool // storages from storageAgent: "storage encrypt on|off"
}

func runAgent(t testing.TB, o agent.Options) *liveAgent {
	t.Helper()
	a := &liveAgent{}
	inner := o.OnConnect
	o.OnConnect = func(ctx context.Context, s *agent.Session) error {
		a.cur.Store(s)
		defer a.cur.CompareAndSwap(s, nil)
		if inner != nil {
			return inner(ctx, s)
		}
		<-ctx.Done()
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	a.stop = cancel
	go agent.Run(ctx, o)
	return a
}

// storageOptions are the options "storage run" uses: announce the shares and
// serve client streams from every connection.
func storageOptions(t testing.TB, e *env, id *identity.Identity, shares []config.Share, encrypt bool) agent.Options {
	svc := storage.New(shares, quiet)
	t.Cleanup(svc.Close)
	ann := storage.Announcement(&config.Storage{Name: "nas", Shares: shares, Encrypt: encrypt}, id.ID())
	o := e.options(t, protocol.RoleStorage, "nas", id)
	o.OnConnect = func(ctx context.Context, s *agent.Session) error {
		if err := s.Announce(ctx, ann); err != nil {
			return err
		}
		sec := protocol.PeerSecurity{Identity: id, Encrypt: func() bool { return encrypt }}
		return protocol.ServePeer(ctx, s, svc.Handle, svc.OnEvent, sec, quiet)
	}
	return o
}

func via(o agent.Options, addr string) agent.Options {
	o.Upstream.Address = addr
	return o
}

// tryTransfer uploads data and reads it back through the client session.
func tryTransfer(s *agent.Session, storageID, share string, data []byte) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	dir, err := os.MkdirTemp("", "st-recovery-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	src, dst := filepath.Join(dir, "up"), filepath.Join(dir, "down")
	if err := os.WriteFile(src, data, 0o644); err != nil {
		return err
	}
	pool := transfer.NewPool(s.Peer(storageID), config.Transfer{Workers: 4, ChunkSize: 128 << 10}, quiet)
	defer pool.Close()
	if _, err := pool.Upload(ctx, share, src, "/check.bin"); err != nil {
		return fmt.Errorf("upload: %w", err)
	}
	if _, err := pool.Download(ctx, share, "/check.bin", dst); err != nil {
		return fmt.Errorf("download: %w", err)
	}
	got, err := os.ReadFile(dst)
	if err != nil {
		return err
	}
	if !bytes.Equal(got, data) {
		return fmt.Errorf("read back %d bytes that differ", len(got))
	}
	return nil
}

// eventuallyWorks waits until the client can use the storage again, without
// anything being restarted by hand.
func eventuallyWorks(t *testing.T, what string, cli *liveAgent, storageID string, within time.Duration) {
	t.Helper()
	data := make([]byte, 700<<10)
	rand.Read(data)
	start := time.Now()
	var last error = fmt.Errorf("client not connected")
	for time.Since(start) < within {
		if s := cli.cur.Load(); s != nil {
			if last = tryTransfer(s, storageID, "data", data); last == nil {
				t.Logf("%-34s working again after %s", what, time.Since(start).Round(time.Millisecond))
				return
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	t.Fatalf("%s: not working after %s: %v", what, within, last)
}

func waitGone(t *testing.T, what string, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatalf("%s: old session still open", what)
	}
}

// Every component going down and coming back (server, storage, client,
// the network, and connections that silently die) heals by itself.
func TestRecoveryWithoutRestarts(t *testing.T) {
	e := startRelay(t)
	net := startProxy(t, e.addr, 0)
	me, nas := newIdentity(t), newIdentity(t)
	shares := []config.Share{{Name: "data", Path: t.TempDir(), Clients: []config.Grant{{ID: me.ID()}}}}

	st := runAgent(t, via(storageOptions(t, e, nas, shares, true), net.addr))
	cli := runAgent(t, via(e.options(t, protocol.RoleClient, "pc", me), net.addr))
	eventuallyWorks(t, "initial setup", cli, nas.ID(), 5*time.Second)

	// The server process stops and starts again.
	old := cli.cur.Load()
	e.stop()
	waitGone(t, "server stop", old.Mux.CloseChan())
	time.Sleep(300 * time.Millisecond)
	e.start(t)
	eventuallyWorks(t, "server restarted", cli, nas.ID(), 10*time.Second)

	// The storage service stops and a new one starts.
	st.stop()
	deadline := time.Now().Add(5 * time.Second)
	for s := cli.cur.Load(); s == nil || len(storagesOf(t, s)) != 0; s = cli.cur.Load() {
		if time.Now().After(deadline) {
			t.Fatal("storage still listed after it stopped")
		}
		time.Sleep(20 * time.Millisecond)
	}
	runAgent(t, via(storageOptions(t, e, nas, shares, true), net.addr))
	eventuallyWorks(t, "storage restarted", cli, nas.ID(), 10*time.Second)

	// The client service stops and starts again.
	cli.stop()
	cli = runAgent(t, via(e.options(t, protocol.RoleClient, "pc", me), net.addr))
	eventuallyWorks(t, "client restarted", cli, nas.ID(), 10*time.Second)

	// The network is down for a while.
	old = cli.cur.Load()
	net.setDown(true)
	waitGone(t, "network outage", old.Mux.CloseChan())
	time.Sleep(time.Second)
	net.setDown(false)
	eventuallyWorks(t, "network back", cli, nas.ID(), 10*time.Second)

	// Every connection silently stops passing data (half-open, e.g. a NAT
	// or router lost its state); heartbeats must notice and reconnect.
	old = cli.cur.Load()
	net.freezeAll()
	waitGone(t, "frozen connections", old.Mux.CloseChan())
	eventuallyWorks(t, "after frozen connections", cli, nas.ID(), 10*time.Second)
	// The server drops the dead sessions by itself too.
	deadline = time.Now().Add(10 * time.Second)
	for {
		n := 0
		for _, s := range e.srv.Sessions() {
			if s.Role == protocol.RoleClient {
				n++
			}
		}
		if n == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("server still holds %d client sessions after the frozen ones died", n)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// File data is spread over several connections; when one of them drops in
// the middle of a transfer, the transfer still completes and the
// connection is re-established.
func TestDataLanesSurviveDroppedConnections(t *testing.T) {
	e := startRelay(t)
	net := startProxy(t, e.addr, 8<<20)
	me, nas := newIdentity(t), newIdentity(t)
	dir := t.TempDir()
	shares := []config.Share{{Name: "data", Path: dir, Clients: []config.Grant{{ID: me.ID()}}}}

	runAgent(t, via(storageOptions(t, e, nas, shares, false), net.addr))
	lanes := func(role protocol.Role) int {
		for _, s := range e.srv.Sessions() {
			if s.Role == role {
				return s.Lanes
			}
		}
		return 0
	}
	waitLanes := func(role protocol.Role, want int) {
		t.Helper()
		deadline := time.Now().Add(5 * time.Second)
		for lanes(role) != want {
			if time.Now().After(deadline) {
				t.Fatalf("%v has %d connections, want %d", role, lanes(role), want)
			}
			time.Sleep(20 * time.Millisecond)
		}
	}
	waitLanes(protocol.RoleStorage, 4)
	cli := runAgent(t, via(e.options(t, protocol.RoleClient, "pc", me), net.addr))
	waitLanes(protocol.RoleClient, 4)
	s := cli.cur.Load()
	for s == nil {
		time.Sleep(10 * time.Millisecond)
		s = cli.cur.Load()
	}
	if n := s.Lanes(); n != 4 {
		t.Fatalf("client uses %d connections, want 4", n)
	}
	waitStorages(t, s, nas.ID())

	data := make([]byte, 24<<20)
	rand.Read(data)
	src := filepath.Join(t.TempDir(), "big.bin")
	os.WriteFile(src, data, 0o644)
	pool := transfer.NewPool(s.Peer(nas.ID()), config.Transfer{Workers: 8, ChunkSize: 256 << 10}, quiet)
	defer pool.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Connections 0-3 belong to the storage and 4-7 to the client; 0 and 4
	// carry control traffic. Drop one data lane of each mid-transfer.
	go func() {
		time.Sleep(300 * time.Millisecond)
		net.conn(2).kill()
		net.conn(6).kill()
	}()
	start := time.Now()
	if _, err := pool.Upload(ctx, "data", src, "/big.bin"); err != nil {
		t.Fatalf("upload with dropped connections: %v", err)
	}
	t.Logf("24 MiB upload over 4 connections with 2 dropped: %s", time.Since(start).Round(time.Millisecond))
	if got, _ := os.ReadFile(filepath.Join(dir, "big.bin")); !bytes.Equal(got, data) {
		t.Fatal("uploaded file differs")
	}
	if net.count() <= 8 {
		t.Fatal("dropped connections were not re-established")
	}
	waitLanes(protocol.RoleStorage, 4)
	waitLanes(protocol.RoleClient, 4)
}

// An upload that breaks off leaves neither a partial file nor its
// temporary file on the storage; a previous version stays untouched.
func TestInterruptedUploadLeavesNoPartialFile(t *testing.T) {
	e := startRelay(t)
	net := startProxy(t, e.addr, 2<<20)
	me, nas := newIdentity(t), newIdentity(t)
	dir := t.TempDir()
	os.WriteFile(filepath.Join(dir, "big.bin"), []byte("previous version"), 0o644)
	shares := []config.Share{{Name: "data", Path: dir, Clients: []config.Grant{{ID: me.ID()}}}}
	runAgent(t, via(storageOptions(t, e, nas, shares, false), net.addr))
	s := connect(t, via(e.options(t, protocol.RoleClient, "pc", me), net.addr))
	waitStorages(t, s, nas.ID())

	src := filepath.Join(t.TempDir(), "big.bin")
	data := make([]byte, 16<<20)
	rand.Read(data)
	os.WriteFile(src, data, 0o644)
	pool := transfer.NewPool(s.Peer(nas.ID()), config.Transfer{}, quiet)
	defer pool.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer cancel()
	if _, err := pool.Upload(ctx, "data", src, "/big.bin"); err == nil {
		t.Fatal("upload should have been interrupted")
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		ents, _ := os.ReadDir(dir)
		got, _ := os.ReadFile(filepath.Join(dir, "big.bin"))
		if len(ents) == 1 && string(got) == "previous version" {
			return
		}
		if time.Now().After(deadline) {
			names := []string{}
			for _, e := range ents {
				names = append(names, e.Name())
			}
			t.Fatalf("after interrupted upload: files %v, big.bin = %d bytes", names, len(got))
		}
		time.Sleep(50 * time.Millisecond)
	}
}
