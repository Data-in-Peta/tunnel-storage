// Organization: Data in Peta
// Author: Arpana Shrivastva

package integration

import (
	"context"
	"errors"
	"net"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"storage-tunnel/internal/agent"
	"storage-tunnel/internal/config"
	"storage-tunnel/internal/direct"
	"storage-tunnel/internal/identity"
	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/replica"
	"storage-tunnel/internal/storage"
	"storage-tunnel/internal/transfer"
)

// trackingListener counts direct connections and can cut them all.
type trackingListener struct {
	net.Listener
	accepted atomic.Int64
	mu       sync.Mutex
	conns    []net.Conn
}

func (l *trackingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err == nil {
		l.accepted.Add(1)
		l.mu.Lock()
		l.conns = append(l.conns, c)
		l.mu.Unlock()
	}
	return c, err
}

func (l *trackingListener) cut() {
	l.Listener.Close()
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, c := range l.conns {
		c.Close()
	}
}

// directStorage runs a storage that also accepts direct connections on a
// loopback port and announces it.
func directStorage(t *testing.T, e *env, id *identity.Identity, shares []config.Share, encrypt bool) *trackingListener {
	t.Helper()
	svc := storage.New(shares, quiet)
	t.Cleanup(svc.Close)
	raw, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln := &trackingListener{Listener: raw}
	cfg := &config.Storage{Name: "nas", Shares: shares, Encrypt: encrypt}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go direct.Serve(ctx, ln, id, func(c string) bool { return slices.Contains(cfg.ClientIDs(), c) }, func() bool { return encrypt }, svc.Handle, quiet)
	ann := storage.Announcement(cfg, id.ID())
	ann.Direct = []string{raw.Addr().String()}
	o := relaxed(e.options(t, protocol.RoleStorage, "nas", id))
	o.OnConnect = func(ctx context.Context, s *agent.Session) error {
		if err := s.Announce(ctx, ann); err != nil {
			return err
		}
		sec := protocol.PeerSecurity{Identity: id, Encrypt: func() bool { return encrypt }}
		return protocol.ServePeer(ctx, s, svc.Handle, svc.OnEvent, sec, quiet)
	}
	a := runAgent(t, o)
	deadline := time.Now().Add(5 * time.Second)
	for a.cur.Load() == nil {
		if time.Now().After(deadline) {
			t.Fatal("storage did not connect")
		}
		time.Sleep(10 * time.Millisecond)
	}
	return ln
}

func TestDirectConnectionAndFallback(t *testing.T) {
	for _, encrypt := range []bool{false, true} {
		t.Run(map[bool]string{false: "storage encryption off", true: "storage encryption on"}[encrypt], func(t *testing.T) {
			e := startRelay(t)
			st, pc := newIdentity(t), newIdentity(t)
			dir := t.TempDir()
			ln := directStorage(t, e, st, []config.Share{{Name: "data", Path: dir, Clients: []config.Grant{{ID: pc.ID()}}}}, encrypt)
			cli := connect(t, relaxed(e.options(t, protocol.RoleClient, "pc", pc)))
			if cli == nil {
				t.Fatal("client did not connect")
			}
			waitStorages(t, cli, st.ID())
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()
			if _, err := cli.Storages(ctx); err != nil {
				t.Fatal(err)
			}
			pool := transfer.NewPool(cli.Peer(st.ID()), config.Transfer{Workers: 4, ChunkSize: 256 << 10}, quiet)
			defer pool.Close()

			src, data := randomFile(t, t.TempDir(), "a.bin", 3<<20)
			if _, err := pool.Upload(ctx, "data", src, "/a.bin"); err != nil {
				t.Fatal(err)
			}
			fileIs(t, dir, "a.bin", data)
			if ln.accepted.Load() == 0 || !strings.HasPrefix(cli.Route(st.ID()), "direct ") {
				t.Fatalf("not direct: %d connections, route %q", ln.accepted.Load(), cli.Route(st.ID()))
			}
			if sec := cli.Security(st.ID()); !strings.Contains(sec, "direct") {
				t.Errorf("security = %q", sec)
			}
			// The direct link is always TLS; the storage's setting decides
			// whether its folders count as encrypted (for replica copies).
			if got := cli.StorageEncrypts(st.ID()); got != encrypt {
				t.Errorf("storage encrypts = %v over the direct link, want %v", got, encrypt)
			}
			back := filepath.Join(t.TempDir(), "back.bin")
			if _, err := pool.Download(ctx, "data", "/a.bin", back); err != nil {
				t.Fatal(err)
			}
			fileIs(t, filepath.Dir(back), "back.bin", data)

			// A file opened directly keeps working through the relay when the
			// direct path dies.
			o, err := pool.Do(ctx, &protocol.Open{Export: "data", Path: "/b.txt", Flags: protocol.OpenWrite | protocol.OpenCreate, Mode: 0o644})
			if err != nil {
				t.Fatal(err)
			}
			h := o.(*protocol.OpenResp).Handle
			ln.cut()
			if _, err := pool.WriteAt(ctx, h, 0, []byte("via relay")); err != nil {
				t.Fatalf("write after the direct path died: %v", err)
			}
			if _, err := pool.Do(ctx, &protocol.Close{Handle: h}); err != nil {
				t.Fatal(err)
			}
			fileIs(t, dir, "b.txt", []byte("via relay"))
			if r := cli.Route(st.ID()); r != "relay" {
				t.Errorf("route after the direct path died = %q", r)
			}
		})
	}
}

// relayOnly fails, to show a direct attempt did not get through.
type relayOnly struct{}

func (relayOnly) Open() (net.Conn, error) { return nil, errors.New("relay path") }

func TestDirectRefusesUngrantedClients(t *testing.T) {
	e := startRelay(t)
	st, pc, stranger := newIdentity(t), newIdentity(t), newIdentity(t)
	ln := directStorage(t, e, st, []config.Share{{Name: "data", Path: t.TempDir(), Clients: []config.Grant{{ID: pc.ID()}}}}, false)
	addr := ln.Addr().String()

	route := &direct.Route{}
	route.SetAddrs([]string{addr})
	o := direct.Opener{Relay: relayOnly{}, Route: route, StorageID: st.ID(), Identity: stranger, Session: 1}
	if _, err := o.Open(); err == nil || err.Error() != "relay path" {
		t.Fatalf("an ungranted client got a direct stream (err %v)", err)
	}
	if route.String() != "relay" {
		t.Fatalf("route = %q", route.String())
	}

	// Someone pretending to be the storage is not trusted by a client.
	route = &direct.Route{}
	route.SetAddrs([]string{addr})
	o = direct.Opener{Relay: relayOnly{}, Route: route, StorageID: newIdentity(t).ID(), Identity: pc, Session: 1}
	if _, err := o.Open(); err == nil || err.Error() != "relay path" {
		t.Fatalf("client accepted a storage with the wrong ID (err %v)", err)
	}

	// The server does not tell ungranted clients the storage's addresses.
	cli := connect(t, relaxed(e.options(t, protocol.RoleClient, "x", stranger)))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := protocol.Call(ctx, cli.Relay(), &protocol.ListStorages{})
	if err != nil {
		t.Fatal(err)
	}
	if l := resp.(*protocol.StorageList); len(l.Direct) != 0 || len(l.Storages) != 0 {
		t.Fatalf("ungranted client sees %+v", l)
	}
}

func TestOfflineAgentsAreReported(t *testing.T) {
	e := startRelay(t)
	e.srv.SetOfflineAfter(time.Millisecond)
	st, pc := newIdentity(t), newIdentity(t)
	_, stopStorage := startStorage(t, e, "nas", st, []config.Share{{Name: "data", Path: t.TempDir(), Clients: []config.Grant{{ID: pc.ID()}}}})

	// A one-off command (no announce) is not missed when it ends.
	ctx, cancel := context.WithCancel(context.Background())
	o := relaxed(e.options(t, protocol.RoleClient, "pc", pc))
	got := make(chan *agent.Session, 1)
	o.OnConnect = func(c context.Context, s *agent.Session) error { got <- s; <-c.Done(); return nil }
	go agent.Run(ctx, o)
	<-got
	cancel()
	time.Sleep(200 * time.Millisecond)
	for _, a := range e.srv.Directory().Offline {
		if a.ID == pc.ID() {
			t.Fatal("a one-off command was listed as an offline client")
		}
	}

	// The client service announces itself, so it is missed.
	ctx2, cancel2 := context.WithCancel(context.Background())
	o2 := relaxed(e.options(t, protocol.RoleClient, "pc", pc))
	o2.OnConnect = func(c context.Context, s *agent.Session) error {
		if err := s.Announce(c, &protocol.Announce{Name: "pc"}); err != nil {
			return err
		}
		got <- s
		<-c.Done()
		return nil
	}
	go agent.Run(ctx2, o2)
	<-got
	cancel2()
	stopStorage()

	offline := func() map[string]string {
		m := map[string]string{}
		for _, a := range e.srv.Directory().Offline {
			m[a.Role+"/"+a.ID] = a.Name
		}
		return m
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		m := offline()
		if m["storage/"+st.ID()] == "nas" && m["client/"+pc.ID()] == "pc" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("offline = %v", m)
		}
		time.Sleep(20 * time.Millisecond)
	}
	var keys []string
	for _, p := range e.srv.Directory().Problems {
		keys = append(keys, p.Key)
	}
	if !slices.Contains(keys, "storage/"+st.ID()+"/offline") {
		t.Fatalf("no offline problem: %v", keys)
	}

	startStorage(t, e, "nas", st, []config.Share{{Name: "data", Path: t.TempDir(), Clients: []config.Grant{{ID: pc.ID()}}}})
	if _, ok := offline()["storage/"+st.ID()]; ok {
		t.Fatal("storage still offline after it returned")
	}
}

// A client that reaches a main storage without encryption directly (a TLS
// link all the same) still copies to an unencrypted replica: the folder is
// not an encrypted one.
func TestDirectPlainMainCopiesToPlainReplica(t *testing.T) {
	e := startRelay(t)
	owner, pc := newIdentity(t), newIdentity(t)
	rid := identity.NewReplicaID(owner.ID())
	tag := identity.NewReplicaKey(rid).Tag()
	dir, rdir := t.TempDir(), t.TempDir()
	directStorage(t, e, owner, []config.Share{{Name: "data", Path: dir, ReplicaID: rid, Clients: []config.Grant{{ID: pc.ID()}}}}, false)
	storageAgent(t, e, "r1", newIdentity(t), []config.Share{{Name: "copy", Path: rdir, ReplicaOf: rid}}, false)
	cli := connect(t, relaxed(e.options(t, protocol.RoleClient, "pc", pc)))
	if cli == nil {
		t.Fatal("client did not connect")
	}
	waitStorages(t, cli, owner.ID())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := cli.Storages(ctx); err != nil {
		t.Fatal(err)
	}
	cfg := config.Transfer{Workers: 4, ChunkSize: 256 << 10}
	pool := transfer.NewPool(cli.Peer(owner.ID()), cfg, quiet)
	tr := replica.New(cli, owner.ID(), cfg, nil, quiet)
	t.Cleanup(func() { tr.Close(pool); pool.Close() })
	if _, err := pool.Do(ctx, &protocol.ListExports{}); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(cli.Route(owner.ID()), "direct ") {
		t.Fatalf("main not reached directly: %s", cli.Route(owner.ID()))
	}
	waitListed(t, cli, tag, 1)
	tr.Refresh(ctx, pool, map[string]string{"data": tag})
	src, data := randomFile(t, t.TempDir(), "x.bin", 512<<10)
	if _, err := pool.Upload(ctx, "data", src, "/x.bin"); err != nil {
		t.Fatal(err)
	}
	fileIs(t, dir, "x.bin", data)
	fileIs(t, rdir, "x.bin", data)
}
