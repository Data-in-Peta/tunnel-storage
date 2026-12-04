// Organization: Data in Peta
// Author: Arpana Shrivastva

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/tls"
	"errors"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"storage-tunnel/internal/agent"
	"storage-tunnel/internal/config"
	"storage-tunnel/internal/crypto"
	"storage-tunnel/internal/identity"
	"storage-tunnel/internal/outbox"
	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/relay"
	"storage-tunnel/internal/storage"
	"storage-tunnel/internal/transfer"
	"storage-tunnel/internal/transport"
)

var quiet = func() *slog.Logger {
	if os.Getenv("ST_TEST_LOG") != "" {
		return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelWarn}))
	}
	return slog.New(slog.DiscardHandler)
}()

type env struct {
	addr    string
	pin     string
	srv     *relay.Server
	cfg     *config.Server
	tlsConf *tls.Config
	stop    context.CancelFunc
}

func startRelay(t testing.TB, allow ...string) *env {
	t.Helper()
	dir := t.TempDir()
	cfg := &config.Server{
		Listen:         "127.0.0.1:0",
		Transport:      config.TransportTLS,
		HandshakeLimit: 5 * time.Second,
		TLS: config.ServerTLS{
			CertFile: filepath.Join(dir, "server.crt"), KeyFile: filepath.Join(dir, "server.key"),
			Hosts: []string{"127.0.0.1"},
		},
		Allow: allow,
	}
	if _, err := crypto.EnsureServerCert(cfg.TLS); err != nil {
		t.Fatal(err)
	}
	tlsConf, err := crypto.ServerTLSConfig(cfg.TLS)
	if err != nil {
		t.Fatal(err)
	}
	e := &env{}
	if e.pin, err = crypto.PinFromFile(cfg.TLS.CertFile); err != nil {
		t.Fatal(err)
	}
	e.cfg, e.tlsConf = cfg, tlsConf
	e.start(t)
	return e
}

// start runs a fresh server process stand-in: new state, same address and
// certificate.
func (e *env) start(t testing.TB) {
	t.Helper()
	addr := e.cfg.Listen
	if e.addr != "" {
		addr = e.addr
	}
	ln, err := transport.Listen(addr, e.tlsConf)
	if err != nil {
		t.Fatal(err)
	}
	e.addr = ln.Addr().String()
	e.srv = relay.New(e.cfg, quiet)
	e.srv.SetIdleLimit(2 * time.Second)
	l := relay.DefaultLimits()
	l.FailCost = 0 // tests reject agents on purpose from the same address
	e.srv.SetLimits(l)
	ctx, cancel := context.WithCancel(context.Background())
	go e.srv.Serve(ctx, ln)
	e.stop = cancel
	t.Cleanup(cancel)
}

// upstream pins the server certificate; an empty pin means trust on first use.
func (e *env) upstream(pin string) config.Upstream {
	return config.Upstream{
		Address: e.addr, Transport: config.TransportTLS, TLS: config.ClientTLS{PinSHA256: pin},
		DialTimeout: 2 * time.Second, Heartbeat: 50 * time.Millisecond, MaxReconnect: 200 * time.Millisecond,
		Connections: 4,
	}
}

func newIdentity(t testing.TB) *identity.Identity {
	t.Helper()
	id, _, err := identity.LoadOrCreate(filepath.Join(t.TempDir(), "id.key"))
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func (e *env) options(t testing.TB, role protocol.Role, name string, id *identity.Identity) agent.Options {
	return agent.Options{Role: role, Name: name, Identity: id, Upstream: e.upstream(e.pin), Log: quiet}
}

// connect runs an agent and returns its first session, or nil when it could
// not connect within the timeout.
func connect(t testing.TB, o agent.Options) *agent.Session {
	t.Helper()
	got := make(chan *agent.Session, 1)
	inner := o.OnConnect
	o.OnConnect = func(ctx context.Context, s *agent.Session) error {
		select {
		case got <- s:
		default:
		}
		if inner != nil {
			return inner(ctx, s)
		}
		<-ctx.Done()
		return nil
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	go agent.Run(ctx, o)
	select {
	case s := <-got:
		return s
	case <-time.After(3 * time.Second):
		cancel()
		return nil
	}
}

// startStorage runs a storage agent serving shares, like "storage run".
func startStorage(t testing.TB, e *env, name string, id *identity.Identity, shares []config.Share) (*agent.Session, context.CancelFunc) {
	return startStorageEnc(t, e, name, id, shares, false)
}

func startStorageEnc(t testing.TB, e *env, name string, id *identity.Identity, shares []config.Share, encrypt bool) (*agent.Session, context.CancelFunc) {
	t.Helper()
	svc := storage.New(shares, quiet)
	t.Cleanup(svc.Close)
	ann := storage.Announcement(&config.Storage{Name: name, Shares: shares, Encrypt: encrypt}, id.ID())
	o := e.options(t, protocol.RoleStorage, name, id)
	o.OnConnect = func(ctx context.Context, s *agent.Session) error {
		if err := s.Announce(ctx, ann); err != nil {
			return err
		}
		sec := protocol.PeerSecurity{Identity: id, Encrypt: func() bool { return encrypt }}
		return protocol.ServePeer(ctx, s, svc.Handle, svc.OnEvent, sec, quiet)
	}
	ctx, cancel := context.WithCancel(context.Background())
	o2 := o
	got := make(chan *agent.Session, 1)
	o2.OnConnect = func(ctx context.Context, s *agent.Session) error {
		select {
		case got <- s:
		default:
		}
		return o.OnConnect(ctx, s)
	}
	go agent.Run(ctx, o2)
	t.Cleanup(cancel)
	select {
	case s := <-got:
		return s, cancel
	case <-time.After(3 * time.Second):
		cancel()
		t.Fatalf("storage %s did not connect", name)
		return nil, nil
	}
}

func storagesOf(t testing.TB, s *agent.Session) []string {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	list, err := s.Storages(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, i := range list {
		ids = append(ids, i.ID)
	}
	sort.Strings(ids)
	return ids
}

// waitStorages polls until the client sees exactly want (announces are async).
func waitStorages(t testing.TB, s *agent.Session, want ...string) {
	t.Helper()
	sort.Strings(want)
	deadline := time.Now().Add(3 * time.Second)
	for {
		got := storagesOf(t, s)
		if equal(got, want) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("client sees storages %v, want %v", got, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func equal(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func TestTrustOnFirstUseAndPing(t *testing.T) {
	e := startRelay(t)
	var learned string
	o := e.options(t, protocol.RoleClient, "pc", newIdentity(t))
	o.Upstream.TLS.PinSHA256 = ""
	o.OnServerPin = func(pin string) { learned = pin }
	s := connect(t, o)
	if s == nil {
		t.Fatal("client did not connect")
	}
	if learned != e.pin {
		t.Fatalf("learned pin %q, server pin %q", learned, e.pin)
	}
	if s.Welcome.AgentID != identity.IDFromKey(o.Identity.PublicKey()) {
		t.Fatalf("server assigned ID %s", s.Welcome.AgentID)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	resp, err := protocol.Call(ctx, s.Relay(), &protocol.Ping{Nonce: 99})
	if err != nil {
		t.Fatal(err)
	}
	if p, ok := resp.(*protocol.Pong); !ok || p.Nonce != 99 {
		t.Fatalf("unexpected ping reply %#v", resp)
	}
	time.Sleep(150 * time.Millisecond)
	if s.RTT() == 0 {
		t.Error("heartbeat did not record an RTT")
	}
}

func TestWrongPinRejected(t *testing.T) {
	e := startRelay(t)
	bad := "00" + e.pin[2:]
	if bad == e.pin {
		bad = "11" + e.pin[2:]
	}
	tlsConf, err := crypto.ClientTLSConfig(config.ClientTLS{PinSHA256: bad}, e.addr, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = transport.Dial(context.Background(), e.addr, tlsConf, 2*time.Second); err == nil {
		t.Fatal("TLS dial succeeded with a wrong pin")
	}
}

func TestAllowList(t *testing.T) {
	ok := newIdentity(t)
	e := startRelay(t, ok.ID())
	if s := connect(t, e.options(t, protocol.RoleClient, "stranger", newIdentity(t))); s != nil {
		t.Fatal("ID outside the allow-list connected")
	}
	if s := connect(t, e.options(t, protocol.RoleClient, "pc", ok)); s == nil {
		t.Fatal("allowed ID could not connect")
	}
}

// Two storages and two clients on one server: each client sees and reaches
// only the storages and shares granted to it.
func TestMultipleStoragesAndClients(t *testing.T) {
	e := startRelay(t)
	alice, bob := newIdentity(t), newIdentity(t)
	nas, backup := newIdentity(t), newIdentity(t)

	nasDir, docsDir, backupDir := t.TempDir(), t.TempDir(), t.TempDir()
	startStorage(t, e, "nas", nas, []config.Share{
		{Name: "media", Path: nasDir, Clients: []config.Grant{{ID: alice.ID()}}},
		{Name: "docs", Path: docsDir, Clients: []config.Grant{{ID: alice.ID()}, {ID: bob.ID(), ReadOnly: true}}},
	})
	startStorage(t, e, "backup", backup, []config.Share{
		{Name: "vault", Path: backupDir, Clients: []config.Grant{{ID: alice.ID()}}},
	})

	a := connect(t, e.options(t, protocol.RoleClient, "alice-pc", alice))
	b := connect(t, e.options(t, protocol.RoleClient, "bob-pc", bob))
	if a == nil || b == nil {
		t.Fatal("clients did not connect")
	}
	waitStorages(t, a, nas.ID(), backup.ID())
	waitStorages(t, b, nas.ID())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	// Bob cannot reach the backup storage at all.
	if _, err := protocol.Call(ctx, b.Peer(backup.ID()), &protocol.ListExports{}); protocol.CodeOf(err) != protocol.CodeUnavailable {
		t.Fatalf("bob reached the backup storage: %v", err)
	}
	// Bob sees only "docs", read-only.
	r, err := protocol.Call(ctx, b.Peer(nas.ID()), &protocol.ListExports{})
	if err != nil {
		t.Fatal(err)
	}
	if ex := r.(*protocol.ListExportsResp).Exports; len(ex) != 1 || ex[0].Name != "docs" || !ex[0].ReadOnly {
		t.Fatalf("bob sees %+v", ex)
	}

	// Alice uploads through the relay with 8 parallel workers to both storages.
	src := filepath.Join(t.TempDir(), "big.bin")
	data := make([]byte, 5<<20+123)
	rand.Read(data)
	os.WriteFile(src, data, 0o644)
	for _, tc := range []struct {
		storage *identity.Identity
		share   string
		dir     string
	}{{nas, "media", nasDir}, {backup, "vault", backupDir}} {
		pool := transfer.NewPool(a.Peer(tc.storage.ID()), config.Transfer{Workers: 8, ChunkSize: 256 << 10}, quiet)
		if _, err := pool.Upload(ctx, tc.share, src, "/in/big.bin"); err == nil {
			t.Fatal("upload into a missing folder should fail")
		}
		pool.Do(ctx, &protocol.Mkdir{Export: tc.share, Path: "in", Mode: 0o755})
		if _, err := pool.Upload(ctx, tc.share, src, "/in/big.bin"); err != nil {
			t.Fatalf("upload to %s: %v", tc.share, err)
		}
		pool.Close()
		got, _ := os.ReadFile(filepath.Join(tc.dir, "in", "big.bin"))
		if !bytes.Equal(got, data) {
			t.Fatalf("%s: uploaded file differs (%d bytes)", tc.share, len(got))
		}
	}

	// Bob may read docs but not write.
	os.WriteFile(filepath.Join(docsDir, "readme"), []byte("hi"), 0o644)
	pool := transfer.NewPool(b.Peer(nas.ID()), config.Transfer{Workers: 8, ChunkSize: 1 << 20}, quiet)
	defer pool.Close()
	if _, err := pool.Download(ctx, "docs", "/readme", filepath.Join(t.TempDir(), "readme")); err != nil {
		t.Fatalf("bob read docs: %v", err)
	}
	if _, err := pool.Do(ctx, &protocol.Mkdir{Export: "docs", Path: "x"}); protocol.CodeOf(err) != protocol.CodeReadOnly {
		t.Fatalf("bob wrote to read-only docs: %v", err)
	}
	if _, err := pool.Do(ctx, &protocol.Stat{Export: "media", Path: "/"}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("bob reached ungranted share media: %v", err)
	}
}

// Changes made while the storage is offline are queued and delivered in
// order once it comes back.
func TestStoreAndForward(t *testing.T) {
	e := startRelay(t)
	me, nas := newIdentity(t), newIdentity(t)
	cli := connect(t, e.options(t, protocol.RoleClient, "pc", me))
	if cli == nil {
		t.Fatal("client did not connect")
	}
	if ids := storagesOf(t, cli); len(ids) != 0 {
		t.Fatalf("storage should be offline, got %v", ids)
	}

	ob, err := outbox.Open(filepath.Join(t.TempDir(), "outbox"))
	if err != nil {
		t.Fatal(err)
	}
	local := t.TempDir()
	os.MkdirAll(filepath.Join(local, "tree", "sub"), 0o755)
	os.WriteFile(filepath.Join(local, "tree", "a.txt"), []byte("aaa"), 0o644)
	os.WriteFile(filepath.Join(local, "tree", "sub", "b.txt"), []byte("bbbb"), 0o600)
	os.WriteFile(filepath.Join(local, "gone.txt"), []byte("x"), 0o644)
	ob.Enqueue(outbox.OpMkdir, "data", "/reports", "")
	if _, _, err := ob.EnqueueTree("data", filepath.Join(local, "tree"), "/reports/tree"); err != nil {
		t.Fatal(err)
	}
	ob.EnqueuePut("data", filepath.Join(local, "gone.txt"), "/gone.txt")
	ob.Enqueue(outbox.OpRemove, "data", "/gone.txt", "")
	ob.Enqueue(outbox.OpRename, "data", "/reports/tree/a.txt", "/reports/tree/renamed.txt")
	// Changing the local file after queueing must not change what is sent.
	os.WriteFile(filepath.Join(local, "tree", "a.txt"), []byte("changed"), 0o644)

	shared := t.TempDir()
	startStorage(t, e, "nas", nas, []config.Share{{Name: "data", Path: shared, Clients: []config.Grant{{ID: me.ID()}}}})
	waitStorages(t, cli, nas.ID())

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	pool := transfer.NewPool(cli.Peer(nas.ID()), config.Transfer{Workers: 8, ChunkSize: 1 << 20}, quiet)
	defer pool.Close()
	res, err := ob.Deliver(ctx, pool, quiet)
	if err != nil || res.Failed != 0 {
		t.Fatalf("deliver: %+v %v", res, err)
	}
	if p, _ := ob.Pending(); len(p) != 0 {
		t.Fatalf("%d entries still pending", len(p))
	}
	check := func(rel, want string) {
		t.Helper()
		got, err := os.ReadFile(filepath.Join(shared, rel))
		if err != nil || string(got) != want {
			t.Errorf("%s = %q, %v; want %q", rel, got, err, want)
		}
	}
	check("reports/tree/renamed.txt", "aaa")
	check("reports/tree/sub/b.txt", "bbbb")
	if _, err := os.Stat(filepath.Join(shared, "gone.txt")); !os.IsNotExist(err) {
		t.Errorf("gone.txt should have been removed: %v", err)
	}
}

func TestReconnectReplacesStaleSession(t *testing.T) {
	e := startRelay(t)
	id := newIdentity(t)
	first := connect(t, e.options(t, protocol.RoleStorage, "nas", id))
	if first == nil {
		t.Fatal("first connect failed")
	}
	second := connect(t, e.options(t, protocol.RoleStorage, "nas-restarted", id))
	if second == nil {
		t.Fatal("second connect failed")
	}
	select {
	case <-first.Mux.CloseChan():
	case <-time.After(2 * time.Second):
		t.Fatal("stale session was not closed")
	}
	// The first agent reconnects and replaces the second in turn; either way
	// exactly one storage session must remain registered.
	deadline := time.Now().Add(3 * time.Second)
	for {
		n := 0
		for _, s := range e.srv.Sessions() {
			if s.Role == protocol.RoleStorage {
				n++
			}
		}
		if n == 1 {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d storage sessions registered", n)
		}
		time.Sleep(10 * time.Millisecond)
	}
}

// With encryption enabled on the storage, client streams are TLS end to end
// and authenticated with the machine IDs; drive names come from the storage.
func TestEndToEndEncryptionAndDriveNames(t *testing.T) {
	e := startRelay(t)
	me, other, nas := newIdentity(t), newIdentity(t), newIdentity(t)
	dir := t.TempDir()
	startStorageEnc(t, e, "nas", nas, []config.Share{{Name: "raw", Path: dir,
		Clients: []config.Grant{{ID: me.ID(), Drive: "Office Data"}, {ID: other.ID()}}}}, true)

	cli := connect(t, e.options(t, protocol.RoleClient, "pc", me))
	if cli == nil {
		t.Fatal("client did not connect")
	}
	waitStorages(t, cli, nas.ID())
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	r, err := protocol.Call(ctx, cli.Peer(nas.ID()), &protocol.ListExports{})
	if err != nil {
		t.Fatal(err)
	}
	if ex := r.(*protocol.ListExportsResp).Exports; len(ex) != 1 || ex[0].Drive != "Office Data" {
		t.Fatalf("exports %+v", ex)
	}
	sec := cli.Security(nas.ID())
	if sec == "" || sec == "none" {
		t.Fatalf("stream not encrypted: %q", sec)
	}
	t.Logf("negotiated %s", sec)

	data := make([]byte, 3<<20)
	rand.Read(data)
	src := filepath.Join(t.TempDir(), "f.bin")
	os.WriteFile(src, data, 0o644)
	pool := transfer.NewPool(cli.Peer(nas.ID()), config.Transfer{Workers: 8, ChunkSize: 256 << 10}, quiet)
	defer pool.Close()
	if _, err := pool.Upload(ctx, "raw", src, "/f.bin"); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "f.bin")); !bytes.Equal(got, data) {
		t.Fatal("encrypted upload corrupted the file")
	}

	// A client that answers the TLS handshake with a different identity than
	// the one the relay verified is refused.
	st, err := cli.Mux.Open()
	if err != nil {
		t.Fatal(err)
	}
	// TLS 1.3 servers check the client certificate after the client's side
	// of the handshake completes, so the refusal shows on the first request.
	wrong := protocol.PeerOpener{O: singleStream{st}, StorageID: nas.ID(), Identity: other}
	if _, err := protocol.Call(ctx, wrong, &protocol.ListExports{}); err == nil {
		t.Fatal("storage accepted a TLS identity that differs from the relay-verified client")
	}

	// Without an identity the client cannot satisfy an encrypting storage.
	if _, err := (protocol.PeerOpener{O: cli.Mux, StorageID: nas.ID()}).Open(); err == nil {
		t.Fatal("unencrypted access to an encrypting storage succeeded")
	}
}

type singleStream struct{ c net.Conn }

func (s singleStream) Open() (net.Conn, error) { return s.c, nil }

func TestUnencryptedWhenStorageSaysSo(t *testing.T) {
	e := startRelay(t)
	me, nas := newIdentity(t), newIdentity(t)
	startStorage(t, e, "nas", nas, []config.Share{{Name: "raw", Path: t.TempDir(), Clients: []config.Grant{{ID: me.ID()}}}})
	cli := connect(t, e.options(t, protocol.RoleClient, "pc", me))
	waitStorages(t, cli, nas.ID())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := protocol.Call(ctx, cli.Peer(nas.ID()), &protocol.ListExports{}); err != nil {
		t.Fatal(err)
	}
	if sec := cli.Security(nas.ID()); sec != "none" {
		t.Fatalf("security = %q, want none", sec)
	}
}
