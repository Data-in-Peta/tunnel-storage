// Organization: Data in Peta
// Author: Arpana Shrivastva

package integration

import (
	"bytes"
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"storage-tunnel/internal/agent"
	"storage-tunnel/internal/config"
	"storage-tunnel/internal/identity"
	"storage-tunnel/internal/outbox"
	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/relay"
	"storage-tunnel/internal/replica"
	"storage-tunnel/internal/storage"
	"storage-tunnel/internal/transfer"
)

// storageAgent runs a storage like "storage run" and waits until it is
// connected. Stopping it and calling again simulates a restart.
func storageAgent(t testing.TB, e *env, name string, id *identity.Identity, shares []config.Share, encrypt bool) *liveAgent {
	t.Helper()
	svc := storage.New(shares, quiet)
	t.Cleanup(svc.Close)
	ann := storage.Announcement(&config.Storage{Name: name, Shares: shares, Encrypt: encrypt}, id.ID())
	o := relaxed(e.options(t, protocol.RoleStorage, name, id))
	enc := &atomic.Bool{}
	enc.Store(encrypt)
	o.OnConnect = func(ctx context.Context, s *agent.Session) error {
		if err := s.Announce(ctx, ann); err != nil {
			return err
		}
		sec := protocol.PeerSecurity{Identity: id, Encrypt: enc.Load}
		return protocol.ServePeer(ctx, s, svc.Handle, svc.OnEvent, sec, quiet)
	}
	a := runAgent(t, o)
	a.encrypt = enc
	deadline := time.Now().Add(5 * time.Second)
	for a.cur.Load() == nil {
		if time.Now().After(deadline) {
			t.Fatalf("storage %s did not connect", name)
		}
		time.Sleep(10 * time.Millisecond)
	}
	return a
}

// relaxed uses a heartbeat that tolerates a busy machine (many parallel
// race-instrumented agents); these tests stop agents explicitly, which
// closes their connections at once.
func relaxed(o agent.Options) agent.Options {
	o.Upstream.Heartbeat = time.Second
	return o
}

// replicaWorld is one main storage with a shared folder, its replicas and
// clients with different rights.
type replicaWorld struct {
	e         *env
	owner     *identity.Identity
	ownerDir  string
	rid, tag  string
	rw, ro    *identity.Identity // clients with write and read-only access
	stranger  *identity.Identity
	mainAgent *liveAgent
	replicas  []*replicaNode
	backlog   *replica.Backlog // set before client() to catch replicas up
}

type replicaNode struct {
	id    *identity.Identity
	dir   string
	name  string
	agent *liveAgent
	enc   bool
	rid   string
}

func newReplicaWorld(t *testing.T, mainEnc bool, allow ...string) *replicaWorld {
	t.Helper()
	w := &replicaWorld{e: startRelay(t), owner: newIdentity(t), ownerDir: t.TempDir(),
		rw: newIdentity(t), ro: newIdentity(t), stranger: newIdentity(t)}
	w.rid = identity.NewReplicaID(w.owner.ID())
	w.tag = identity.NewReplicaKey(w.rid).Tag()
	w.mainAgent = storageAgent(t, w.e, "main", w.owner, w.mainShares(allow), mainEnc)
	return w
}

func (w *replicaWorld) mainShares(allow []string) []config.Share {
	return []config.Share{{Name: "data", Path: w.ownerDir, ReplicaID: w.rid, ReplicaAllow: allow,
		Clients: []config.Grant{{ID: w.rw.ID()}, {ID: w.ro.ID(), ReadOnly: true}}}}
}

// addReplica starts a storage keeping copies of the folder with replica ID rid.
func (w *replicaWorld) addReplica(t *testing.T, name string, enc bool, rid string) *replicaNode {
	t.Helper()
	n := &replicaNode{id: newIdentity(t), dir: t.TempDir(), name: name, enc: enc, rid: rid}
	n.start(t, w.e)
	w.replicas = append(w.replicas, n)
	return n
}

func (n *replicaNode) start(t *testing.T, e *env) {
	n.agent = storageAgent(t, e, n.name, n.id, []config.Share{{Name: "copy", Path: n.dir, ReplicaOf: n.rid}}, n.enc)
}

func (n *replicaNode) stop() { n.agent.stop() }

// client connects a client and returns a pool to the main storage that
// copies writes to the healthy replicas, plus the tracker that keeps them.
func (w *replicaWorld) client(t *testing.T, id *identity.Identity) (*agent.Session, *transfer.Pool, *replica.Tracker) {
	t.Helper()
	cli := connect(t, relaxed(w.e.options(t, protocol.RoleClient, "pc", id)))
	if cli == nil {
		t.Fatal("client did not connect")
	}
	waitStorages(t, cli, w.owner.ID())
	pool := transfer.NewPool(cli.Peer(w.owner.ID()), config.Transfer{Workers: 8, ChunkSize: 256 << 10}, quiet)
	tr := replica.New(cli, w.owner.ID(), config.Transfer{Workers: 4, ChunkSize: 256 << 10}, w.backlog, quiet)
	t.Cleanup(func() { tr.Close(pool); pool.Close() })
	// Learn the main link's security before the tracker compares it.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := pool.Do(ctx, &protocol.ListExports{}); err != nil {
		t.Fatal(err)
	}
	return cli, pool, tr
}

// waitListed polls the directory until the client sees want replicas.
func waitListed(t *testing.T, cli *agent.Session, tag string, want int) []protocol.ReplicaInfo {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		list, err := cli.Replicas(ctx, []string{tag})
		cancel()
		if err == nil && len(list) == want {
			return list
		}
		if time.Now().After(deadline) {
			t.Fatalf("directory lists %d replicas (%v), want %d", len(list), err, want)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func (w *replicaWorld) refresh(t *testing.T, pool *transfer.Pool, tr *replica.Tracker) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	tr.Refresh(ctx, pool, map[string]string{"data": w.tag})
}

func randomFile(t testing.TB, dir, name string, size int) (string, []byte) {
	t.Helper()
	data := make([]byte, size)
	rand.Read(data)
	p := filepath.Join(dir, name)
	os.MkdirAll(filepath.Dir(p), 0o755)
	if err := os.WriteFile(p, data, 0o644); err != nil {
		t.Fatal(err)
	}
	return p, data
}

func fileIs(t *testing.T, root, rel string, want []byte) {
	t.Helper()
	got, err := os.ReadFile(filepath.Join(root, rel))
	if err != nil {
		t.Errorf("%s: %v", filepath.Join(root, rel), err)
		return
	}
	if !bytes.Equal(got, want) {
		t.Errorf("%s: %d bytes that differ from the %d written", filepath.Join(root, rel), len(got), len(want))
	}
}

func missing(t *testing.T, root, rel string) {
	t.Helper()
	if _, err := os.Stat(filepath.Join(root, rel)); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("%s should not exist (err %v)", filepath.Join(root, rel), err)
	}
}

// noTempFiles checks that no upload temporary files are left behind.
func noTempFiles(t *testing.T, root string) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for {
		var left []string
		filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
			if err == nil && strings.Contains(d.Name(), ".st-") {
				left = append(left, p)
			}
			return nil
		})
		if len(left) == 0 {
			return
		}
		if time.Now().After(deadline) {
			t.Errorf("temporary files left: %v", left)
			return
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Every combination of encryption on the main storage and on the replicas,
// with one and two replicas, for every way a client writes.
func TestReplicaMatrix(t *testing.T) {
	for _, mainEnc := range []bool{false, true} {
		for _, repEnc := range []bool{false, true} {
			for _, nRep := range []int{1, 2} {
				name := fmt.Sprintf("main_%s/replicas_%s/%d_replicas", onOff(mainEnc), onOff(repEnc), nRep)
				t.Run(name, func(t *testing.T) {
					t.Parallel()
					testReplicaCombination(t, mainEnc, repEnc, nRep)
				})
			}
		}
	}
}

func onOff(b bool) string {
	if b {
		return "encrypted"
	}
	return "plain"
}

func testReplicaCombination(t *testing.T, mainEnc, repEnc bool, nRep int) {
	w := newReplicaWorld(t, mainEnc)
	for i := range nRep {
		w.addReplica(t, fmt.Sprintf("replica%d", i+1), repEnc, w.rid)
	}
	cli, pool, tr := w.client(t, w.rw)
	waitListed(t, cli, w.tag, nRep)
	w.refresh(t, pool, tr)

	// Copies of an encrypted folder never travel over plain links.
	copied := !(mainEnc && !repEnc)
	if got := len(pool.Mirrors()["data"]); copied && got != nRep || !copied && got != 0 {
		t.Fatalf("pool copies to %d replicas, want %d (copied=%v)", got, map[bool]int{true: nRep}[copied], copied)
	}
	expect := func(t *testing.T, rel string, data []byte) {
		t.Helper()
		fileIs(t, w.ownerDir, rel, data)
		for _, r := range w.replicas {
			if copied {
				fileIs(t, r.dir, rel, data)
			} else {
				missing(t, r.dir, rel)
			}
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	local := t.TempDir()

	t.Run("small file in one request", func(t *testing.T) {
		src, data := randomFile(t, local, "small.txt", 3000)
		if _, err := pool.Upload(ctx, "data", src, "/small.txt"); err != nil {
			t.Fatal(err)
		}
		expect(t, "small.txt", data)
	})
	t.Run("large file in parallel chunks", func(t *testing.T) {
		src, data := randomFile(t, local, "large.bin", 3<<20+17)
		if _, err := pool.Upload(ctx, "data", src, "/large.bin"); err != nil {
			t.Fatal(err)
		}
		expect(t, "large.bin", data)
	})
	t.Run("nested folders", func(t *testing.T) {
		if err := pool.MkdirAll(ctx, "data", "/a/b/c"); err != nil {
			t.Fatal(err)
		}
		for _, r := range w.replicas {
			if st, err := os.Stat(filepath.Join(r.dir, "a/b/c")); copied && (err != nil || !st.IsDir()) {
				t.Errorf("replica %s: a/b/c not created: %v", r.name, err)
			}
		}
	})
	t.Run("folder tree", func(t *testing.T) {
		_, d1 := randomFile(t, local, "tree/x.txt", 100)
		_, d2 := randomFile(t, local, "tree/sub/y.bin", 600<<10)
		os.MkdirAll(filepath.Join(local, "tree/empty"), 0o755)
		if _, err := pool.UploadTree(ctx, "data", filepath.Join(local, "tree"), "/tree"); err != nil {
			t.Fatal(err)
		}
		expect(t, "tree/x.txt", d1)
		expect(t, "tree/sub/y.bin", d2)
	})
	t.Run("queued while offline then delivered", func(t *testing.T) {
		ob, err := outbox.Open(filepath.Join(t.TempDir(), "q"))
		if err != nil {
			t.Fatal(err)
		}
		src, data := randomFile(t, local, "queued.bin", 1<<20+5)
		ob.Enqueue(outbox.OpMkdir, "data", "/queued", "")
		if _, err := ob.EnqueuePut("data", src, "/queued/queued.bin"); err != nil {
			t.Fatal(err)
		}
		if res, err := ob.Deliver(ctx, pool, quiet); err != nil || res.Failed > 0 {
			t.Fatalf("deliver: %+v %v", res, err)
		}
		expect(t, "queued/queued.bin", data)
	})
	t.Run("overwrite keeps the newest copy", func(t *testing.T) {
		src, _ := randomFile(t, local, "over.txt", 2000)
		pool.Upload(ctx, "data", src, "/over.txt")
		src, data := randomFile(t, local, "over.txt", 5<<20)
		if _, err := pool.Upload(ctx, "data", src, "/over.txt"); err != nil {
			t.Fatal(err)
		}
		expect(t, "over.txt", data)
	})
	t.Run("delete and rename are not copied", func(t *testing.T) {
		src, data := randomFile(t, local, "keep.txt", 500)
		if _, err := pool.Upload(ctx, "data", src, "/keep.txt"); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Do(ctx, &protocol.Rename{Export: "data", OldPath: "/keep.txt", NewPath: "/moved.txt"}); err != nil {
			t.Fatal(err)
		}
		if _, err := pool.Do(ctx, &protocol.Remove{Export: "data", Path: "/small.txt"}); err != nil {
			t.Fatal(err)
		}
		missing(t, w.ownerDir, "keep.txt")
		missing(t, w.ownerDir, "small.txt")
		fileIs(t, w.ownerDir, "moved.txt", data)
		for _, r := range w.replicas {
			missing(t, r.dir, "moved.txt")
			if copied {
				fileIs(t, r.dir, "keep.txt", data)
				if _, err := os.Stat(filepath.Join(r.dir, "small.txt")); err != nil {
					t.Errorf("replica %s lost small.txt: %v", r.name, err)
				}
			}
		}
	})
	noTempFiles(t, w.ownerDir)
	for _, r := range w.replicas {
		noTempFiles(t, r.dir)
	}
	for _, ms := range pool.Mirrors() {
		for _, m := range ms {
			if m.Failures() > 0 {
				t.Errorf("replica %s: %d failed copies", m.Name, m.Failures())
			}
		}
	}
}

// A replica only gains files and folders: deleting, renaming and reading
// are refused, except the temporary-file steps of an upload.
func TestReplicaRefusesDestructiveOps(t *testing.T) {
	w := newReplicaWorld(t, false)
	r := w.addReplica(t, "replica", false, w.rid)
	os.WriteFile(filepath.Join(r.dir, "existing.txt"), []byte("keep me"), 0o644)
	os.Mkdir(filepath.Join(r.dir, "folder"), 0o755)
	cli, _, _ := w.client(t, w.rw)
	waitListed(t, cli, w.tag, 1)
	pool := transfer.NewPool(cli.Peer(r.id.ID()), config.Transfer{Workers: 2, ChunkSize: 64 << 10}, quiet)
	defer pool.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	refused := []protocol.Message{
		&protocol.Remove{Export: w.tag, Path: "/existing.txt"},
		&protocol.Rmdir{Export: w.tag, Path: "/folder"},
		&protocol.Rename{Export: w.tag, OldPath: "/existing.txt", NewPath: "/x.txt", Replace: true},
		&protocol.Rename{Export: w.tag, OldPath: "/.existing.txt.st-0000000a.tmp", NewPath: "/other.txt", Replace: true},
		&protocol.Open{Export: w.tag, Path: "/existing.txt", Flags: protocol.OpenRead},
		&protocol.Open{Export: w.tag, Path: "/existing.txt", Flags: protocol.OpenReadWrite},
		&protocol.ReadDir{Export: w.tag, Path: "/"},
		&protocol.GetFile{Export: w.tag, Path: "/existing.txt", MaxSize: 1 << 20},
	}
	for _, req := range refused {
		if _, err := pool.Do(ctx, req); protocol.CodeOf(err) != protocol.CodePermission {
			t.Errorf("%T %+v: got %v, want permission denied", req, req, err)
		}
	}
	fileIs(t, r.dir, "existing.txt", []byte("keep me"))

	allowed := []protocol.Message{
		&protocol.Mkdir{Export: w.tag, Path: "/new", Mode: 0o755},
		&protocol.PutFile{Export: w.tag, Path: "/new/f.txt", Mode: 0o644, Data: []byte("hello")},
		&protocol.PutFile{Export: w.tag, Path: "/new/.g.txt.st-0000abcd.tmp", Mode: 0o644, Data: []byte("tmp")},
		&protocol.Rename{Export: w.tag, OldPath: "/new/.g.txt.st-0000abcd.tmp", NewPath: "/new/g.txt", Replace: true},
		&protocol.SetAttr{Export: w.tag, Path: "/new/g.txt", Valid: protocol.SetMTime, MTime: time.Now().UnixNano()},
		&protocol.StatFS{Export: w.tag},
		&protocol.Stat{Export: w.tag, Path: "/new/g.txt"},
	}
	for _, req := range allowed {
		if _, err := pool.Do(ctx, req); err != nil {
			t.Errorf("%T: %v", req, err)
		}
	}
	fileIs(t, r.dir, "new/f.txt", []byte("hello"))
	fileIs(t, r.dir, "new/g.txt", []byte("tmp"))
	// Free space is reported (replica folders are writable).
	resp, err := pool.Do(ctx, &protocol.StatFS{Export: w.tag})
	if err != nil || resp.(*protocol.StatFSResp).AvailBytes == 0 {
		t.Errorf("statfs on replica: %+v %v", resp, err)
	}
}

// Only clients that may write to the original folder can reach its
// replicas; replica_allow limits which storages may hold copies.
func TestReplicaAccessControl(t *testing.T) {
	allowedReplica := newIdentity(t)
	w := newReplicaWorld(t, false, allowedReplica.ID())
	good := &replicaNode{id: allowedReplica, dir: t.TempDir(), name: "allowed", rid: w.rid}
	good.start(t, w.e)
	other := w.addReplica(t, "not-allowed", false, w.rid)

	cli, pool, tr := w.client(t, w.rw)
	list := waitListed(t, cli, w.tag, 1)
	if list[0].StorageID != allowedReplica.ID() {
		t.Fatalf("listed %s, want the allowed replica", list[0].StorageID)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := protocol.Call(ctx, cli.Peer(other.id.ID()), &protocol.StatFS{Export: w.tag}); protocol.CodeOf(err) != protocol.CodeUnavailable {
		t.Errorf("client reached a replica outside replica_allow: %v", err)
	}
	w.refresh(t, pool, tr)
	src, data := randomFile(t, t.TempDir(), "f.txt", 1234)
	if _, err := pool.Upload(ctx, "data", src, "/f.txt"); err != nil {
		t.Fatal(err)
	}
	fileIs(t, good.dir, "f.txt", data)
	missing(t, other.dir, "f.txt")

	for _, c := range []struct {
		name string
		id   *identity.Identity
	}{{"read-only client", w.ro}, {"client without access", w.stranger}} {
		s := connect(t, w.e.options(t, protocol.RoleClient, c.name, c.id))
		if s == nil {
			t.Fatal("client did not connect")
		}
		if list, err := s.Replicas(ctx, []string{w.tag}); err != nil || len(list) != 0 {
			t.Errorf("%s sees replicas %v (%v)", c.name, list, err)
		}
		if _, err := protocol.Call(ctx, s.Peer(allowedReplica.ID()), &protocol.StatFS{Export: w.tag}); protocol.CodeOf(err) != protocol.CodeUnavailable {
			t.Errorf("%s reached the replica: %v", c.name, err)
		}
	}
}

// A storage started with a wrong replica ID, or announcing forged or
// replayed proofs, gets the same silent OK as a correct one, but never
// receives copies or grants.
func TestWrongReplicaIDIsSilent(t *testing.T) {
	w := newReplicaWorld(t, false)
	right := w.addReplica(t, "right", false, w.rid)
	wrongID := identity.NewReplicaID(w.owner.ID()) // valid format, different secret
	wrong := w.addReplica(t, "wrong", false, wrongID)
	cli, pool, tr := w.client(t, w.rw)
	list := waitListed(t, cli, w.tag, 1)
	if list[0].StorageID != right.id.ID() {
		t.Fatalf("listed %v", list)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	// Forged and replayed claims: the server answers OK and ignores them.
	thief := newIdentity(t)
	ts := connect(t, w.e.options(t, protocol.RoleStorage, "thief", thief))
	if ts == nil {
		t.Fatal("thief did not connect")
	}
	k := identity.NewReplicaKey(w.rid)
	replayed := protocol.ReplicaClaim{Tag: w.tag, Key: k.Public(), Proof: k.Prove(identity.ReplicaHolderRole, right.id.ID())}
	forgedKey := identity.NewReplicaKey(wrongID)
	forged := protocol.ReplicaClaim{Tag: w.tag, Key: forgedKey.Public(), Proof: forgedKey.Prove(identity.ReplicaHolderRole, thief.ID())}
	garbage := protocol.ReplicaClaim{Tag: w.tag, Key: []byte("not a key"), Proof: []byte("x")}
	ownerClaim := protocol.ReplicaClaim{Tag: w.tag, Key: forgedKey.Public(), Proof: forgedKey.Prove(identity.ReplicaOwnerRole, thief.ID())}
	err := ts.Announce(ctx, &protocol.Announce{Name: "thief", Clients: []string{w.stranger.ID()},
		Replicas: []protocol.ReplicaClaim{replayed, forged, garbage},
		Shares:   []protocol.AnnouncedShare{{Name: "steal", Clients: []string{w.stranger.ID()}, Replica: ownerClaim}}})
	if err != nil {
		t.Fatalf("server revealed a rejection: %v", err)
	}
	time.Sleep(100 * time.Millisecond)
	list = waitListed(t, cli, w.tag, 1)
	if list[0].StorageID != right.id.ID() {
		t.Fatalf("listed %v after forged claims", list)
	}
	// The owner and its clients are unchanged: the thief's client cannot
	// reach the real replica.
	st := connect(t, w.e.options(t, protocol.RoleClient, "stranger", w.stranger))
	if l, _ := st.Replicas(ctx, []string{w.tag}); len(l) != 0 {
		t.Fatalf("forged owner claim granted replicas: %v", l)
	}
	for _, d := range w.e.srv.Directory().Replicas {
		if d.Tag == w.tag && d.Owner != w.owner.ID() {
			t.Fatalf("owner of the folder changed to %s", d.Owner)
		}
	}

	w.refresh(t, pool, tr)
	src, data := randomFile(t, t.TempDir(), "f.txt", 4321)
	if _, err := pool.Upload(ctx, "data", src, "/f.txt"); err != nil {
		t.Fatal(err)
	}
	fileIs(t, right.dir, "f.txt", data)
	missing(t, wrong.dir, "f.txt")
}

// A replica that turns encryption off while it receives copies of an
// encrypted folder gets no more copies after the next check, even without
// a restart; turning it back on resumes them.
func TestReplicaTurningEncryptionOff(t *testing.T) {
	w := newReplicaWorld(t, true)
	r := w.addReplica(t, "r1", true, w.rid)
	cli, pool, tr := w.client(t, w.rw)
	waitListed(t, cli, w.tag, 1)
	w.refresh(t, pool, tr)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	local := t.TempDir()
	put := func(name string) []byte {
		t.Helper()
		src, data := randomFile(t, local, name, 256<<10)
		if _, err := pool.Upload(ctx, "data", src, "/"+name); err != nil {
			t.Fatal(err)
		}
		fileIs(t, w.ownerDir, name, data)
		return data
	}
	fileIs(t, r.dir, "before.bin", put("before.bin"))

	r.agent.encrypt.Store(false)
	w.refresh(t, pool, tr)
	put("plain.bin")
	missing(t, r.dir, "plain.bin")

	r.agent.encrypt.Store(true)
	w.refresh(t, pool, tr)
	fileIs(t, r.dir, "again.bin", put("again.bin"))
}

// Replicas going down get no copies (and do not slow writes down); when
// they are back, the next check includes them again.
func TestReplicaDownAndBack(t *testing.T) {
	w := newReplicaWorld(t, true)
	r1 := w.addReplica(t, "r1", true, w.rid)
	r2 := w.addReplica(t, "r2", true, w.rid)
	cli, pool, tr := w.client(t, w.rw)
	waitListed(t, cli, w.tag, 2)
	w.refresh(t, pool, tr)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	local := t.TempDir()

	r2.stop()
	waitListed(t, cli, w.tag, 1)
	w.refresh(t, pool, tr)
	src, d1 := randomFile(t, local, "while-down.bin", 2<<20)
	start := time.Now()
	if _, err := pool.Upload(ctx, "data", src, "/while-down.bin"); err != nil {
		t.Fatal(err)
	}
	t.Logf("upload with one replica down: %s", time.Since(start).Round(time.Millisecond))
	fileIs(t, w.ownerDir, "while-down.bin", d1)
	fileIs(t, r1.dir, "while-down.bin", d1)
	missing(t, r2.dir, "while-down.bin")

	r2.start(t, w.e)
	waitListed(t, cli, w.tag, 2)
	w.refresh(t, pool, tr)
	src, d2 := randomFile(t, local, "after.bin", 1<<20)
	if _, err := pool.Upload(ctx, "data", src, "/after.bin"); err != nil {
		t.Fatal(err)
	}
	fileIs(t, r1.dir, "after.bin", d2)
	fileIs(t, r2.dir, "after.bin", d2)

	// A replica that dies in the middle of an upload must not fail it.
	src, d3 := randomFile(t, local, "mid.bin", 8<<20)
	done := make(chan error, 1)
	go func() { _, err := pool.Upload(ctx, "data", src, "/mid.bin"); done <- err }()
	time.Sleep(30 * time.Millisecond)
	r1.stop()
	if err := <-done; err != nil {
		t.Fatalf("upload failed because a replica went away: %v", err)
	}
	fileIs(t, w.ownerDir, "mid.bin", d3)
	fileIs(t, r2.dir, "mid.bin", d3)
	if b, err := os.ReadFile(filepath.Join(r1.dir, "mid.bin")); err == nil && !bytes.Equal(b, d3) {
		t.Error("the replica that died shows a partial file under the final name")
	}
}

// While the main storage is offline nothing reaches the replicas; queued
// changes are copied when it is delivered.
func TestReplicaWhileMainOffline(t *testing.T) {
	w := newReplicaWorld(t, false)
	r := w.addReplica(t, "replica", false, w.rid)
	cli, pool, tr := w.client(t, w.rw)
	waitListed(t, cli, w.tag, 1)
	w.mainAgent.stop()
	waitStorages(t, cli)
	// The directory keeps the folder's grants, so replicas stay listed.
	waitListed(t, cli, w.tag, 1)

	ob, _ := outbox.Open(filepath.Join(t.TempDir(), "q"))
	src, data := randomFile(t, t.TempDir(), "later.bin", 700<<10)
	ob.EnqueuePut("data", src, "/later.bin")
	missing(t, r.dir, "later.bin")

	w.mainAgent = storageAgent(t, w.e, "main", w.owner, w.mainShares(nil), false)
	waitStorages(t, cli, w.owner.ID())
	w.refresh(t, pool, tr)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if res, err := ob.Deliver(ctx, pool, quiet); err != nil || res.Failed > 0 {
		t.Fatalf("deliver: %+v %v", res, err)
	}
	fileIs(t, w.ownerDir, "later.bin", data)
	fileIs(t, r.dir, "later.bin", data)
}

// Several folders on one storage each have their own replica ID; a replica
// of one folder never receives another folder's data.
func TestReplicaIDsArePerFolder(t *testing.T) {
	e := startRelay(t)
	owner, rw := newIdentity(t), newIdentity(t)
	cfg := &config.Storage{Shares: []config.Share{
		{Name: "a", Path: t.TempDir(), Clients: []config.Grant{{ID: rw.ID()}}},
		{Name: "b", Path: t.TempDir(), Clients: []config.Grant{{ID: rw.ID()}}},
	}}
	cfg.EnsureReplicaIDs(owner.ID())
	if cfg.Shares[0].ReplicaID == cfg.Shares[1].ReplicaID || cfg.Shares[0].ReplicaID == "" {
		t.Fatalf("replica IDs not unique per folder: %q %q", cfg.Shares[0].ReplicaID, cfg.Shares[1].ReplicaID)
	}
	if cfg.EnsureReplicaIDs(owner.ID()) {
		t.Fatal("replica IDs changed on the second call")
	}
	storageAgent(t, e, "main", owner, cfg.Shares, false)
	repA := &replicaNode{id: newIdentity(t), dir: t.TempDir(), name: "copy-of-a", rid: cfg.Shares[0].ReplicaID}
	repA.start(t, e)

	cli := connect(t, e.options(t, protocol.RoleClient, "pc", rw))
	waitStorages(t, cli, owner.ID())
	tagA := identity.NewReplicaKey(cfg.Shares[0].ReplicaID).Tag()
	tagB := identity.NewReplicaKey(cfg.Shares[1].ReplicaID).Tag()
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	resp, err := protocol.Call(ctx, cli.Peer(owner.ID()), &protocol.ListExports{})
	if err != nil {
		t.Fatal(err)
	}
	for _, x := range resp.(*protocol.ListExportsResp).Exports {
		if want := map[string]string{"a": tagA, "b": tagB}[x.Name]; x.ReplicaTag != want {
			t.Errorf("share %s reports tag %q, want %q", x.Name, x.ReplicaTag, want)
		}
	}
	waitListed(t, cli, tagA, 1)
	pool := transfer.NewPool(cli.Peer(owner.ID()), config.Transfer{Workers: 4, ChunkSize: 256 << 10}, quiet)
	tr := replica.New(cli, owner.ID(), config.Transfer{Workers: 2, ChunkSize: 256 << 10}, nil, quiet)
	defer pool.Close()
	defer tr.Close(pool)
	tr.Refresh(ctx, pool, map[string]string{"a": tagA, "b": tagB})
	src, data := randomFile(t, t.TempDir(), "f.txt", 999)
	pool.Upload(ctx, "a", src, "/in-a.txt")
	pool.Upload(ctx, "b", src, "/in-b.txt")
	fileIs(t, repA.dir, "in-a.txt", data)
	missing(t, repA.dir, "in-b.txt")
}

// The directory reports every agent's health, configuration and modes.
func TestDirectoryReportsHealthAndConfig(t *testing.T) {
	w := newReplicaWorld(t, true)
	r := w.addReplica(t, "replica", true, w.rid)
	cli, _, _ := w.client(t, w.rw)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	cli.Announce(ctx, &protocol.Announce{Name: "pc", Settings: []string{"workers=8", "replica_check=10s"}})
	waitListed(t, cli, w.tag, 1)
	time.Sleep(50 * time.Millisecond)

	d := w.e.srv.Directory()
	byID := map[string]relay.AgentStatus{}
	for _, a := range append(d.Storages, d.Clients...) {
		byID[a.ID] = a
	}
	main, rep, pc := byID[w.owner.ID()], byID[r.id.ID()], byID[w.rw.ID()]
	if !main.Healthy || !main.Encrypt || len(main.Shares) != 1 || main.Shares[0].Replica.Tag != w.tag || main.Lanes != 4 {
		t.Errorf("main storage entry %+v", main)
	}
	if !rep.Healthy || len(rep.Replicas) != 1 || rep.Replicas[0] != w.tag {
		t.Errorf("replica entry %+v", rep)
	}
	if !pc.Healthy || strings.Join(pc.Settings, " ") != "workers=8 replica_check=10s" {
		t.Errorf("client entry %+v", pc)
	}
	if len(d.Replicas) != 1 || d.Replicas[0].Owner != w.owner.ID() || !d.Replicas[0].OwnerOnline ||
		len(d.Replicas[0].Holders) != 1 || !d.Replicas[0].Holders[0].Healthy {
		t.Errorf("replica sets %+v", d.Replicas)
	}
	for _, sh := range main.Shares {
		if sh.Replica.Key != nil || sh.Replica.Proof != nil {
			t.Error("directory keeps replica keys or proofs")
		}
	}
	if strings.Contains(fmt.Sprintf("%+v", d), w.rid) {
		t.Error("the secret replica ID reached the server")
	}
}

// Floods from one address are dropped without an answer; other addresses
// and later connections are not affected.
func TestConnectionFloodIsDropped(t *testing.T) {
	e := startRelay(t)
	l := relay.DefaultLimits()
	l.ConnRate, l.ConnBurst, l.FailCost = 2, 5, 0
	e.srv.SetLimits(l)
	dropped := 0
	var conns []net.Conn
	for range 20 {
		c, err := net.Dial("tcp", e.addr)
		if err != nil {
			t.Fatal(err)
		}
		conns = append(conns, c)
	}
	for _, c := range conns {
		c.SetReadDeadline(time.Now().Add(300 * time.Millisecond))
		if _, err := c.Read(make([]byte, 1)); errors.Is(err, os.ErrDeadlineExceeded) {
			continue // kept open, waiting for a TLS hello
		}
		dropped++
		c.Close()
	}
	for _, c := range conns {
		c.Close()
	}
	if dropped < 10 {
		t.Fatalf("only %d of 20 flood connections were dropped", dropped)
	}
	time.Sleep(3 * time.Second) // refill
	l.ConnBurst = 50
	e.srv.SetLimits(l)
	if s := connect(t, e.options(t, protocol.RoleClient, "pc", newIdentity(t))); s == nil {
		t.Fatal("a normal client could not connect after the flood")
	}
}

// Repeated failed handshakes lock the address out for a while.
func TestFailedHandshakesAreThrottled(t *testing.T) {
	e := startRelay(t)
	l := relay.DefaultLimits()
	l.ConnRate, l.ConnBurst, l.FailCost = 0.5, 30, 20
	e.srv.SetLimits(l)
	// Two failures leave the address about 12 tokens short: locked out for
	// over 20 seconds.
	for range 2 {
		c, err := net.Dial("tcp", e.addr)
		if err != nil {
			t.Fatal(err)
		}
		c.Write([]byte("this is not TLS\r\n\r\n"))
		c.SetReadDeadline(time.Now().Add(2 * time.Second))
		c.Read(make([]byte, 64))
		c.Close()
	}
	time.Sleep(100 * time.Millisecond)
	o := e.options(t, protocol.RoleClient, "pc", newIdentity(t))
	o.Upstream.MaxReconnect = 5 * time.Second
	if s := connect(t, o); s != nil {
		t.Fatal("address was not throttled after failed handshakes")
	}
}

// Too many server requests from one session are refused, not served.
func TestRequestRateLimit(t *testing.T) {
	e := startRelay(t)
	l := relay.DefaultLimits()
	l.ReqRate, l.ReqBurst, l.FailCost = 1, 5, 0
	e.srv.SetLimits(l)
	s := connect(t, e.options(t, protocol.RoleClient, "pc", newIdentity(t)))
	if s == nil {
		t.Fatal("client did not connect")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	limited := 0
	for range 20 {
		if _, err := s.Storages(ctx); protocol.CodeOf(err) == protocol.CodeUnavailable {
			limited++
		}
	}
	if limited < 10 {
		t.Fatalf("only %d of 20 rapid requests were limited", limited)
	}
}
