// Organization: Data in Peta
// Author: Arpana Shrivastva

package integration

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/replica"
	"storage-tunnel/internal/transfer"
)

// eventually waits until cond holds.
func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(15 * time.Second)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting: %s", what)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

func exists(root, rel string) bool {
	_, err := os.Stat(filepath.Join(root, rel))
	return err == nil
}

// A replica that was down gets what it missed once it is back: files,
// folders, and renamed entries (renames themselves are never copied).
func TestReplicaCatchesUpAfterDowntime(t *testing.T) {
	w := newReplicaWorld(t, true)
	r := w.addReplica(t, "replica", true, w.rid)
	w.backlog = replica.OpenBacklog(t.TempDir(), quiet)
	cli, pool, tr := w.client(t, w.rw)
	waitListed(t, cli, w.tag, 1)
	w.refresh(t, pool, tr)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	local := t.TempDir()

	// While healthy, a rename is not copied but caught up at the next check.
	src, small := randomFile(t, local, "x.txt", 1000)
	if _, err := pool.Upload(ctx, "data", src, "/x.txt"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Do(ctx, &protocol.Rename{Export: "data", OldPath: "/x.txt", NewPath: "/y.txt"}); err != nil {
		t.Fatal(err)
	}
	missing(t, r.dir, "y.txt")

	r.stop()
	waitListed(t, cli, w.tag, 0)
	w.refresh(t, pool, tr)
	src, big := randomFile(t, local, "big.bin", 3<<20)
	if _, err := pool.Upload(ctx, "data", src, "/big.bin"); err != nil {
		t.Fatal(err)
	}
	if err := pool.MkdirAll(ctx, "data", "/dir/sub"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Upload(ctx, "data", src, "/dir/sub/big2.bin"); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Do(ctx, &protocol.Rename{Export: "data", OldPath: "/dir", NewPath: "/renamed"}); err != nil {
		t.Fatal(err)
	}
	if p := w.backlog.Pending(); len(p) != 1 || p[0].Paths == 0 {
		t.Fatalf("pending = %+v", p)
	}
	missing(t, r.dir, "big.bin")

	r.start(t, w.e)
	waitListed(t, cli, w.tag, 1)
	w.refresh(t, pool, tr)
	eventually(t, "replica caught up", func() bool {
		return exists(r.dir, "big.bin") && exists(r.dir, "renamed/sub/big2.bin") && exists(r.dir, "y.txt") &&
			len(w.backlog.Pending()) == 0
	})
	fileIs(t, r.dir, "big.bin", big)
	fileIs(t, r.dir, "renamed/sub/big2.bin", big)
	fileIs(t, r.dir, "y.txt", small)
	if st, _ := os.Stat(filepath.Join(r.dir, "big.bin")); st != nil {
		main, _ := os.Stat(filepath.Join(w.ownerDir, "big.bin"))
		if !st.ModTime().Equal(main.ModTime()) {
			t.Errorf("modification time not kept: %v vs %v", st.ModTime(), main.ModTime())
		}
	}
	noTempFiles(t, r.dir)
}

// verify-replicas: SyncTree finds and copies what a replica lacks.
func TestSyncTreeFindsAndFixesDifferences(t *testing.T) {
	w := newReplicaWorld(t, false)
	r := w.addReplica(t, "replica", false, w.rid)
	cli, pool, _ := w.client(t, w.rw)
	waitListed(t, cli, w.tag, 1)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	// Files written on the storage directly never reached the replica.
	os.MkdirAll(filepath.Join(w.ownerDir, "a", "b"), 0o755)
	_, d1 := randomFile(t, filepath.Join(w.ownerDir, "a", "b"), "one.bin", 2<<20)
	_, d2 := randomFile(t, w.ownerDir, "two.txt", 10)
	os.WriteFile(filepath.Join(r.dir, "two.txt"), []byte("stale"), 0o644)

	rp := transfer.NewPool(cli.Peer(r.id.ID()), config.Transfer{Workers: 4, ChunkSize: 256 << 10}, quiet)
	defer rp.Close()
	st, err := transfer.SyncTree(ctx, pool, "data", rp, w.tag, "/", false)
	if err != nil {
		t.Fatal(err)
	}
	if st.MissingDirs != 2 || st.Missing != 1 || st.Differ != 1 || st.Copied != 0 {
		t.Fatalf("check found %+v", st)
	}
	missing(t, r.dir, "a")
	st, err = transfer.SyncTree(ctx, pool, "data", rp, w.tag, "/", true)
	if err != nil || st.Copied != 2 {
		t.Fatalf("fix: %+v, %v", st, err)
	}
	fileIs(t, r.dir, "a/b/one.bin", d1)
	fileIs(t, r.dir, "two.txt", d2)
	st, _ = transfer.SyncTree(ctx, pool, "data", rp, w.tag, "/", false)
	if st.MissingDirs+st.Missing+st.Differ != 0 {
		t.Fatalf("differences left after fixing: %+v", st)
	}
}

// A create the main storage refuses never reaches a replica.
func TestRefusedCreateIsNotCopied(t *testing.T) {
	w := newReplicaWorld(t, false)
	r := w.addReplica(t, "replica", false, w.rid)
	cli, pool, tr := w.client(t, w.rw)
	waitListed(t, cli, w.tag, 1)
	w.refresh(t, pool, tr)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if _, err := pool.Do(ctx, &protocol.Mkdir{Export: "data", Path: "/no-parent/child", Mode: 0o755}); err == nil {
		t.Fatal("main storage created a folder without its parent")
	}
	if _, err := pool.Do(ctx, &protocol.Open{Export: "data", Path: "/no-parent/f", Flags: protocol.OpenWrite | protocol.OpenCreate, Mode: 0o644}); err == nil {
		t.Fatal("main storage created a file without its folder")
	}
	time.Sleep(200 * time.Millisecond)
	missing(t, r.dir, "no-parent")
}

// The backlog survives a client restart.
func TestBacklogPersists(t *testing.T) {
	dir := t.TempDir()
	b := replica.OpenBacklog(dir, quiet)
	b.SetShares(map[string]string{"data": "RTAAAA"})
	b.Learn("RTAAAA", "REPL-ICA1", "copy")
	b.Record("RTAAAA", "REPL-ICA1", "/a/b.txt")
	b.Record("RTAAAA", "REPL-ICA1", "/a/b.txt")
	b.Record("RTAAAA", "REPL-ICA1", "/c")
	b.Close()

	b = replica.OpenBacklog(dir, quiet)
	defer b.Close()
	b.SetShares(map[string]string{"data": "RTAAAA"})
	if tag, ids := b.Replicas("data"); tag != "RTAAAA" || len(ids) != 1 {
		t.Fatalf("known replicas lost: %q %v", tag, ids)
	}
	p := b.Pending()
	if len(p) != 1 || p[0].Paths != 2 || p[0].Name != "copy" {
		t.Fatalf("pending after restart = %+v", p)
	}
	var seen []string
	n, err := b.Replay(context.Background(), "RTAAAA", "REPL-ICA1", func(_ context.Context, p string) error {
		seen = append(seen, p)
		return nil
	})
	if err != nil || n != 2 || strings.Join(seen, ",") != "/a/b.txt,/c" {
		t.Fatalf("replay: n=%d err=%v seen=%v", n, err, seen)
	}
	if len(b.Pending()) != 0 {
		t.Fatal("paths left after replay")
	}
}
