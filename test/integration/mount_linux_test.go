// Organization: Data in Peta
// Author: Arpana Shrivastva

//go:build linux

package integration

import (
	"bytes"
	"crypto/rand"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"storage-tunnel/internal/mount"
	"storage-tunnel/internal/transfer"
)

// Through a mounted partition, normal file operations work and created or
// written files and folders reach the replicas.
func TestMountedPartitionWithReplicas(t *testing.T) {
	for _, tuned := range []bool{false, true} {
		t.Run(map[bool]string{false: "kernel requests", true: "coalesced writes and read-ahead"}[tuned], func(t *testing.T) {
			testMountedPartition(t, tuned)
		})
	}
}

func testMountedPartition(t *testing.T, tuned bool) {
	if err := mount.Supported(); err != nil {
		t.Skip(err)
	}
	w := newReplicaWorld(t, true)
	r := w.addReplica(t, "replica", true, w.rid)
	cli, pool, tr := w.client(t, w.rw)
	waitListed(t, cli, w.tag, 1)
	w.refresh(t, pool, tr)
	target := filepath.Join(t.TempDir(), "Raw Data")
	m, err := mount.New(mount.Options{Target: target, Share: "data", Volume: "Raw Data",
		Source: func() *transfer.Pool { return pool }, Log: quiet, CoalesceWrites: tuned, ReadAhead: tuned})
	if err != nil {
		t.Skipf("cannot mount here: %v", err)
	}
	t.Cleanup(func() { m.Unmount() })

	var st syscall.Statfs_t
	if err := syscall.Statfs(target, &st); err != nil || st.Blocks == 0 {
		t.Fatalf("statfs: %+v %v", st, err)
	}
	info, _ := os.ReadFile("/proc/self/mountinfo")
	for _, line := range strings.Split(string(info), "\n") {
		if strings.Contains(line, strings.ReplaceAll(target, " ", `\040`)) && !strings.Contains(line, " fuse.storage-tunnel tunnel-storage ") {
			t.Errorf("mount should show source tunnel-storage: %s", line)
		}
	}
	if err := os.MkdirAll(filepath.Join(target, "x/y"), 0o755); err != nil {
		t.Fatal(err)
	}
	data := make([]byte, 6<<20+3)
	rand.Read(data)
	if err := os.WriteFile(filepath.Join(target, "x/y/big.bin"), data, 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := os.ReadFile(filepath.Join(target, "x/y/big.bin"))
	if err != nil || !bytes.Equal(got, data) {
		t.Fatalf("read back through the mount: %d bytes, %v", len(got), err)
	}
	// Small requests, as Windows sends them: 4 KiB writes with one range
	// rewritten, then 4 KiB reads and a jump backwards.
	small := make([]byte, 3<<20+100)
	rand.Read(small)
	sf, err := os.Create(filepath.Join(target, "small-io.bin"))
	if err != nil {
		t.Fatal(err)
	}
	for off := 0; off < len(small); off += 4096 {
		if _, err := sf.Write(small[off:min(off+4096, len(small))]); err != nil {
			t.Fatal(err)
		}
	}
	copy(small[1<<20:], bytes.Repeat([]byte{7}, 10000))
	if _, err := sf.WriteAt(small[1<<20:1<<20+10000], 1<<20); err != nil {
		t.Fatal(err)
	}
	if err := sf.Close(); err != nil {
		t.Fatal(err)
	}
	rf, err := os.Open(filepath.Join(target, "small-io.bin"))
	if err != nil {
		t.Fatal(err)
	}
	var back []byte
	buf := make([]byte, 4096)
	for {
		n, err := rf.Read(buf)
		back = append(back, buf[:n]...)
		if err != nil {
			break
		}
	}
	if !bytes.Equal(back, small) {
		t.Fatalf("small-request file: read back %d bytes that differ from the %d written", len(back), len(small))
	}
	if n, err := rf.ReadAt(buf, 12345); err != nil || !bytes.Equal(buf[:n], small[12345:12345+4096]) {
		t.Fatalf("read at an earlier offset: %d %v", n, err)
	}
	rf.Close()
	fileIs(t, w.ownerDir, "small-io.bin", small)
	fileIs(t, r.dir, "small-io.bin", small)

	ents, err := os.ReadDir(filepath.Join(target, "x/y"))
	if err != nil || len(ents) != 1 || ents[0].Name() != "big.bin" {
		t.Fatalf("readdir: %v %v", ents, err)
	}
	if err := os.Rename(filepath.Join(target, "x/y/big.bin"), filepath.Join(target, "x/big.bin")); err != nil {
		t.Fatal(err)
	}
	os.WriteFile(filepath.Join(target, "gone.txt"), []byte("bye"), 0o644)
	if err := os.Remove(filepath.Join(target, "gone.txt")); err != nil {
		t.Fatal(err)
	}
	fileIs(t, w.ownerDir, "x/big.bin", data)
	missing(t, w.ownerDir, "gone.txt")
	// Creates and writes were copied; the rename and delete were not.
	fileIs(t, r.dir, "x/y/big.bin", data)
	fileIs(t, r.dir, "gone.txt", []byte("bye"))
	missing(t, r.dir, "x/big.bin")
}
