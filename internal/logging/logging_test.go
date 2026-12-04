// Organization: Data in Peta
// Author: Arpana Shrivastva

package logging

import (
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"storage-tunnel/internal/config"
)

func files(t *testing.T, dir string) []string {
	t.Helper()
	entries, _ := os.ReadDir(dir)
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	sort.Strings(out)
	return out
}

func TestDailyRotationAndRetention(t *testing.T) {
	dir := t.TempDir()
	for _, name := range []string{"client_20261001.log", "client_20261104.log", "client_20261105.log", "server_20260101.log", "notes.txt"} {
		os.WriteFile(filepath.Join(dir, name), []byte("old\n"), 0o640)
	}
	day := time.Date(2026, 12, 4, 23, 59, 0, 0, time.Local)
	d := newDaily(dir, "client", 30)
	d.now = func() time.Time { return day }
	defer d.Close()

	if got := files(t, dir); len(got) != 5 {
		t.Fatalf("files created before any write: %v", got)
	}
	d.Write([]byte("a\n")) // Dec 4: keeps Nov 5 .. Dec 4
	if got := files(t, dir); strings.Join(got, ",") != "client_20261105.log,client_20261204.log,notes.txt,server_20260101.log" {
		t.Fatalf("after first write: %v", got)
	}
	day = day.Add(2 * time.Minute) // past midnight: keeps Nov 6 .. Dec 5
	d.Write([]byte("b\n"))
	if got := files(t, dir); strings.Join(got, ",") != "client_20261204.log,client_20261205.log,notes.txt,server_20260101.log" {
		t.Fatalf("after midnight: %v", got)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "client_20261205.log")); string(b) != "b\n" {
		t.Fatalf("day file = %q", b)
	}
}

func TestOnlyWarningsReachFiles(t *testing.T) {
	dir := t.TempDir()
	c := config.Log{Level: "info", Format: "text", Dir: dir, FileLevel: "warn", KeepDays: 30}
	log, closer, err := New("storage", c)
	if err != nil {
		t.Fatal(err)
	}
	log.Info("routine message")
	log.Warn("disk almost full")
	log.Error("share not accessible")
	closer.Close()

	name := "storage_" + time.Now().Format("20060102") + ".log"
	b, err := os.ReadFile(filepath.Join(dir, name))
	if err != nil {
		t.Fatal(err)
	}
	s := string(b)
	if strings.Contains(s, "routine") || !strings.Contains(s, "disk almost full") || !strings.Contains(s, "share not accessible") {
		t.Fatalf("log file content:\n%s", s)
	}
}
