// Organization: Data in Peta
// Author: Arpana Shrivastva

package main

import (
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/identity"
)

// testApp runs the window's commands in this process.
func testApp(t *testing.T) (*storageApp, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "storage.yaml")
	if _, err := config.EnsureStorage(path); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.ReadStorage(path)
	if err != nil {
		t.Fatal(err)
	}
	cfg.KeyFile = filepath.Join(dir, "storage.key")
	cfg.Server.Address, cfg.Server.TLS.PinSHA256 = "127.0.0.1:7443", strings.Repeat("ab", 32)
	if err := config.Save(path, cfg); err != nil {
		t.Fatal(err)
	}
	cmds := map[string]func([]string) error{"share": share, "unshare": unshare, "replicate": replicate, "list": list}
	run := func(args ...string) (string, error) {
		return "", cmds[args[0]](append(args[1:], "-config", path))
	}
	return &storageApp{path: path, run: run}, dir
}

func newClientID(t *testing.T) string {
	id, _, err := identity.LoadOrCreate(filepath.Join(t.TempDir(), "c.key"))
	if err != nil {
		t.Fatal(err)
	}
	return id.ID()
}

func state(t *testing.T, a *storageApp) (out struct {
	ID       string
	Settings map[string]string
	Shares   []guiShare
}) {
	t.Helper()
	st, err := a.State()
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(st)
	json.Unmarshal(b, &out)
	return out
}

func TestGUIManagesSharesAndClients(t *testing.T) {
	a, dir := testApp(t)
	alice, bob := newClientID(t), newClientID(t)
	folder := filepath.Join(dir, "data", "raw")
	if _, err := a.Do("share", map[string]string{"path": folder, "name": "raw", "client": alice, "drive": "RAW Data", "anydisk": "true"}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Do("grant", map[string]string{"share": "raw", "client": bob, "drive": "Raw RO", "readonly": "true"}); err != nil {
		t.Fatal(err)
	}
	s := state(t, a)
	if s.ID == "" || len(s.Shares) != 1 {
		t.Fatalf("state %+v", s)
	}
	sh := s.Shares[0]
	if sh.Path != folder || sh.ReplicaID == "" || len(sh.Clients) != 2 {
		t.Fatalf("share %+v", sh)
	}
	if c := sh.Clients[0]; c.ID != alice || c.Drive != "RAW Data" || c.ReadOnly {
		t.Fatalf("alice %+v", c)
	}
	if c := sh.Clients[1]; c.ID != bob || c.Drive != "Raw RO" || !c.ReadOnly {
		t.Fatalf("bob %+v", c)
	}
	// Editing a client changes its grant in place.
	if _, err := a.Do("grant", map[string]string{"share": "raw", "client": bob, "drive": "Raw", "readonly": "false"}); err != nil {
		t.Fatal(err)
	}
	if c := state(t, a).Shares[0].Clients[1]; c.Drive != "Raw" || c.ReadOnly {
		t.Fatalf("edited bob %+v", c)
	}
	if _, err := a.Do("revoke", map[string]string{"share": "raw", "client": alice}); err != nil {
		t.Fatal(err)
	}
	if cs := state(t, a).Shares[0].Clients; len(cs) != 1 || cs[0].ID != bob {
		t.Fatalf("after revoke %+v", cs)
	}

	// A copy of another storage's folder.
	other, _, _ := identity.LoadOrCreate(filepath.Join(t.TempDir(), "o.key"))
	rid := identity.NewReplicaID(other.ID())
	if _, err := a.Do("replicate", map[string]string{"path": filepath.Join(dir, "copies"), "replicaid": rid}); err != nil {
		t.Fatal(err)
	}
	if s := state(t, a); len(s.Shares) != 2 || s.Shares[1].ReplicaOf != rid {
		t.Fatalf("replica %+v", s.Shares)
	}
	if _, err := a.Do("unshare", map[string]string{"share": "raw"}); err != nil {
		t.Fatal(err)
	}
	if s := state(t, a); len(s.Shares) != 1 || s.Shares[0].Name != "copies" {
		t.Fatalf("after unshare %+v", s.Shares)
	}
	if _, err := a.Do("grant", map[string]string{"share": "copies", "client": bob}); err == nil {
		t.Fatal("granted a client on a replica folder")
	}
}

func TestGUISettings(t *testing.T) {
	a, _ := testApp(t)
	s := state(t, a)
	if s.Settings["compression"] != "on" || s.Settings["direct"] != ":7444" || s.Settings["updates"] != "notify" {
		t.Fatalf("defaults %v", s.Settings)
	}
	if _, err := a.Do("settings", map[string]string{"name": "NAS", "encrypt": "on", "compression": "off", "direct": "off", "updates": "auto"}); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.ReadStorage(a.path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Name != "NAS" || !cfg.Encrypt || cfg.CompressionEnabled() || cfg.Direct.Enabled() || cfg.Updates != "auto" {
		t.Fatalf("saved %+v", cfg)
	}
	if _, err := a.Do("settings", map[string]string{"updates": "sometimes"}); err == nil {
		t.Fatal("accepted an invalid setting")
	}
	if _, err := a.Do("nonsense", nil); err == nil || !strings.Contains(fmt.Sprint(err), "unknown action") {
		t.Fatalf("unknown action: %v", err)
	}
}
