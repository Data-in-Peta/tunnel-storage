// Organization: Data in Peta
// Author: Arpana Shrivastva

package main

import (
	"encoding/json"
	"path/filepath"
	"runtime"
	"testing"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/identity"
)

func testClientApp(t *testing.T) *clientApp {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "client.yaml")
	if _, err := config.EnsureClient(path); err != nil {
		t.Fatal(err)
	}
	cfg, err := config.ReadClient(path)
	if err != nil {
		t.Fatal(err)
	}
	st, _, _ := identity.LoadOrCreate(filepath.Join(dir, "s.key"))
	t1, t2 := "/mnt/raw", "/mnt/meta"
	if runtime.GOOS == "windows" {
		t1, t2 = "R:", "S:"
	}
	cfg.KeyFile = filepath.Join(dir, "client.key")
	cfg.Server.Address = "127.0.0.1:7443"
	cfg.Storages = []config.ClientStorage{{ID: st.ID(), Name: "Storage1", Mounts: []config.Mount{
		{Share: "raw", Target: t1, VolumeName: "RAW"},
		{Share: "meta", Target: t2, VolumeName: "RAW Metadata", ReadOnly: true},
	}}}
	if err := config.Save(path, cfg); err != nil {
		t.Fatal(err)
	}
	return &clientApp{path: path, run: func(...string) (string, error) { return "", nil }}
}

func TestClientGUIEditsDrives(t *testing.T) {
	a := testClientApp(t)
	raw, err := a.State()
	if err != nil {
		t.Fatal(err)
	}
	var s struct {
		ID       string
		Settings map[string]string
		Storages []guiStorage
	}
	b, _ := json.Marshal(raw)
	json.Unmarshal(b, &s)
	if s.ID == "" || len(s.Storages) != 1 || len(s.Storages[0].Mounts) != 2 || s.Settings["compression"] != "auto" || s.Settings["direct"] != "on" {
		t.Fatalf("state %+v", s)
	}
	id := s.Storages[0].ID
	target := "/mnt/raw2"
	if runtime.GOOS == "windows" {
		target = "t"
	}
	if _, err := a.Do("mount", map[string]string{"storage": id, "share": "raw", "target": target, "disabled": "false"}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Do("mount", map[string]string{"storage": id, "share": "meta", "target": s.Storages[0].Mounts[1].Target, "disabled": "true"}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Do("mount", map[string]string{"storage": id, "share": "raw", "target": s.Storages[0].Mounts[1].Target}); err == nil {
		t.Fatal("two folders on one target")
	}
	if _, err := a.Do("rename", map[string]string{"storage": id, "name": "NAS"}); err != nil {
		t.Fatal(err)
	}
	cfg, _ := config.ReadClient(a.path)
	st := cfg.Storage(id)
	if st.Name != "NAS" || !st.Mounts[1].Disabled || st.Mounts[0].Disabled {
		t.Fatalf("saved %+v", st)
	}
	if want := map[bool]string{true: "T:", false: "/mnt/raw2"}[runtime.GOOS == "windows"]; st.Mounts[0].Target != want {
		t.Fatalf("target %q", st.Mounts[0].Target)
	}
	if _, err := a.Do("settings", map[string]string{"compression": "off", "direct": "off", "workers": "8", "autoAccept": "off"}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Do("settings", map[string]string{"workers": "many"}); err == nil {
		t.Fatal("accepted workers=many")
	}
	cfg, _ = config.ReadClient(a.path)
	if cfg.Transfer.Compression != "off" || cfg.DirectEnabled() || cfg.Transfer.Workers != 8 || cfg.AutoAcceptEnabled() {
		t.Fatalf("settings %+v", cfg)
	}
	if _, err := a.Do("forget", map[string]string{"storage": id}); err != nil {
		t.Fatal(err)
	}
	if cfg, _ = config.ReadClient(a.path); len(cfg.Storages) != 0 {
		t.Fatalf("storage not removed: %+v", cfg.Storages)
	}
}

func TestNeedsReconnect(t *testing.T) {
	a := testClientApp(t)
	cur, err := config.LoadClient(a.path)
	if err != nil {
		t.Fatal(err)
	}
	next, _ := config.LoadClient(a.path)
	if needsReconnect(cur, next) {
		t.Fatal("same config needs a reconnect")
	}
	next.Storages[0].Mounts[0].Disabled = true
	off := false
	next.AutoAccept = &off
	if needsReconnect(cur, next) {
		t.Fatal("drive changes need a reconnect")
	}
	next.Transfer.Compression = "on"
	if !needsReconnect(cur, next) {
		t.Fatal("transfer change applied without reconnect")
	}
}
