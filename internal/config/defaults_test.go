// Organization: Data in Peta
// Author: Arpana Shrivastva

package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestDefaultConfigsAreCreatedAndLoad(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "etc", "storage-tunnel")

	srv := filepath.Join(dir, "server.yaml")
	if created, err := EnsureServer(srv); err != nil || !created {
		t.Fatalf("EnsureServer: %v created=%v", err, created)
	}
	s, err := LoadServer(srv)
	if err != nil {
		t.Fatalf("default server config does not load: %v", err)
	}
	if s.TLS.CertFile != filepath.Join(dir, "server.crt") || s.Listen != ":7443" {
		t.Fatalf("server defaults: %+v", s)
	}

	st := filepath.Join(dir, "storage.yaml")
	if created, err := EnsureStorage(st); err != nil || !created {
		t.Fatalf("EnsureStorage: %v created=%v", err, created)
	}
	sc, err := ReadStorage(st)
	if err != nil {
		t.Fatalf("default storage config does not parse: %v", err)
	}
	if sc.KeyFile != filepath.Join(dir, "storage.key") || sc.Server.Address != "" {
		t.Fatalf("storage defaults: %+v", sc)
	}
	// Loading reports the one thing left to fill in.
	if _, err := LoadStorage(st); err == nil || !strings.Contains(err.Error(), "server.address") {
		t.Fatalf("expected server.address error, got %v", err)
	}

	cl := filepath.Join(dir, "client.yaml")
	if created, err := EnsureClient(cl); err != nil || !created {
		t.Fatalf("EnsureClient: %v created=%v", err, created)
	}
	cc, err := ReadClient(cl)
	if err != nil {
		t.Fatalf("default client config does not parse: %v", err)
	}
	if cc.DataDir != DefaultQueueDir() || cc.Transfer.Workers != 8 || !cc.AutoAcceptEnabled() {
		t.Fatalf("client defaults: %+v", cc)
	}

	// Existing files are never overwritten.
	os.WriteFile(cl, []byte("name: mine\n"), 0o600)
	if created, _ := EnsureClient(cl); created {
		t.Fatal("existing config was replaced")
	}
	if b, _ := os.ReadFile(cl); string(b) != "name: mine\n" {
		t.Fatalf("existing config changed: %q", b)
	}
}

func TestExamplesAreValid(t *testing.T) {
	if _, err := LoadServer("../../configs/server.example.yaml"); err != nil {
		t.Error(err)
	}
	if _, err := LoadStorage("../../configs/storage.example.yaml"); err != nil {
		t.Error(err)
	}
	if _, err := LoadClient("../../configs/client.example.yaml"); err != nil {
		t.Error(err)
	}
}
