// Organization: Data in Peta
// Author: Arpana Shrivastva

package integration

import (
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"

	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/update"
)

func TestUpdateThroughRelay(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	old := update.PublicKey
	update.PublicKey = base64.StdEncoding.EncodeToString(pub)
	t.Cleanup(func() { update.PublicKey = old })

	e := startRelay(t)
	dir := t.TempDir()
	e.cfg.UpdatesDir = dir
	cli := connect(t, relaxed(e.options(t, protocol.RoleClient, "pc", newIdentity(t))))
	if cli == nil {
		t.Fatal("client did not connect")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	src := update.Relay{O: cli.Relay()}

	if _, _, _, err := update.Check(ctx, src, "client", "1.0.0"); protocol.CodeOf(err) != protocol.CodeNotExist {
		t.Fatalf("no release published: %v", err)
	}

	bin := make([]byte, 3<<20+17) // several 1 MiB pieces
	rand.Read(bin)
	name := "client-" + runtime.GOOS + "-" + runtime.GOARCH
	os.WriteFile(filepath.Join(dir, name), bin, 0o644)
	sum := sha256.Sum256(bin)
	data, _ := json.Marshal(update.Manifest{Version: "1.1.0", Files: []update.File{{Role: "client", OS: runtime.GOOS,
		Arch: runtime.GOARCH, Name: name, Size: int64(len(bin)), SHA256: hex.EncodeToString(sum[:])}}})
	os.WriteFile(filepath.Join(dir, update.ManifestName), data, 0o644)
	os.WriteFile(filepath.Join(dir, update.SignatureName), ed25519.Sign(priv, data), 0o644)
	os.WriteFile(filepath.Join(dir, "secret.txt"), []byte("not for agents"), 0o600)

	_, f, newer, err := update.Check(ctx, src, "client", "1.0.0")
	if err != nil || !newer {
		t.Fatalf("check: %v %v", newer, err)
	}
	exe := filepath.Join(t.TempDir(), "client")
	os.WriteFile(exe, []byte("old"), 0o755)
	if err := update.Install(ctx, src, f, exe); err != nil {
		t.Fatal(err)
	}
	got, _ := os.ReadFile(exe)
	if len(got) != len(bin) || sha256.Sum256(got) != sum {
		t.Fatal("installed binary differs")
	}

	// Only plain names are served; the relay offers no paths outside it.
	if _, err := src.ReadAt(ctx, "../server.yaml", 0, 100); err == nil {
		t.Fatal("relay served a path outside the updates folder")
	}
}
