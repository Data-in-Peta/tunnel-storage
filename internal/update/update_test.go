// Organization: Data in Peta
// Author: Arpana Shrivastva

package update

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
)

func TestNewer(t *testing.T) {
	for _, c := range []struct {
		a, b string
		want bool
	}{
		{"1.2.4", "1.2.3", true},
		{"v1.10.0", "1.9.9", true},
		{"1.2.3", "1.2.3", false},
		{"1.2.2", "1.2.3", false},
		{"1.2.3", "1.2.3-rc1", true},
		{"1.2.3-rc1", "1.2.3", false},
		{"1.2.3", "1.2.3-dev", true},
		{"1.2.3", "1.2.3-4-gabcdef", false},
		{"1.2.3-4-gabcdef", "1.2.3", true},
		{"1.2.3-10-gaaa", "1.2.3-9-gbbb", true},
		{"2.0.0", "dev", false},
		{"1.2.3", "1.2.3-dirty", false},
	} {
		if got := Newer(c.a, c.b); got != c.want {
			t.Errorf("Newer(%q, %q) = %v", c.a, c.b, got)
		}
	}
}

// release writes a signed release with one binary for this platform.
func release(t *testing.T, priv ed25519.PrivateKey, version string, bin []byte) string {
	t.Helper()
	dir := t.TempDir()
	name := "client-" + runtime.GOOS + "-" + runtime.GOARCH
	os.WriteFile(filepath.Join(dir, name), bin, 0o644)
	sum := sha256.Sum256(bin)
	m := Manifest{Version: version, Files: []File{{Role: "client", OS: runtime.GOOS, Arch: runtime.GOARCH,
		Name: name, Size: int64(len(bin)), SHA256: hex.EncodeToString(sum[:])}}}
	data, _ := json.Marshal(m)
	os.WriteFile(filepath.Join(dir, ManifestName), data, 0o644)
	os.WriteFile(filepath.Join(dir, SignatureName), ed25519.Sign(priv, data), 0o644)
	return dir
}

func withKey(t *testing.T) ed25519.PrivateKey {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	old := PublicKey
	PublicKey = base64.StdEncoding.EncodeToString(pub)
	t.Cleanup(func() { PublicKey = old })
	return priv
}

func TestCheckAndInstall(t *testing.T) {
	priv := withKey(t)
	bin := []byte("new binary " + t.Name())
	dir := release(t, priv, "1.1.0", bin)
	ctx := context.Background()

	m, f, newer, err := Check(ctx, Dir(dir), "client", "1.0.0")
	if err != nil || !newer || m.Version != "1.1.0" || f == nil {
		t.Fatalf("check: %v %v %+v", err, newer, m)
	}
	if _, _, newer, _ := Check(ctx, Dir(dir), "client", "1.1.0"); newer {
		t.Fatal("same version reported newer")
	}
	exe := filepath.Join(t.TempDir(), "client")
	os.WriteFile(exe, []byte("old"), 0o755)
	if err := Install(ctx, Dir(dir), f, exe); err != nil {
		t.Fatal(err)
	}
	if got, _ := os.ReadFile(exe); string(got) != string(bin) {
		t.Fatalf("installed %q", got)
	}
	Cleanup(exe)
	if ents, _ := os.ReadDir(filepath.Dir(exe)); len(ents) != 1 {
		t.Fatalf("leftovers next to the binary: %v", ents)
	}

	// A binary changed after signing is refused and the old one stays.
	os.WriteFile(filepath.Join(dir, f.Name), []byte("evil binary "+t.Name()), 0o644)
	os.WriteFile(exe, []byte("old"), 0o755)
	if err := Install(ctx, Dir(dir), f, exe); err == nil {
		t.Fatal("tampered binary installed")
	}
	if got, _ := os.ReadFile(exe); string(got) != "old" {
		t.Fatalf("binary replaced after a failed install: %q", got)
	}
}

func TestSignatureRequired(t *testing.T) {
	priv := withKey(t)
	dir := release(t, priv, "1.1.0", []byte("x"))
	ctx := context.Background()

	data, _ := os.ReadFile(filepath.Join(dir, ManifestName))
	os.WriteFile(filepath.Join(dir, ManifestName), append(data, ' '), 0o644)
	if _, _, _, err := Check(ctx, Dir(dir), "client", "1.0.0"); err == nil {
		t.Fatal("modified manifest accepted")
	}

	_, other, _ := ed25519.GenerateKey(rand.Reader)
	dir2 := release(t, other, "9.0.0", []byte("x"))
	if _, _, _, err := Check(ctx, Dir(dir2), "client", "1.0.0"); err == nil {
		t.Fatal("manifest signed with another key accepted")
	}

	PublicKey = ""
	if _, _, _, err := Check(ctx, Dir(dir2), "client", "1.0.0"); err != ErrNoKey {
		t.Fatalf("build without a key: %v", err)
	}
}

func TestBadNamesRejected(t *testing.T) {
	for _, n := range []string{"", ".", "..", "../x", `a\b`, "c:x", "a/b"} {
		if ValidName(n) {
			t.Errorf("%q accepted", n)
		}
	}
	if _, err := Dir(t.TempDir()).ReadAt(context.Background(), "../../etc/passwd", 0, 10); err == nil {
		t.Fatal("path outside the release folder read")
	}
}
