// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package update installs new releases of the agents. A release is a
// manifest listing one binary per role and platform with its size and
// SHA-256, signed with the project's ed25519 release key. Binaries only
// accept manifests signed with the public key built into them, so neither
// the relay that distributes releases nor the network can substitute one.
package update

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"
)

// PublicKey is the base64 ed25519 release key, set at link time with
// -ldflags "-X storage-tunnel/internal/update.PublicKey=...". Without it
// the binary installs no updates.
var PublicKey = ""

// ExitCode is the exit status of an agent that installed an update and
// wants to be started again (the service manager restarts it).
const ExitCode = 75

const (
	ManifestName  = "manifest.json"
	SignatureName = "manifest.sig"
	// MaxManifest and MaxBinary bound what is downloaded.
	MaxManifest = 1 << 20
	MaxBinary   = 512 << 20
)

// File is one binary of a release.
type File struct {
	Role   string `json:"role"` // server, storage or client
	OS     string `json:"os"`
	Arch   string `json:"arch"`
	Name   string `json:"name"` // file name in the release folder
	Size   int64  `json:"size"`
	SHA256 string `json:"sha256"`
}

type Manifest struct {
	Version   string    `json:"version"`
	Published time.Time `json:"published"`
	Notes     string    `json:"notes,omitempty"`
	Files     []File    `json:"files"`
}

// For returns the binary for role on this machine's platform.
func (m *Manifest) For(role string) *File {
	for i, f := range m.Files {
		if f.Role == role && f.OS == runtime.GOOS && f.Arch == runtime.GOARCH {
			return &m.Files[i]
		}
	}
	return nil
}

// ErrNoKey means the binary was built without a release key.
var ErrNoKey = errors.New("this build has no release key; updates are disabled (build with scripts/release.sh)")

func publicKey() (ed25519.PublicKey, error) {
	if PublicKey == "" {
		return nil, ErrNoKey
	}
	k, err := base64.StdEncoding.DecodeString(PublicKey)
	if err != nil || len(k) != ed25519.PublicKeySize {
		return nil, errors.New("invalid built-in release key")
	}
	return k, nil
}

// Verify checks the signature of a manifest and parses it.
func Verify(data, sig []byte) (*Manifest, error) {
	pub, err := publicKey()
	if err != nil {
		return nil, err
	}
	return verifyWith(pub, data, sig)
}

func verifyWith(pub ed25519.PublicKey, data, sig []byte) (*Manifest, error) {
	if !ed25519.Verify(pub, data, sig) {
		return nil, errors.New("release signature does not match the built-in release key")
	}
	var m Manifest
	if err := json.Unmarshal(data, &m); err != nil {
		return nil, fmt.Errorf("release manifest: %w", err)
	}
	for _, f := range m.Files {
		if !ValidName(f.Name) || f.Size <= 0 || f.Size > MaxBinary || len(f.SHA256) != 64 {
			return nil, fmt.Errorf("release manifest: bad entry %q", f.Name)
		}
	}
	return &m, nil
}

// ValidName accepts plain file names (no folders).
func ValidName(n string) bool {
	return n != "" && n != "." && n != ".." && len(n) <= 128 && !strings.ContainsAny(n, `/\:`)
}

// Source provides a release: from the relay or a local folder.
type Source interface {
	// Manifest returns the manifest and its signature.
	Manifest(ctx context.Context) (data, sig []byte, err error)
	// ReadAt returns up to n bytes of a release file from off.
	ReadAt(ctx context.Context, name string, off int64, n int) ([]byte, error)
}

// Check returns the release offered by src and the binary for role, and
// whether it is newer than current.
func Check(ctx context.Context, src Source, role, current string) (*Manifest, *File, bool, error) {
	data, sig, err := src.Manifest(ctx)
	if err != nil {
		return nil, nil, false, err
	}
	m, err := Verify(data, sig)
	if err != nil {
		return nil, nil, false, err
	}
	f := m.For(role)
	if f == nil {
		return m, nil, false, fmt.Errorf("release %s has no %s for %s/%s", m.Version, role, runtime.GOOS, runtime.GOARCH)
	}
	return m, f, Newer(m.Version, current), nil
}

// Install downloads f next to exe, checks its size and SHA-256, and puts
// it in place of exe. The running program keeps working; the new version
// runs from the next start.
func Install(ctx context.Context, src Source, f *File, exe string) error {
	dir := filepath.Dir(exe)
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(exe)+".new-*")
	if err != nil {
		return fmt.Errorf("cannot write next to %s: %w", exe, err)
	}
	defer os.Remove(tmp.Name())
	h := sha256.New()
	w := io.MultiWriter(tmp, h)
	for off := int64(0); off < f.Size; {
		n := int(min(f.Size-off, 1<<20))
		b, err := src.ReadAt(ctx, f.Name, off, n)
		if err != nil {
			tmp.Close()
			return fmt.Errorf("download %s: %w", f.Name, err)
		}
		if len(b) == 0 {
			tmp.Close()
			return fmt.Errorf("download %s: file shorter than the manifest says", f.Name)
		}
		if _, err := w.Write(b); err != nil {
			tmp.Close()
			return err
		}
		off += int64(len(b))
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != f.SHA256 {
		return fmt.Errorf("download %s: checksum mismatch", f.Name)
	}
	mode := os.FileMode(0o755)
	if st, err := os.Stat(exe); err == nil {
		mode = st.Mode().Perm()
	}
	if err := os.Chmod(tmp.Name(), mode); err != nil {
		return err
	}
	return replace(tmp.Name(), exe)
}

// replace puts file at exe. A running program on Windows cannot be
// overwritten but can be renamed, so the old binary moves aside first.
func replace(file, exe string) error {
	if runtime.GOOS != "windows" {
		return os.Rename(file, exe)
	}
	old := exe + ".old"
	os.Remove(old)
	if err := os.Rename(exe, old); err != nil {
		return err
	}
	if err := os.Rename(file, exe); err != nil {
		os.Rename(old, exe)
		return err
	}
	return nil
}

// Cleanup removes the binary an earlier update moved aside (Windows).
func Cleanup(exe string) { os.Remove(exe + ".old") }

// Newer reports whether version a is newer than b. Versions look like
// "v1.2.3", "1.2.3", "1.2.3-rc1" or "1.2.3-4-gabcdef" (git describe); a
// build without a version ("dev") is never replaced automatically.
func Newer(a, b string) bool {
	if b == "dev" || b == "" {
		return false
	}
	pa, ra := parseVersion(a)
	pb, rb := parseVersion(b)
	for i := range pa {
		if pa[i] != pb[i] {
			return pa[i] > pb[i]
		}
	}
	// Same numbers: a release beats a pre-release; otherwise compare the
	// suffixes (commits after a tag count up).
	switch {
	case ra == rb:
		return false
	case ra == "":
		return !isCommitsAfter(rb)
	case rb == "":
		return isCommitsAfter(ra)
	case isCommitsAfter(ra) && isCommitsAfter(rb):
		na, _, _ := strings.Cut(ra, "-g")
		nb, _, _ := strings.Cut(rb, "-g")
		x, _ := strconv.Atoi(na)
		y, _ := strconv.Atoi(nb)
		return x > y
	}
	return ra > rb
}

func parseVersion(v string) ([3]int, string) {
	v = strings.TrimPrefix(strings.TrimSpace(v), "v")
	rest := ""
	if i := strings.IndexByte(v, '-'); i >= 0 {
		v, rest = v[:i], v[i+1:]
	}
	var out [3]int
	for i, p := range strings.SplitN(v, ".", 3) {
		out[i], _ = strconv.Atoi(p)
	}
	if rest == "dirty" {
		rest = ""
	}
	return out, strings.TrimSuffix(rest, "-dirty")
}

// isCommitsAfter recognises git describe's "N-gHASH" suffix.
func isCommitsAfter(s string) bool {
	n, _, ok := strings.Cut(s, "-g")
	_, err := strconv.Atoi(n)
	return ok && err == nil
}

// Dir is a local release folder (as written by scripts/release.sh).
type Dir string

func (d Dir) Manifest(ctx context.Context) ([]byte, []byte, error) {
	data, err := readLimited(filepath.Join(string(d), ManifestName), MaxManifest)
	if err != nil {
		return nil, nil, err
	}
	sig, err := readLimited(filepath.Join(string(d), SignatureName), 1024)
	if err != nil {
		return nil, nil, err
	}
	return data, sig, nil
}

func (d Dir) ReadAt(ctx context.Context, name string, off int64, n int) ([]byte, error) {
	if !ValidName(name) {
		return nil, fmt.Errorf("bad release file name %q", name)
	}
	f, err := os.Open(filepath.Join(string(d), name))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b := make([]byte, n)
	got, err := f.ReadAt(b, off)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return b[:got], nil
}

func readLimited(p string, max int64) ([]byte, error) {
	f, err := os.Open(p)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, max+1))
	if err != nil {
		return nil, err
	}
	if int64(len(b)) > max {
		return nil, fmt.Errorf("%s is too large", p)
	}
	return b, nil
}
