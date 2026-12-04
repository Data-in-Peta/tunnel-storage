// Organization: Data in Peta
// Author: Arpana Shrivastva

// Command release creates the release signing key and signs release
// manifests. Used by scripts/release.sh:
//
//	go run ./tools/release keygen [-key FILE] [-pub packaging/release.pub]
//	go run ./tools/release sign -key FILE -version V -notes TEXT <release folder>
package main

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"time"

	"storage-tunnel/internal/update"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: release keygen|sign [flags]")
		os.Exit(2)
	}
	var err error
	switch os.Args[1] {
	case "keygen":
		err = keygen(os.Args[2:])
	case "sign":
		err = sign(os.Args[2:])
	default:
		err = fmt.Errorf("unknown command %q", os.Args[1])
	}
	if err != nil {
		fmt.Fprintln(os.Stderr, "release:", err)
		os.Exit(1)
	}
}

func defaultKey() string {
	dir, _ := os.UserConfigDir()
	return filepath.Join(dir, "storage-tunnel", "release.key")
}

func keygen(args []string) error {
	fs := flag.NewFlagSet("keygen", flag.ExitOnError)
	keyPath := fs.String("key", defaultKey(), "private key file to create (keep it off the servers)")
	pubPath := fs.String("pub", "packaging/release.pub", "public key file built into the binaries")
	fs.Parse(args)
	if _, err := os.Stat(*keyPath); err == nil {
		return fmt.Errorf("%s exists; refusing to replace a release key (agents trust only its public key)", *keyPath)
	}
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(*keyPath), 0o700); err != nil {
		return err
	}
	if err := os.WriteFile(*keyPath, []byte(base64.StdEncoding.EncodeToString(priv.Seed())+"\n"), 0o600); err != nil {
		return err
	}
	if err := os.WriteFile(*pubPath, []byte(base64.StdEncoding.EncodeToString(pub)+"\n"), 0o644); err != nil {
		return err
	}
	fmt.Printf("Private key: %s (back it up; whoever has it can publish updates)\nPublic key:  %s\n", *keyPath, *pubPath)
	return nil
}

func loadKey(p string) (ed25519.PrivateKey, error) {
	b, err := os.ReadFile(p)
	if err != nil {
		return nil, fmt.Errorf("release key: %w (create one with: go run ./tools/release keygen)", err)
	}
	seed, err := base64.StdEncoding.DecodeString(strings.TrimSpace(string(b)))
	if err != nil || len(seed) != ed25519.SeedSize {
		return nil, errors.New("release key: not a base64 ed25519 seed")
	}
	return ed25519.NewKeyFromSeed(seed), nil
}

// binaryName matches <role>-<os>-<arch>[.exe] in a release folder.
var binaryName = regexp.MustCompile(`^(server|storage|client)-(linux|windows|darwin)-(amd64|arm64)(\.exe)?$`)

func sign(args []string) error {
	fs := flag.NewFlagSet("sign", flag.ExitOnError)
	keyPath := fs.String("key", defaultKey(), "private release key")
	version := fs.String("version", "", "release version (required)")
	notes := fs.String("notes", "", "one line shown by the update command")
	fs.Parse(args)
	if fs.NArg() != 1 || *version == "" {
		return errors.New("usage: release sign -version V [-key FILE] [-notes TEXT] <release folder>")
	}
	dir := fs.Arg(0)
	priv, err := loadKey(*keyPath)
	if err != nil {
		return err
	}
	ents, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	m := update.Manifest{Version: *version, Published: time.Now().UTC().Truncate(time.Second), Notes: *notes}
	for _, e := range ents {
		g := binaryName.FindStringSubmatch(e.Name())
		if g == nil {
			continue
		}
		size, sum, err := hashFile(filepath.Join(dir, e.Name()))
		if err != nil {
			return err
		}
		m.Files = append(m.Files, update.File{Role: g[1], OS: g[2], Arch: g[3], Name: e.Name(), Size: size, SHA256: sum})
	}
	if len(m.Files) == 0 {
		return fmt.Errorf("no binaries named <role>-<os>-<arch> in %s", dir)
	}
	sort.Slice(m.Files, func(i, j int) bool { return m.Files[i].Name < m.Files[j].Name })
	data, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, update.ManifestName), data, 0o644); err != nil {
		return err
	}
	if err := os.WriteFile(filepath.Join(dir, update.SignatureName), ed25519.Sign(priv, data), 0o644); err != nil {
		return err
	}
	fmt.Printf("Signed %s: %d binaries\n", *version, len(m.Files))
	return nil
}

func hashFile(p string) (int64, string, error) {
	f, err := os.Open(p)
	if err != nil {
		return 0, "", err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	return n, hex.EncodeToString(h.Sum(nil)), err
}
