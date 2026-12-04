// Organization: Data in Peta
// Author: Arpana Shrivastva

package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"time"

	"storage-tunnel/internal/cli"
	"storage-tunnel/internal/config"
	"storage-tunnel/internal/update"
)

// publish offers a release folder (from scripts/release.sh) to agents.
func publish(args []string) error {
	fs, path := cli.Flags(prog, "publish", "server")
	pos := cli.Parse(fs, args)
	if len(pos) != 1 {
		return errors.New("usage: server publish <release folder>")
	}
	cfg, err := config.LoadServer(*path)
	if err != nil {
		return err
	}
	src := update.Dir(pos[0])
	data, sig, err := src.Manifest(context.Background())
	if err != nil {
		return fmt.Errorf("%s is not a release folder: %w", pos[0], err)
	}
	m, err := update.Verify(data, sig)
	if err != nil {
		return err
	}
	for _, f := range m.Files {
		if err := checkFile(filepath.Join(pos[0], f.Name), f); err != nil {
			return err
		}
	}
	dst := cfg.UpdatesDir
	if err := os.MkdirAll(dst, 0o755); err != nil {
		return err
	}
	// Binaries first, the manifest last: agents never see a manifest whose
	// files are missing.
	keep := map[string]bool{update.ManifestName: true, update.SignatureName: true}
	for _, f := range m.Files {
		if err := copyFile(filepath.Join(pos[0], f.Name), filepath.Join(dst, f.Name), 0o644); err != nil {
			return err
		}
		keep[f.Name] = true
	}
	if err := copyFile(filepath.Join(pos[0], update.SignatureName), filepath.Join(dst, update.SignatureName+".new"), 0o644); err != nil {
		return err
	}
	if err := copyFile(filepath.Join(pos[0], update.ManifestName), filepath.Join(dst, update.ManifestName+".new"), 0o644); err != nil {
		return err
	}
	// The pair is replaced one after the other; an agent reading in
	// between gets a signature error and simply tries again later.
	if err := os.Rename(filepath.Join(dst, update.SignatureName+".new"), filepath.Join(dst, update.SignatureName)); err != nil {
		return err
	}
	if err := os.Rename(filepath.Join(dst, update.ManifestName+".new"), filepath.Join(dst, update.ManifestName)); err != nil {
		return err
	}
	ents, _ := os.ReadDir(dst)
	for _, e := range ents {
		if !keep[e.Name()] {
			os.Remove(filepath.Join(dst, e.Name()))
		}
	}
	fmt.Printf("Published %s (%d files) in %s.\n", m.Version, len(m.Files), dst)
	fmt.Println("Agents with \"updates: auto\" install it within a few hours; others with: client update / storage update")
	fmt.Printf("This server: %s update\n", prog)
	return nil
}

// updateCmd installs the published release on this server.
func updateCmd(args []string) error {
	fs, path := cli.Flags(prog, "update", "server")
	check, force := cli.UpdateFlags(fs)
	fs.Parse(args)
	cfg, err := config.LoadServer(*path)
	if err != nil {
		return err
	}
	ctx, stop := cli.SignalContext()
	defer stop()
	return cli.Update(ctx, prog, update.Dir(cfg.UpdatesDir), *check, *force)
}

func checkFile(p string, f update.File) error {
	fh, err := os.Open(p)
	if err != nil {
		return err
	}
	defer fh.Close()
	h := sha256.New()
	n, err := io.Copy(h, fh)
	if err != nil {
		return err
	}
	if n != f.Size || hex.EncodeToString(h.Sum(nil)) != f.SHA256 {
		return fmt.Errorf("%s does not match the manifest", p)
	}
	return nil
}

func copyFile(from, to string, mode os.FileMode) error {
	in, err := os.Open(from)
	if err != nil {
		return err
	}
	defer in.Close()
	tmp := to + ".tmp-" + fmt.Sprint(time.Now().UnixNano())
	out, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
	if err != nil {
		return err
	}
	if _, err := io.Copy(out, in); err != nil {
		out.Close()
		os.Remove(tmp)
		return err
	}
	if err := out.Close(); err != nil {
		os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, to)
}
