// Organization: Data in Peta
// Author: Arpana Shrivastva

package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"errors"
	"flag"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path"
	"path/filepath"
	"time"

	"storage-tunnel/internal/protocol"
)

// bench measures transfer speed to a share with a large file and many small
// files, verifying every byte. It cleans up after itself on both sides.
func bench(args []string) error {
	var sizeMiB, files, smallKiB int
	var verbose bool
	return oneShotWith("bench", args, func(fs *flag.FlagSet) {
		fs.IntVar(&sizeMiB, "size", 64, "large file size in MiB (0 to skip)")
		fs.IntVar(&files, "files", 100, "number of small files (0 to skip)")
		fs.IntVar(&smallKiB, "small-size", 64, "small file size in KiB")
		fs.BoolVar(&verbose, "v", false, "print transfer window statistics every second")
	}, func(ctx context.Context, s *session, _ []string) error {
		if err := s.requireOnline(); err != nil {
			return err
		}
		if verbose {
			go func() {
				t := time.NewTicker(time.Second)
				defer t.Stop()
				var last uint64
				for {
					select {
					case <-ctx.Done():
						return
					case <-t.C:
					}
					st := s.pool.Stats()
					cur := st.BytesIn + st.BytesOut
					fmt.Fprintf(os.Stderr, "  [window %d x %s, in flight %d, %s/s]\n",
						st.Window, human(uint64(st.Chunk)), st.InFlight, human(cur-last))
					last = cur
				}
			}()
		}
		local, err := os.MkdirTemp("", "storage-tunnel-bench-")
		if err != nil {
			return err
		}
		defer os.RemoveAll(local)
		remote := fmt.Sprintf("/.storage-tunnel-bench-%08x", rand.Uint32())
		if err := s.pool.MkdirAll(ctx, s.share, remote); err != nil {
			return err
		}
		defer removeRemoteTree(s, remote)

		// The first request opens the worker streams and, when enabled, runs
		// the end-to-end handshakes; keep that out of the measurements.
		if _, err := s.pool.Do(ctx, &protocol.Stat{Export: s.share, Path: remote}); err != nil {
			return err
		}
		fmt.Printf("Storage:     %s, share %s\n", s.storage.Name, s.share)
		fmt.Printf("Encryption:  %s\n", s.conn.Security(s.storage.ID))
		fmt.Printf("Parallelism: %d workers over %d connection(s) to the server\n\n", s.pool.Workers(), s.conn.Lanes())
		fmt.Printf("%-22s %14s %10s %12s %10s\n", "TEST", "DATA", "TIME", "SPEED", "")

		if sizeMiB > 0 {
			if err := benchLarge(ctx, s, local, remote, int64(sizeMiB)<<20); err != nil {
				return err
			}
		}
		if files > 0 {
			if err := benchSmall(ctx, s, local, remote, files, smallKiB<<10); err != nil {
				return err
			}
		}
		return nil
	})
}

func benchLarge(ctx context.Context, s *session, local, remote string, size int64) error {
	src := filepath.Join(local, "large.bin")
	want, err := writeRandom(src, size)
	if err != nil {
		return err
	}
	rp := path.Join(remote, "large.bin")
	start := time.Now()
	if _, err := s.pool.Upload(ctx, s.share, src, rp); err != nil {
		return fmt.Errorf("upload: %w", err)
	}
	printRate("large file upload", human(uint64(size)), size, time.Since(start), "")

	dst := filepath.Join(local, "large.down")
	start = time.Now()
	if _, err := s.pool.Download(ctx, s.share, rp, dst); err != nil {
		return fmt.Errorf("download: %w", err)
	}
	took := time.Since(start)
	got, err := hashFile(dst)
	if err != nil {
		return err
	}
	if !bytes.Equal(got, want) {
		return errors.New("downloaded data differs from what was uploaded")
	}
	printRate("large file download", human(uint64(size)), size, took, "verified")
	return nil
}

func benchSmall(ctx context.Context, s *session, local, remote string, n, size int) error {
	src := filepath.Join(local, "small")
	if err := os.Mkdir(src, 0o755); err != nil {
		return err
	}
	sums := map[string][]byte{}
	for i := range n {
		name := fmt.Sprintf("f%05d.bin", i)
		sum, err := writeRandom(filepath.Join(src, name), int64(size))
		if err != nil {
			return err
		}
		sums[name] = sum
	}
	total := int64(n) * int64(size)
	label := fmt.Sprintf("%d x %s", n, human(uint64(size)))
	rp := path.Join(remote, "small")

	start := time.Now()
	if _, err := s.pool.UploadTree(ctx, s.share, src, rp); err != nil {
		return fmt.Errorf("upload: %w", err)
	}
	took := time.Since(start)
	printRate("small files upload", label, total, took, fmt.Sprintf("%.0f files/s", float64(n)/took.Seconds()))

	dst := filepath.Join(local, "small.down")
	start = time.Now()
	if _, err := s.pool.DownloadTree(ctx, s.share, rp, dst); err != nil {
		return fmt.Errorf("download: %w", err)
	}
	took = time.Since(start)
	for name, want := range sums {
		got, err := hashFile(filepath.Join(dst, name))
		if err != nil {
			return err
		}
		if !bytes.Equal(got, want) {
			return fmt.Errorf("downloaded %s differs from what was uploaded", name)
		}
	}
	printRate("small files download", label, total, took, fmt.Sprintf("%.0f files/s", float64(n)/took.Seconds()))
	return nil
}

func printRate(test, data string, n int64, d time.Duration, note string) {
	mib := float64(n) / float64(1<<20) / max(d.Seconds(), 0.001)
	fmt.Printf("%-22s %14s %10s %8.2f MiB/s %6.1f Mbit/s  %s\n",
		test, data, d.Round(10*time.Millisecond), mib, mib*8*1.048576, note)
}

// writeRandom writes size pseudo-random (incompressible) bytes and returns
// their SHA-256.
func writeRandom(name string, size int64) ([]byte, error) {
	f, err := os.Create(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var seed [32]byte
	for i := range seed {
		seed[i] = byte(rand.Uint32())
	}
	h := sha256.New()
	if _, err := io.CopyN(io.MultiWriter(f, h), rand.NewChaCha8(seed), size); err != nil {
		return nil, err
	}
	return h.Sum(nil), f.Close()
}

func hashFile(name string) ([]byte, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return nil, err
	}
	return h.Sum(nil), nil
}

// removeRemoteTree deletes the benchmark folder even after Ctrl+C.
func removeRemoteTree(s *session, dir string) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var walk func(dir string)
	walk = func(dir string) {
		entries, _ := s.pool.ListDir(ctx, s.share, dir)
		for _, e := range entries {
			p := path.Join(dir, e.Name)
			if os.FileMode(e.Attr.Mode).IsDir() {
				walk(p)
			} else {
				s.pool.Do(ctx, &protocol.Remove{Export: s.share, Path: p})
			}
		}
		s.pool.Do(ctx, &protocol.Rmdir{Export: s.share, Path: dir})
	}
	walk(dir)
}
