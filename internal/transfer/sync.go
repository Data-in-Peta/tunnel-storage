// Organization: Data in Peta
// Author: Arpana Shrivastva

package transfer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"math/rand/v2"
	"path"
	"sync"
	"sync/atomic"
	"time"

	"storage-tunnel/internal/protocol"
)

// CopyFile copies src:srcExport/p to dst:dstExport/p without a local copy:
// chunks read from the source are written straight to the destination,
// under a temporary name renamed at the end. The modification time and
// permissions are kept. attr is the source file's attributes.
func CopyFile(ctx context.Context, src *Pool, srcExport string, dst *Pool, dstExport, p string, attr protocol.Attr) (int64, error) {
	mode := fs.FileMode(attr.Mode).Perm()
	if attr.Size <= uint64(src.chunk) && attr.Size <= uint64(dst.chunk) {
		resp, err := src.Do(ctx, &protocol.GetFile{Export: srcExport, Path: p, MaxSize: uint32(src.chunk)})
		if err == nil {
			g, err := expect[*protocol.GetFileResp](resp)
			if err != nil {
				return 0, err
			}
			if g.Complete {
				src.bytesIn.Add(uint64(len(g.Data)))
				if _, err := dst.Do(ctx, &protocol.PutFile{Export: dstExport, Path: p,
					Mode: uint32(fs.FileMode(g.Attr.Mode).Perm()), MTime: g.Attr.MTime, Data: g.Data}); err != nil {
					return 0, err
				}
				dst.bytesOut.Add(uint64(len(g.Data)))
				return int64(len(g.Data)), nil
			}
		} else if protocol.CodeOf(err) != protocol.CodeUnsupported {
			return 0, err
		}
	}

	in, err := src.open(ctx, srcExport, p, protocol.OpenRead, 0)
	if err != nil {
		return 0, err
	}
	defer src.closeHandle(ctx, in.Handle)
	size := int64(in.Attr.Size)

	tmp := path.Join(path.Dir(p), fmt.Sprintf(".%s.st-%08x.tmp", path.Base(p), rand.Uint32()))
	out, err := dst.open(ctx, dstExport, tmp, protocol.OpenWrite|protocol.OpenCreate|protocol.OpenExclusive, uint32(mode))
	if err != nil {
		return 0, err
	}
	closed, renamed := false, false
	defer func() {
		if !closed {
			dst.closeHandle(ctx, out.Handle)
		}
		if !renamed {
			cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
			defer cancel()
			dst.Do(cctx, &protocol.Remove{Export: dstExport, Path: tmp})
		}
	}()
	var written atomic.Int64
	err = src.bulk(ctx, 0, size, func(ctx context.Context, s span) error {
		resp, err := src.Do(ctx, &protocol.Read{Handle: in.Handle, Offset: s.off, Size: uint32(s.len)})
		if err != nil {
			return err
		}
		r, err := expect[*protocol.ReadResp](resp)
		if err != nil {
			return err
		}
		if len(r.Data) != s.len {
			return fmt.Errorf("%s changed during the copy: %w", p, io.ErrUnexpectedEOF)
		}
		src.bytesIn.Add(uint64(len(r.Data)))
		return dst.writeChunk(ctx, out.Handle, s.off, r.Data, &written)
	})
	if err != nil {
		return written.Load(), err
	}
	closed = true
	if err := dst.closeHandle(ctx, out.Handle); err != nil {
		return written.Load(), err
	}
	if _, err := dst.Do(ctx, &protocol.SetAttr{Export: dstExport, Path: tmp, Valid: protocol.SetMTime, MTime: in.Attr.MTime}); err != nil {
		return written.Load(), err
	}
	if _, err := dst.Do(ctx, &protocol.Rename{Export: dstExport, OldPath: tmp, NewPath: p, Replace: true}); err != nil {
		return written.Load(), err
	}
	renamed = true
	return written.Load(), nil
}

// SyncStats counts what a tree sync found and did.
type SyncStats struct {
	Dirs, Files     int64 // checked on the source
	MissingDirs     int64 // folders the destination lacked
	Missing, Differ int64 // files the destination lacked or had different
	Copied, Bytes   int64 // files (and their bytes) copied
	Failed          int64
	LastErr         error
}

// SyncTree makes sure everything under p on src exists on dst with the
// same size and modification time; nothing is ever deleted on dst. With
// fix false it only counts. Files are compared with Stat on dst, which
// replica folders allow.
func SyncTree(ctx context.Context, src *Pool, srcExport string, dst *Pool, dstExport, p string, fix bool) (*SyncStats, error) {
	st := &SyncStats{}
	p = path.Clean("/" + p)
	resp, err := src.Do(ctx, &protocol.Stat{Export: srcExport, Path: p})
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return st, nil // gone since; nothing to catch up
		}
		return st, err
	}
	sr, err := expect[*protocol.StatResp](resp)
	if err != nil {
		return st, err
	}
	var files []protocol.DirEntry
	var paths []string
	var walk func(dir string) error
	walk = func(dir string) error {
		st.Dirs++
		if dir != "/" {
			missing, err := statMissing(ctx, dst, dstExport, dir)
			if err != nil {
				return err
			}
			if missing {
				st.MissingDirs++
				if fix {
					if err := dst.MkdirAll(ctx, dstExport, dir); err != nil {
						return err
					}
				}
			}
		}
		entries, err := src.ListDir(ctx, srcExport, dir)
		if err != nil {
			return err
		}
		for _, e := range entries {
			if e.Name == "" || e.Name == "." || e.Name == ".." || path.Base(e.Name) != e.Name || tempName.MatchString(e.Name) {
				continue
			}
			child := path.Join(dir, e.Name)
			mode := fs.FileMode(e.Attr.Mode)
			switch {
			case mode.IsDir():
				if err := walk(child); err != nil {
					return err
				}
			case mode.IsRegular():
				files = append(files, e)
				paths = append(paths, child)
			}
		}
		return nil
	}
	if fs.FileMode(sr.Attr.Mode).IsDir() {
		if err := walk(p); err != nil {
			return st, err
		}
	} else if fs.FileMode(sr.Attr.Mode).IsRegular() {
		if dir := path.Dir(p); dir != "/" && fix {
			if err := dst.MkdirAll(ctx, dstExport, dir); err != nil {
				return st, err
			}
		}
		files = append(files, protocol.DirEntry{Name: path.Base(p), Attr: sr.Attr})
		paths = append(paths, p)
	}

	st.Files = int64(len(files))
	var missing, differ, copied, nbytes, failed atomic.Int64
	var errMu sync.Mutex
	err = forEach(ctx, len(files), src.workers, func(ctx context.Context, i int) error {
		a := files[i].Attr
		resp, err := dst.Do(ctx, &protocol.Stat{Export: dstExport, Path: paths[i]})
		switch {
		case errors.Is(err, fs.ErrNotExist):
			missing.Add(1)
		case err != nil:
			return err
		default:
			d, err := expect[*protocol.StatResp](resp)
			if err != nil {
				return err
			}
			if d.Attr.Size == a.Size && d.Attr.MTime == a.MTime {
				return nil
			}
			differ.Add(1)
		}
		if !fix {
			return nil
		}
		n, err := CopyFile(ctx, src, srcExport, dst, dstExport, paths[i], a)
		if err != nil {
			if errors.Is(err, fs.ErrNotExist) {
				return nil // deleted on the source meanwhile
			}
			var re *protocol.RemoteError
			if errors.As(err, &re) {
				// Refused for this file only (e.g. permissions); go on.
				failed.Add(1)
				errMu.Lock()
				st.LastErr = fmt.Errorf("%s: %w", paths[i], err)
				errMu.Unlock()
				return nil
			}
			return err
		}
		copied.Add(1)
		nbytes.Add(n)
		return nil
	})
	st.Missing, st.Differ, st.Copied, st.Bytes, st.Failed = missing.Load(), differ.Load(), copied.Load(), nbytes.Load(), failed.Load()
	return st, err
}

func statMissing(ctx context.Context, p *Pool, export, name string) (bool, error) {
	_, err := p.Do(ctx, &protocol.Stat{Export: export, Path: name})
	if errors.Is(err, fs.ErrNotExist) {
		return true, nil
	}
	return false, err
}
