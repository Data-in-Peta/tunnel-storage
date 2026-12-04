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
	"os"
	"path"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"storage-tunnel/internal/protocol"
)

type span struct {
	off int64
	len int
}

func expect[T protocol.Message](m protocol.Message) (T, error) {
	r, ok := m.(T)
	if !ok {
		var zero T
		return zero, fmt.Errorf("protocol: unexpected response %T", m)
	}
	return r, nil
}

// ReadAt reads up to size bytes at off from an open remote handle, fetching
// chunks in parallel. A short result means end of file.
func (p *Pool) ReadAt(ctx context.Context, handle uint64, off int64, size int) ([]byte, error) {
	buf := make([]byte, size)
	var mu sync.Mutex
	got := map[int64][2]int{} // span offset -> {requested, received}
	err := p.bulk(ctx, off, int64(size), func(ctx context.Context, s span) error {
		resp, err := p.Do(ctx, &protocol.Read{Handle: handle, Offset: s.off, Size: uint32(s.len)})
		if err != nil {
			return err
		}
		r, err := expect[*protocol.ReadResp](resp)
		if err != nil {
			return err
		}
		n := copy(buf[s.off-off:s.off-off+int64(s.len)], r.Data)
		p.bytesIn.Add(uint64(n))
		mu.Lock()
		got[s.off] = [2]int{s.len, n}
		mu.Unlock()
		return nil
	})
	total := 0
	for pos := off; ; {
		g, ok := got[pos]
		if !ok {
			break
		}
		total += g[1]
		if g[1] < g[0] {
			break
		}
		pos += int64(g[0])
	}
	return buf[:total], err
}

// WriteAt writes data at off to an open remote handle in parallel chunks.
func (p *Pool) WriteAt(ctx context.Context, handle uint64, off int64, data []byte) (int, error) {
	var written atomic.Int64
	err := p.bulk(ctx, off, int64(len(data)), func(ctx context.Context, s span) error {
		part := data[s.off-off : s.off-off+int64(s.len)]
		return p.writeChunk(ctx, handle, s.off, part, &written)
	})
	return int(written.Load()), err
}

func (p *Pool) writeChunk(ctx context.Context, handle uint64, off int64, data []byte, written *atomic.Int64) error {
	resp, err := p.Do(ctx, &protocol.Write{Handle: handle, Offset: off, Data: data})
	if err != nil {
		return err
	}
	r, err := expect[*protocol.WriteResp](resp)
	if err != nil {
		return err
	}
	written.Add(int64(r.Written))
	p.bytesOut.Add(uint64(r.Written))
	if int(r.Written) != len(data) {
		return io.ErrShortWrite
	}
	return nil
}

func (p *Pool) open(ctx context.Context, export, name string, flags, mode uint32) (*protocol.OpenResp, error) {
	resp, err := p.Do(ctx, &protocol.Open{Export: export, Path: name, Flags: flags, Mode: mode})
	if err != nil {
		return nil, err
	}
	return expect[*protocol.OpenResp](resp)
}

// closeHandle runs even if ctx was cancelled so remote handles never leak.
func (p *Pool) closeHandle(ctx context.Context, handle uint64) error {
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	_, err := p.Do(cctx, &protocol.Close{Handle: handle})
	return err
}

// Upload copies a local file to export:remote, sending chunks in parallel,
// and preserves the modification time.
func (p *Pool) Upload(ctx context.Context, export, local, remote string) (n int64, err error) {
	f, err := os.Open(local)
	if err != nil {
		return 0, err
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return 0, err
	}
	if !st.Mode().IsRegular() {
		return 0, fmt.Errorf("%s: not a regular file", local)
	}
	if st.Size() <= int64(p.chunk) {
		n, err := p.putWhole(ctx, export, f, st, local, remote)
		if protocol.CodeOf(err) != protocol.CodeUnsupported {
			return n, err
		}
	}

	// Write under a temporary name and rename at the end, so the storage
	// never shows a partly uploaded file, even if the transfer breaks off.
	// A large file keeps its temporary copy and progress when that happens,
	// and the next upload of the same file continues from there.
	tmp := path.Join(path.Dir(remote), fmt.Sprintf(".%s.st-%08x.tmp", path.Base(remote), rand.Uint32()))
	flags := protocol.OpenWrite | protocol.OpenCreate | protocol.OpenExclusive
	var (
		start int64
		key   string
		prog  *progress
	)
	resume := p.resumable(st.Size())
	if resume {
		mtime := st.ModTime().UnixNano()
		key = resumeKey("up", export, remote, local)
		tmp = path.Join(path.Dir(remote), fmt.Sprintf(".%s.st-%s.part", path.Base(remote), key[:8]))
		flags = protocol.OpenWrite | protocol.OpenCreate
		if done := p.resumeFrom(key, st.Size(), mtime); done > 0 {
			if a, err := p.statRemote(ctx, export, tmp); err == nil && int64(a.Size) >= done {
				start = done
			}
		}
		if start == 0 {
			flags |= protocol.OpenTruncate
		}
		save := func(done int64) {
			p.saveResume(key, resumeState{Export: export, Remote: remote, Local: local, Size: st.Size(), MTime: mtime, Done: done})
		}
		prog = newProgress(start, save)
		save(start)
		if start > 0 {
			p.log.Info("resuming upload", "file", remote, "from", start, "size", st.Size())
		}
	}
	o, err := p.open(ctx, export, tmp, flags, uint32(st.Mode().Perm()))
	if err != nil {
		return 0, fmt.Errorf("open remote %s: %w", remote, err)
	}
	closed, renamed := false, false
	defer func() {
		if !closed {
			p.closeHandle(ctx, o.Handle)
		}
		if renamed {
			if resume {
				p.dropResume(key)
			}
			return
		}
		if resume {
			prog.flush()
			return
		}
		cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
		defer cancel()
		p.Do(cctx, &protocol.Remove{Export: export, Path: tmp})
	}()

	var written atomic.Int64
	err = p.bulk(ctx, start, st.Size()-start, func(ctx context.Context, s span) error {
		bp := p.getBuf()
		defer p.putBuf(bp)
		buf := (*bp)[:s.len]
		if n, err := f.ReadAt(buf, s.off); n != len(buf) {
			if err == nil || errors.Is(err, io.EOF) {
				err = fmt.Errorf("%s changed during upload: %w", local, io.ErrUnexpectedEOF)
			}
			return err
		}
		if err := p.writeChunk(ctx, o.Handle, s.off, buf, &written); err != nil {
			return err
		}
		if prog != nil {
			prog.complete(s.off, s.len)
		}
		return nil
	})
	if err != nil {
		return written.Load(), err
	}
	closed = true
	if err := p.closeHandle(ctx, o.Handle); err != nil {
		return written.Load(), fmt.Errorf("close remote %s: %w", remote, err)
	}
	if _, err := p.Do(ctx, &protocol.SetAttr{Export: export, Path: tmp,
		Valid: protocol.SetMTime, MTime: st.ModTime().UnixNano()}); err != nil {
		return written.Load(), err
	}
	if _, err := p.Do(ctx, &protocol.Rename{Export: export, OldPath: tmp, NewPath: remote, Replace: true}); err != nil {
		return written.Load(), err
	}
	renamed = true
	return written.Load(), nil
}

// putWhole sends a small file in a single request.
func (p *Pool) putWhole(ctx context.Context, export string, f *os.File, st fs.FileInfo, local, remote string) (int64, error) {
	data := make([]byte, st.Size())
	if n, err := f.ReadAt(data, 0); n != len(data) {
		if err == nil || errors.Is(err, io.EOF) {
			err = fmt.Errorf("%s changed during upload: %w", local, io.ErrUnexpectedEOF)
		}
		return 0, err
	}
	_, err := p.Do(ctx, &protocol.PutFile{Export: export, Path: remote,
		Mode: uint32(st.Mode().Perm()), MTime: st.ModTime().UnixNano(), Data: data})
	if err != nil {
		return 0, err
	}
	p.bytesOut.Add(uint64(len(data)))
	return int64(len(data)), nil
}

// getWhole fetches a small file in a single request. ok is false when the
// file is too large for that (or the storage does not support it).
func (p *Pool) getWhole(ctx context.Context, export, remote, local string) (n int64, ok bool, err error) {
	resp, err := p.Do(ctx, &protocol.GetFile{Export: export, Path: remote, MaxSize: uint32(p.chunk)})
	if protocol.CodeOf(err) == protocol.CodeUnsupported {
		return 0, false, nil
	}
	if err != nil {
		return 0, false, err
	}
	g, err := expect[*protocol.GetFileResp](resp)
	if err != nil || !g.Complete {
		return 0, false, err
	}
	f, err := os.OpenFile(local, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, fs.FileMode(g.Attr.Mode).Perm()|0o200)
	if err != nil {
		return 0, true, err
	}
	_, err = f.Write(g.Data)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return 0, true, err
	}
	p.bytesIn.Add(uint64(len(g.Data)))
	mtime := time.Unix(0, g.Attr.MTime)
	return int64(len(g.Data)), true, os.Chtimes(local, mtime, mtime)
}

// Download copies export:remote to a local file, fetching chunks in
// parallel, and preserves the modification time.
func (p *Pool) Download(ctx context.Context, export, remote, local string) (n int64, err error) {
	if n, ok, err := p.getWhole(ctx, export, remote, local); ok || err != nil {
		return n, err
	}
	o, err := p.open(ctx, export, remote, protocol.OpenRead, 0)
	if err != nil {
		return 0, fmt.Errorf("open remote %s: %w", remote, err)
	}
	defer func() {
		if cerr := p.closeHandle(ctx, o.Handle); err == nil && cerr != nil {
			err = fmt.Errorf("close remote %s: %w", remote, cerr)
		}
	}()

	// Fetch into a ".st-part" file next to the target and rename it at the
	// end, so a broken download never leaves a partial file under the real
	// name. Large downloads continue there the next time.
	size := int64(o.Attr.Size)
	part := local + ".st-part"
	var (
		start int64
		key   string
		prog  *progress
	)
	resume := p.resumable(size)
	if resume {
		key = resumeKey("down", export, remote, local)
		if done := p.resumeFrom(key, size, o.Attr.MTime); done > 0 {
			if fi, err := os.Stat(part); err == nil && fi.Size() == size {
				start = done
			}
		}
		save := func(done int64) {
			p.saveResume(key, resumeState{Export: export, Remote: remote, Local: local, Size: size, MTime: o.Attr.MTime, Done: done})
		}
		prog = newProgress(start, save)
		save(start)
		if start > 0 {
			p.log.Info("resuming download", "file", remote, "from", start, "size", size)
		}
	}
	oflags := os.O_CREATE | os.O_WRONLY
	if start == 0 {
		oflags |= os.O_TRUNC
	}
	f, err := os.OpenFile(part, oflags, fs.FileMode(o.Attr.Mode).Perm()|0o200)
	if err != nil {
		return 0, err
	}
	done := false
	defer func() {
		if f != nil {
			f.Close()
		}
		switch {
		case done:
			if resume {
				p.dropResume(key)
			}
		case resume:
			prog.flush()
		default:
			os.Remove(part)
		}
	}()
	// Pre-size so chunks can land in any order.
	if err := f.Truncate(size); err != nil {
		return 0, err
	}

	var got atomic.Int64
	err = p.bulk(ctx, start, size-start, func(ctx context.Context, s span) error {
		resp, err := p.Do(ctx, &protocol.Read{Handle: o.Handle, Offset: s.off, Size: uint32(s.len)})
		if err != nil {
			return err
		}
		r, err := expect[*protocol.ReadResp](resp)
		if err != nil {
			return err
		}
		if len(r.Data) != s.len {
			return fmt.Errorf("%s changed during download: %w", remote, io.ErrUnexpectedEOF)
		}
		if _, err := f.WriteAt(r.Data, s.off); err != nil {
			return err
		}
		got.Add(int64(len(r.Data)))
		p.bytesIn.Add(uint64(len(r.Data)))
		if prog != nil {
			prog.complete(s.off, s.len)
		}
		return nil
	})
	if err != nil {
		return got.Load(), err
	}
	cerr := f.Close()
	f = nil
	if cerr != nil {
		return got.Load(), cerr
	}
	mtime := time.Unix(0, o.Attr.MTime)
	if err := os.Chtimes(part, mtime, mtime); err != nil {
		return got.Load(), err
	}
	if err := os.Rename(part, local); err != nil {
		return got.Load(), err
	}
	done = true
	return got.Load(), nil
}

func (p *Pool) statRemote(ctx context.Context, export, name string) (protocol.Attr, error) {
	resp, err := p.Do(ctx, &protocol.Stat{Export: export, Path: name})
	if err != nil {
		return protocol.Attr{}, err
	}
	r, err := expect[*protocol.StatResp](resp)
	if err != nil {
		return protocol.Attr{}, err
	}
	return r.Attr, nil
}

// ListDir returns all entries of a remote directory, fetching every page.
func (p *Pool) ListDir(ctx context.Context, export, dir string) ([]protocol.DirEntry, error) {
	var all []protocol.DirEntry
	for {
		resp, err := p.Do(ctx, &protocol.ReadDir{Export: export, Path: dir, Offset: uint32(len(all))})
		if err != nil {
			return nil, err
		}
		page, err := expect[*protocol.ReadDirResp](resp)
		if err != nil {
			return nil, err
		}
		all = append(all, page.Entries...)
		if !page.More || len(page.Entries) == 0 {
			return all, nil
		}
	}
}

// TreeStats summarises a folder transfer.
type TreeStats struct {
	Dirs  int64
	Files int64
	Bytes int64
}

type fileJob struct{ local, remote string }

// MkdirAll creates a remote folder and any missing parents.
func (p *Pool) MkdirAll(ctx context.Context, export, dir string) error {
	dir = path.Clean("/" + dir)
	if dir == "/" {
		return nil
	}
	_, err := p.Do(ctx, &protocol.Mkdir{Export: export, Path: dir, Mode: 0o755})
	if errors.Is(err, fs.ErrNotExist) {
		if err := p.MkdirAll(ctx, export, path.Dir(dir)); err != nil {
			return err
		}
		_, err = p.Do(ctx, &protocol.Mkdir{Export: export, Path: dir, Mode: 0o755})
	}
	if err != nil && !errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("mkdir remote %s: %w", dir, err)
	}
	return nil
}

func (p *Pool) mkdirRemote(ctx context.Context, export, dir string) error {
	_, err := p.Do(ctx, &protocol.Mkdir{Export: export, Path: dir, Mode: 0o755})
	if err != nil && !errors.Is(err, fs.ErrExist) {
		return fmt.Errorf("mkdir remote %s: %w", dir, err)
	}
	return nil
}

// UploadTree copies a local folder to export:remoteDir. Up to Workers files
// are sent at once, and each file's chunks share the same worker pool, so
// both many small files and a few large files use all workers.
func (p *Pool) UploadTree(ctx context.Context, export, localDir, remoteDir string) (TreeStats, error) {
	var stats TreeStats
	var files []fileJob
	if err := p.MkdirAll(ctx, export, path.Dir(path.Clean("/"+remoteDir))); err != nil {
		return stats, err
	}
	err := filepath.WalkDir(localDir, func(lp string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, err := filepath.Rel(localDir, lp)
		if err != nil {
			return err
		}
		rp := path.Join(remoteDir, filepath.ToSlash(rel))
		switch {
		case d.IsDir():
			stats.Dirs++
			return p.mkdirRemote(ctx, export, rp)
		case d.Type().IsRegular():
			files = append(files, fileJob{lp, rp})
		}
		return nil
	})
	if err != nil {
		return stats, err
	}
	return p.copyFiles(ctx, stats, files, func(ctx context.Context, j fileJob) (int64, error) {
		return p.Upload(ctx, export, j.local, j.remote)
	})
}

// DownloadTree copies export:remoteDir into a local folder in parallel.
func (p *Pool) DownloadTree(ctx context.Context, export, remoteDir, localDir string) (TreeStats, error) {
	var stats TreeStats
	var files []fileJob
	var walk func(rdir, ldir string) error
	walk = func(rdir, ldir string) error {
		if err := os.MkdirAll(ldir, 0o755); err != nil {
			return err
		}
		stats.Dirs++
		entries, err := p.ListDir(ctx, export, rdir)
		if err != nil {
			return fmt.Errorf("list remote %s: %w", rdir, err)
		}
		for _, e := range entries {
			if e.Name == "" || e.Name == "." || e.Name == ".." || filepath.Base(e.Name) != e.Name {
				return fmt.Errorf("remote %s: invalid entry name %q", rdir, e.Name)
			}
			rp, lp := path.Join(rdir, e.Name), filepath.Join(ldir, e.Name)
			mode := fs.FileMode(e.Attr.Mode)
			switch {
			case mode.IsDir():
				if err := walk(rp, lp); err != nil {
					return err
				}
			case mode.IsRegular():
				files = append(files, fileJob{lp, rp})
			}
		}
		return nil
	}
	if err := walk(remoteDir, localDir); err != nil {
		return stats, err
	}
	return p.copyFiles(ctx, stats, files, func(ctx context.Context, j fileJob) (int64, error) {
		return p.Download(ctx, export, j.remote, j.local)
	})
}

func (p *Pool) copyFiles(ctx context.Context, stats TreeStats, files []fileJob, copyOne func(context.Context, fileJob) (int64, error)) (TreeStats, error) {
	var nFiles, nBytes atomic.Int64
	err := forEach(ctx, len(files), p.workers, func(ctx context.Context, i int) error {
		n, err := copyOne(ctx, files[i])
		nBytes.Add(n)
		if err != nil {
			return err
		}
		nFiles.Add(1)
		return nil
	})
	stats.Files, stats.Bytes = nFiles.Load(), nBytes.Load()
	return stats, err
}
