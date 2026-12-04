// Organization: Data in Peta
// Author: Arpana Shrivastva

package mount

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/winfsp/cgofuse/fuse"
	"golang.org/x/sys/windows/registry"

	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/transfer"
)

// Supported reports whether WinFsp, which provides the drive, is installed.
func Supported() error {
	for _, key := range []string{`SOFTWARE\WOW6432Node\WinFsp`, `SOFTWARE\WinFsp`} {
		k, err := registry.OpenKey(registry.LOCAL_MACHINE, key, registry.QUERY_VALUE)
		if err != nil {
			continue
		}
		dir, _, err := k.GetStringValue("InstallDir")
		k.Close()
		if err == nil && dir != "" {
			return nil
		}
	}
	return errors.New("WinFsp is not installed; run install-deps.cmd from the release folder")
}

// Mount is a mounted drive.
type Mount struct {
	host  *fuse.FileSystemHost
	done  chan struct{}
	drive string // drive letter to announce to Explorer, if any
}

// New mounts o.Share as a drive letter ("R:") or on a folder that does not
// exist yet.
func New(o Options) (*Mount, error) {
	if err := Supported(); err != nil {
		return nil, err
	}
	target := strings.TrimRight(o.Target, `\`)
	o.CoalesceWrites, o.ReadAhead = true, true
	opts := []string{
		"-o", "volname=" + volumeName(o.Volume),
		"-o", "FileSystemName=StorageTunnel",
		// Everyone (S-1-1-0) owns every file: Windows grants non-owners no
		// FILE_WRITE_EA, so with the service as owner the users could not
		// open existing files for writing. Access is decided by the storage.
		"-o", "uid=65792", "-o", "gid=65792",
		"-o", "FileInfoTimeout=1000", "-o", "DirInfoTimeout=1000", "-o", "VolumeInfoTimeout=5000",
	}
	if o.ReadOnly {
		opts = append(opts, "-o", "ro")
	}
	m, err := mountDrive(o, target, opts)
	if err == nil && isDriveLetter(target) {
		m.drive = target
		go announceDrive(target, true)
	}
	return m, err
}

func mountDrive(o Options, target string, opts []string) (*Mount, error) {
	if isDriveLetter(target) {
		// "\\.\R:" makes the drive visible in every logon session (the
		// service runs as LocalSystem, whose own drive letters nobody
		// sees); it needs administrator rights, so fall back to a drive of
		// this session.
		if m, err := mountOn(o, `\\.\`+target, opts); err == nil {
			return m, nil
		}
	}
	return mountOn(o, target, opts)
}

func isDriveLetter(t string) bool {
	return len(t) == 2 && t[1] == ':' && (t[0]|0x20) >= 'a' && (t[0]|0x20) <= 'z'
}

func mountOn(o Options, target string, opts []string) (*Mount, error) {
	fsys := &winfs{o: o, files: map[uint64]*file{}, ready: make(chan struct{})}
	host := fuse.NewFileSystemHost(fsys)
	host.SetCapReaddirPlus(true)
	m := &Mount{host: host, done: make(chan struct{})}
	go func() {
		defer close(m.done)
		host.Mount(target, opts)
	}()
	select {
	case <-fsys.ready:
		return m, nil
	case <-m.done:
		return nil, fmt.Errorf("mount %s failed (drive letter in use, or WinFsp not working)", target)
	case <-time.After(30 * time.Second):
		host.Unmount()
		return nil, fmt.Errorf("mount %s timed out", target)
	}
}

// volumeName keeps the label within what Explorer shows.
func volumeName(v string) string {
	v = strings.Map(func(r rune) rune {
		if r == ',' || r == '=' {
			return ' '
		}
		return r
	}, v)
	if len(v) > 32 {
		v = v[:32]
	}
	return v
}

func (m *Mount) Unmount() error {
	m.host.Unmount()
	if m.drive != "" {
		announceDrive(m.drive, false)
	}
	return nil
}

func (m *Mount) Wait() { <-m.done }

// winfs serves the folder to WinFsp. Paths arrive with forward slashes,
// like the storage protocol uses.
type winfs struct {
	fuse.FileSystemBase
	o      Options
	ready  chan struct{}
	statfs atomic.Pointer[fuse.Statfs_t]
	neg    negCache

	mu    sync.Mutex
	files map[uint64]*file
	next  uint64
}

const noHandle = ^uint64(0)

func (w *winfs) Init() { close(w.ready) }

func (w *winfs) pool() (*transfer.Pool, syscall.Errno) {
	if p := w.o.Source(); p != nil {
		return p, 0
	}
	return nil, syscall.EHOSTDOWN
}

func (w *winfs) do(req protocol.Message) (protocol.Message, syscall.Errno) {
	p, e := w.pool()
	if e != 0 {
		return nil, e
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	resp, err := p.Do(ctx, req)
	return resp, errno(err)
}

func (w *winfs) file(fh uint64) *file {
	if fh == noHandle {
		return nil
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.files[fh]
}

// code converts an error number to WinFsp-FUSE's negative result.
func code(e syscall.Errno) int {
	if e == 0 {
		return 0
	}
	switch e {
	case syscall.ENOENT:
		return -fuse.ENOENT
	case syscall.EEXIST:
		return -fuse.EEXIST
	case syscall.EACCES:
		return -fuse.EACCES
	case syscall.ENOTDIR:
		return -fuse.ENOTDIR
	case syscall.EISDIR:
		return -fuse.EISDIR
	case syscall.ENOTEMPTY:
		return -fuse.ENOTEMPTY
	case syscall.EINVAL:
		return -fuse.EINVAL
	case syscall.ENOSPC:
		return -fuse.ENOSPC
	case syscall.EROFS:
		return -fuse.EROFS
	case syscall.EBADF:
		return -fuse.EBADF
	case syscall.ENAMETOOLONG:
		return -fuse.ENAMETOOLONG
	case syscall.EXDEV:
		return -fuse.EXDEV
	case syscall.ENOTSUP:
		return -fuse.ENOTSUP
	case syscall.EHOSTDOWN:
		return -fuse.EHOSTUNREACH
	case syscall.ETIMEDOUT:
		return -fuse.ETIMEDOUT
	case syscall.EINTR:
		return -fuse.EINTR
	}
	return -fuse.EIO
}

func timespec(ns int64) fuse.Timespec {
	if ns <= 0 {
		return fuse.Timespec{}
	}
	return fuse.Timespec{Sec: ns / 1e9, Nsec: ns % 1e9}
}

// fill converts storage attributes. Windows does not use Unix permission
// bits, so files are shown writable unless the drive is read-only.
func (w *winfs) fill(a protocol.Attr, st *fuse.Stat_t) {
	m := fs.FileMode(a.Mode)
	*st = fuse.Stat_t{Size: int64(a.Size), Nlink: 1, Blksize: 1 << 20, Blocks: int64((a.Size + 511) / 512)}
	if m.IsDir() {
		st.Mode = fuse.S_IFDIR | 0o777
		st.Nlink = 2
	} else {
		st.Mode = fuse.S_IFREG | 0o666
	}
	if w.o.ReadOnly {
		st.Mode &^= 0o222
	}
	st.Atim, st.Mtim, st.Ctim = timespec(a.ATime), timespec(a.MTime), timespec(a.CTime)
	st.Birthtim = st.Mtim
}

func (w *winfs) stat(p string) (protocol.Attr, syscall.Errno) {
	resp, e := w.do(&protocol.Stat{Export: w.o.Share, Path: p})
	if e != 0 {
		return protocol.Attr{}, e
	}
	r, ok := resp.(*protocol.StatResp)
	if !ok {
		return protocol.Attr{}, syscall.EIO
	}
	return r.Attr, 0
}

func (w *winfs) Getattr(p string, st *fuse.Stat_t, fh uint64) int {
	if f := w.file(fh); f != nil && f.writable {
		// WinFsp asks after every write; answering locally keeps writes
		// overlapping instead of waiting for each one.
		w.fill(f.localAttr(), st)
		return 0
	}
	if w.neg.has(p) {
		return -fuse.ENOENT
	}
	a, e := w.stat(p)
	if e == syscall.ENOENT {
		w.neg.add(p)
	}
	if e != 0 {
		if p == "/" && e == syscall.EHOSTDOWN {
			// Keep the drive itself browsable while the storage is offline.
			*st = fuse.Stat_t{Mode: fuse.S_IFDIR | 0o777, Nlink: 2}
			return 0
		}
		return code(e)
	}
	w.fill(a, st)
	return 0
}

func (w *winfs) Readdir(p string, fill func(string, *fuse.Stat_t, int64) bool, ofst int64, fh uint64) int {
	pool, e := w.pool()
	if e != 0 {
		return code(e)
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	ents, err := pool.ListDir(ctx, w.o.Share, p)
	if err != nil {
		return code(errno(err))
	}
	fill(".", nil, 0)
	fill("..", nil, 0)
	for _, d := range ents {
		var st fuse.Stat_t
		w.fill(d.Attr, &st)
		if !fill(d.Name, &st, 0) {
			break
		}
	}
	return 0
}

// openFlags converts WinFsp-FUSE open flags to the protocol's.
func openFlags(flags int) uint32 {
	var f uint32
	switch flags & fuse.O_ACCMODE {
	case fuse.O_WRONLY:
		f = protocol.OpenWrite
	case fuse.O_RDWR:
		f = protocol.OpenReadWrite
	default:
		f = protocol.OpenRead
	}
	if flags&fuse.O_CREAT != 0 {
		f |= protocol.OpenCreate
	}
	if flags&fuse.O_EXCL != 0 {
		f |= protocol.OpenExclusive
	}
	if flags&fuse.O_TRUNC != 0 {
		f |= protocol.OpenTruncate
	}
	if flags&fuse.O_APPEND != 0 {
		f |= protocol.OpenAppend
	}
	return f
}

func (w *winfs) open(p string, flags int, mode uint32) (int, uint64) {
	pool, e := w.pool()
	if e != 0 {
		return code(e), noHandle
	}
	pf := openFlags(flags)
	if pf&protocol.OpenCreate != 0 {
		w.neg.clear()
	} else if w.neg.has(p) {
		return -fuse.ENOENT, noHandle
	}
	if w.o.ReadOnly && pf&(protocol.OpenAccMask|protocol.OpenCreate|protocol.OpenTruncate|protocol.OpenAppend) != protocol.OpenRead {
		return -fuse.EROFS, noHandle
	}
	ctx, cancel := context.WithTimeout(context.Background(), opTimeout)
	defer cancel()
	resp, err := pool.Do(ctx, &protocol.Open{Export: w.o.Share, Path: p, Flags: pf, Mode: mode & 0o7777})
	if err != nil {
		return code(errno(err)), noHandle
	}
	o, ok := resp.(*protocol.OpenResp)
	if !ok {
		return -fuse.EIO, noHandle
	}
	w.mu.Lock()
	w.next++
	fh := w.next
	w.files[fh] = newFile(pool, o.Handle, p, pf, o.Attr, w.o.fileOptions())
	w.mu.Unlock()
	return 0, fh
}

func (w *winfs) Open(p string, flags int) (int, uint64) { return w.open(p, flags, 0) }

// Create and Mkdir use standard permissions on the storage: the modes
// WinFsp passes come from Windows security settings and are often 0700,
// which would hide the files from other users of the storage machine.
func (w *winfs) Create(p string, flags int, mode uint32) (int, uint64) {
	return w.open(p, flags|fuse.O_CREAT, 0o644)
}

func (w *winfs) Read(p string, buf []byte, ofst int64, fh uint64) int {
	f := w.file(fh)
	if f == nil {
		return -fuse.EBADF
	}
	data, e := f.readAt(context.Background(), len(buf), ofst)
	if e != 0 {
		return code(e)
	}
	return copy(buf, data)
}

func (w *winfs) Write(p string, buf []byte, ofst int64, fh uint64) int {
	f := w.file(fh)
	if f == nil {
		return -fuse.EBADF
	}
	n, e := f.writeAt(context.Background(), buf, ofst)
	if e != 0 {
		return code(e)
	}
	return int(n)
}

func (w *winfs) Flush(p string, fh uint64) int {
	if f := w.file(fh); f != nil {
		return code(f.wait())
	}
	return 0
}

func (w *winfs) Fsync(p string, datasync bool, fh uint64) int {
	if f := w.file(fh); f != nil {
		return code(f.fsync(context.Background()))
	}
	return 0
}

func (w *winfs) Release(p string, fh uint64) int {
	f := w.file(fh)
	if f == nil {
		return 0
	}
	e := f.release()
	w.mu.Lock()
	delete(w.files, fh)
	w.mu.Unlock()
	return code(e)
}

func (w *winfs) Mkdir(p string, mode uint32) int {
	if w.o.ReadOnly {
		return -fuse.EROFS
	}
	w.neg.clear()
	_, e := w.do(&protocol.Mkdir{Export: w.o.Share, Path: p, Mode: 0o755})
	return code(e)
}

func (w *winfs) Unlink(p string) int {
	if w.o.ReadOnly {
		return -fuse.EROFS
	}
	_, e := w.do(&protocol.Remove{Export: w.o.Share, Path: p})
	return code(e)
}

func (w *winfs) Rmdir(p string) int {
	if w.o.ReadOnly {
		return -fuse.EROFS
	}
	_, e := w.do(&protocol.Rmdir{Export: w.o.Share, Path: p})
	return code(e)
}

// Rename replaces the target; WinFsp checks "replace if exists" itself.
func (w *winfs) Rename(oldpath, newpath string) int {
	if w.o.ReadOnly {
		return -fuse.EROFS
	}
	w.neg.clear()
	_, e := w.do(&protocol.Rename{Export: w.o.Share, OldPath: oldpath, NewPath: newpath, Replace: true})
	return code(e)
}

func (w *winfs) Truncate(p string, size int64, fh uint64) int {
	if w.o.ReadOnly {
		return -fuse.EROFS
	}
	f := w.file(fh)
	if f != nil {
		if e := f.wait(); e != 0 {
			return code(e)
		}
	}
	_, e := w.do(&protocol.SetAttr{Export: w.o.Share, Path: p, Valid: protocol.SetSize, Size: uint64(size)})
	if e == 0 && f != nil {
		f.truncated(uint64(size))
	}
	return code(e)
}

func (w *winfs) Utimens(p string, tmsp []fuse.Timespec) int {
	if w.o.ReadOnly {
		return -fuse.EROFS
	}
	req := &protocol.SetAttr{Export: w.o.Share, Path: p}
	if len(tmsp) > 0 && (tmsp[0].Sec != 0 || tmsp[0].Nsec != 0) {
		req.Valid |= protocol.SetATime
		req.ATime = tmsp[0].Sec*1e9 + tmsp[0].Nsec
	}
	if len(tmsp) > 1 && (tmsp[1].Sec != 0 || tmsp[1].Nsec != 0) {
		req.Valid |= protocol.SetMTime
		req.MTime = tmsp[1].Sec*1e9 + tmsp[1].Nsec
	}
	if req.Valid == 0 {
		return 0
	}
	_, e := w.do(req)
	return code(e)
}

// Chmod and Chown are accepted and ignored: Windows attributes and owners
// have no meaning on the storage.
func (w *winfs) Chmod(p string, mode uint32) int            { return 0 }
func (w *winfs) Chown(p string, uid uint32, gid uint32) int { return 0 }

func (w *winfs) Statfs(p string, st *fuse.Statfs_t) int {
	resp, e := w.do(&protocol.StatFS{Export: w.o.Share})
	r, ok := resp.(*protocol.StatFSResp)
	if e != 0 || !ok {
		// Show the last known sizes while the storage is offline.
		if last := w.statfs.Load(); last != nil {
			*st = *last
		}
		return 0
	}
	bs := uint64(r.BlockSize)
	if bs == 0 {
		bs = 4096
	}
	*st = fuse.Statfs_t{Bsize: bs, Frsize: bs, Blocks: r.TotalBytes / bs, Bfree: r.FreeBytes / bs,
		Bavail: r.AvailBytes / bs, Files: r.TotalFiles, Ffree: r.FreeFiles, Favail: r.FreeFiles, Namemax: uint64(r.NameMax)}
	if st.Namemax == 0 {
		st.Namemax = 255
	}
	cp := *st
	w.statfs.Store(&cp)
	return 0
}
