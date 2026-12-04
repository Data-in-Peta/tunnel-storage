// Organization: Data in Peta
// Author: Arpana Shrivastva

package mount

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	fusefs "github.com/hanwen/go-fuse/v2/fs"
	"github.com/hanwen/go-fuse/v2/fuse"

	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/transfer"
)

// Supported reports whether this system can mount folders.
func Supported() error {
	if _, err := os.Stat("/dev/fuse"); err != nil {
		return errors.New("FUSE is not available (/dev/fuse missing; install the fuse3 package)")
	}
	if _, err := exec.LookPath("fusermount3"); err == nil {
		return nil
	}
	if _, err := exec.LookPath("fusermount"); err == nil {
		return nil
	}
	if os.Geteuid() == 0 {
		return nil
	}
	return errors.New("fusermount3 not found; install the fuse3 package")
}

// fsName is the source shown for every mount by df and mount; the drive
// name already names the mount folder.
const fsName = "tunnel-storage"

// Mount is a mounted folder.
type Mount struct {
	srv    *fuse.Server
	target string
}

// New mounts o.Share on o.Target. A stale mount left by a crashed agent is
// cleared first.
func New(o Options) (*Mount, error) {
	if err := Supported(); err != nil {
		return nil, err
	}
	clearStale(o.Target)
	if err := os.MkdirAll(o.Target, 0o755); err != nil {
		return nil, err
	}
	if mounted(o.Target) {
		return nil, fmt.Errorf("%s is already mounted", o.Target)
	}
	fsys := &filesystem{o: o, uid: uint32(os.Getuid()), gid: uint32(os.Getgid())}
	root := &node{fsys: fsys}
	attr, entry, neg := time.Second, time.Second, 500*time.Millisecond
	mo := fuse.MountOptions{
		FsName:        fsName,
		Name:          "storage-tunnel",
		MaxWrite:      1 << 20,
		MaxReadAhead:  1 << 20,
		MaxBackground: 64,
		DisableXAttrs: true,
		AllowOther:    allowOther(),
	}
	if o.ReadOnly {
		mo.Options = append(mo.Options, "ro")
	}
	srv, err := fusefs.Mount(o.Target, root, &fusefs.Options{
		MountOptions: mo, AttrTimeout: &attr, EntryTimeout: &entry, NegativeTimeout: &neg,
		UID: fsys.uid, GID: fsys.gid,
	})
	if err != nil {
		return nil, fmt.Errorf("mount %s: %w", o.Target, err)
	}
	return &Mount{srv: srv, target: o.Target}, nil
}

// Unmount detaches the folder; programs still using it get an error.
func (m *Mount) Unmount() error {
	if err := m.srv.Unmount(); err != nil {
		lazyUnmount(m.target)
	}
	return nil
}

// Wait returns when the mount is gone (unmounted from outside, too).
func (m *Mount) Wait() { m.srv.Wait() }

// allowOther lets other local users (and root) see the folder when the
// system permits it.
func allowOther() bool {
	if os.Geteuid() == 0 {
		return true
	}
	f, err := os.Open("/etc/fuse.conf")
	if err != nil {
		return false
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		if strings.TrimSpace(sc.Text()) == "user_allow_other" {
			return true
		}
	}
	return false
}

func mounted(target string) bool {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false
	}
	clean := filepath.Clean(target)
	for _, line := range strings.Split(string(data), "\n") {
		f := strings.Fields(line)
		if len(f) > 4 && unescape(f[4]) == clean {
			return true
		}
	}
	return false
}

func unescape(s string) string {
	return strings.NewReplacer(`\040`, " ", `\011`, "\t", `\012`, "\n", `\134`, `\`).Replace(s)
}

// clearStale removes a mount whose agent died ("Transport endpoint is not
// connected").
func clearStale(target string) {
	if _, err := os.Stat(target); errors.Is(err, syscall.ENOTCONN) || (err == nil && mounted(target) && isOurs(target)) {
		lazyUnmount(target)
	}
}

// isOurs reports whether target is a storage-tunnel FUSE mount.
func isOurs(target string) bool {
	data, err := os.ReadFile("/proc/self/mountinfo")
	if err != nil {
		return false
	}
	clean := filepath.Clean(target)
	for _, line := range strings.Split(string(data), "\n") {
		f := strings.Fields(line)
		if len(f) > 4 && unescape(f[4]) == clean && strings.Contains(line, "fuse.storage-tunnel") {
			return true
		}
	}
	return false
}

func lazyUnmount(target string) {
	for _, bin := range []string{"fusermount3", "fusermount"} {
		if exec.Command(bin, "-uz", target).Run() == nil {
			return
		}
	}
	_ = syscall.Unmount(target, syscall.MNT_DETACH)
}

type filesystem struct {
	o        Options
	uid, gid uint32
	statfs   atomic.Pointer[fuse.StatfsOut]
}

func (f *filesystem) pool() (*transfer.Pool, syscall.Errno) {
	if p := f.o.Source(); p != nil {
		return p, 0
	}
	return nil, syscall.EHOSTDOWN
}

func (f *filesystem) do(ctx context.Context, req protocol.Message) (protocol.Message, syscall.Errno) {
	p, e := f.pool()
	if e != 0 {
		return nil, e
	}
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	resp, err := p.Do(ctx, req)
	return resp, errno(err)
}

type node struct {
	fusefs.Inode
	fsys *filesystem
}

var (
	_ fusefs.NodeGetattrer = (*node)(nil)
	_ fusefs.NodeSetattrer = (*node)(nil)
	_ fusefs.NodeLookuper  = (*node)(nil)
	_ fusefs.NodeReaddirer = (*node)(nil)
	_ fusefs.NodeOpener    = (*node)(nil)
	_ fusefs.NodeCreater   = (*node)(nil)
	_ fusefs.NodeMkdirer   = (*node)(nil)
	_ fusefs.NodeUnlinker  = (*node)(nil)
	_ fusefs.NodeRmdirer   = (*node)(nil)
	_ fusefs.NodeRenamer   = (*node)(nil)
	_ fusefs.NodeStatfser  = (*node)(nil)
)

func (n *node) path() string { return "/" + n.Path(nil) }

func (n *node) child(name string) string { return path.Join(n.path(), name) }

// unixMode converts a Go file mode to the stat mode bits.
func unixMode(m fs.FileMode) uint32 {
	mode := uint32(m.Perm())
	switch {
	case m.IsDir():
		mode |= syscall.S_IFDIR
	case m&fs.ModeSymlink != 0:
		mode |= syscall.S_IFLNK
	default:
		mode |= syscall.S_IFREG
	}
	if m&fs.ModeSetuid != 0 {
		mode |= syscall.S_ISUID
	}
	if m&fs.ModeSetgid != 0 {
		mode |= syscall.S_ISGID
	}
	if m&fs.ModeSticky != 0 {
		mode |= syscall.S_ISVTX
	}
	return mode
}

func (f *filesystem) fill(a protocol.Attr, out *fuse.Attr) {
	out.Mode = unixMode(fs.FileMode(a.Mode))
	if f.o.ReadOnly {
		out.Mode &^= 0o222
	}
	out.Size = a.Size
	out.Blocks = (a.Size + 511) / 512
	out.Blksize = 1 << 20
	out.Nlink = 1
	if out.Mode&syscall.S_IFDIR != 0 {
		out.Nlink = 2
	}
	out.Owner = fuse.Owner{Uid: f.uid, Gid: f.gid}
	set := func(ns int64, sec *uint64, nsec *uint32) {
		if ns <= 0 {
			return
		}
		*sec, *nsec = uint64(ns/1e9), uint32(ns%1e9)
	}
	set(a.ATime, &out.Atime, &out.Atimensec)
	set(a.MTime, &out.Mtime, &out.Mtimensec)
	set(a.CTime, &out.Ctime, &out.Ctimensec)
}

func (n *node) stat(ctx context.Context, p string) (protocol.Attr, syscall.Errno) {
	resp, e := n.fsys.do(ctx, &protocol.Stat{Export: n.fsys.o.Share, Path: p})
	if e != 0 {
		return protocol.Attr{}, e
	}
	r, ok := resp.(*protocol.StatResp)
	if !ok {
		return protocol.Attr{}, syscall.EIO
	}
	return r.Attr, 0
}

func (n *node) Getattr(ctx context.Context, fh fusefs.FileHandle, out *fuse.AttrOut) syscall.Errno {
	if f, ok := fh.(*file); ok {
		if e := f.wait(); e != 0 {
			return e
		}
	}
	a, e := n.stat(ctx, n.path())
	if e != 0 {
		if n.IsRoot() && e == syscall.EHOSTDOWN {
			// Keep the mount point itself usable while the storage is offline.
			out.Mode = syscall.S_IFDIR | 0o755
			out.Owner = fuse.Owner{Uid: n.fsys.uid, Gid: n.fsys.gid}
			return 0
		}
		return e
	}
	n.fsys.fill(a, &out.Attr)
	return 0
}

func (n *node) newChild(ctx context.Context, a protocol.Attr) *fusefs.Inode {
	mode := unixMode(fs.FileMode(a.Mode)) & syscall.S_IFMT
	return n.NewInode(ctx, &node{fsys: n.fsys}, fusefs.StableAttr{Mode: mode})
}

func (n *node) Lookup(ctx context.Context, name string, out *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	a, e := n.stat(ctx, n.child(name))
	if e != 0 {
		return nil, e
	}
	n.fsys.fill(a, &out.Attr)
	return n.newChild(ctx, a), 0
}

func (n *node) Readdir(ctx context.Context) (fusefs.DirStream, syscall.Errno) {
	p, e := n.fsys.pool()
	if e != 0 {
		return nil, e
	}
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	ents, err := p.ListDir(ctx, n.fsys.o.Share, n.path())
	if err != nil {
		return nil, errno(err)
	}
	list := make([]fuse.DirEntry, 0, len(ents))
	for _, d := range ents {
		list = append(list, fuse.DirEntry{Name: d.Name, Mode: unixMode(fs.FileMode(d.Attr.Mode)) & syscall.S_IFMT})
	}
	return fusefs.NewListDirStream(list), 0
}

// openFlags converts open(2) flags to the protocol's.
func openFlags(flags uint32) uint32 {
	var f uint32
	switch flags & syscall.O_ACCMODE {
	case syscall.O_WRONLY:
		f = protocol.OpenWrite
	case syscall.O_RDWR:
		f = protocol.OpenReadWrite
	default:
		f = protocol.OpenRead
	}
	if flags&syscall.O_CREAT != 0 {
		f |= protocol.OpenCreate
	}
	if flags&syscall.O_EXCL != 0 {
		f |= protocol.OpenExclusive
	}
	if flags&syscall.O_TRUNC != 0 {
		f |= protocol.OpenTruncate
	}
	if flags&syscall.O_APPEND != 0 {
		f |= protocol.OpenAppend
	}
	return f
}

func (n *node) open(ctx context.Context, p string, flags, mode uint32) (*file, protocol.Attr, syscall.Errno) {
	pool, e := n.fsys.pool()
	if e != 0 {
		return nil, protocol.Attr{}, e
	}
	pf := openFlags(flags)
	if n.fsys.o.ReadOnly && pf&(protocol.OpenAccMask|protocol.OpenCreate|protocol.OpenTruncate|protocol.OpenAppend) != protocol.OpenRead {
		return nil, protocol.Attr{}, syscall.EROFS
	}
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	resp, err := pool.Do(ctx, &protocol.Open{Export: n.fsys.o.Share, Path: p, Flags: pf, Mode: mode & 0o7777})
	if err != nil {
		return nil, protocol.Attr{}, errno(err)
	}
	o, ok := resp.(*protocol.OpenResp)
	if !ok {
		return nil, protocol.Attr{}, syscall.EIO
	}
	return newFile(pool, o.Handle, p, pf, o.Attr, n.fsys.o.fileOptions()), o.Attr, 0
}

func (n *node) Open(ctx context.Context, flags uint32) (fusefs.FileHandle, uint32, syscall.Errno) {
	f, _, e := n.open(ctx, n.path(), flags, 0)
	if e != 0 {
		return nil, 0, e
	}
	return f, 0, 0
}

func (n *node) Create(ctx context.Context, name string, flags, mode uint32, out *fuse.EntryOut) (*fusefs.Inode, fusefs.FileHandle, uint32, syscall.Errno) {
	f, a, e := n.open(ctx, n.child(name), flags|syscall.O_CREAT, mode)
	if e != 0 {
		return nil, nil, 0, e
	}
	n.fsys.fill(a, &out.Attr)
	return n.newChild(ctx, a), f, 0, 0
}

func (n *node) Mkdir(ctx context.Context, name string, mode uint32, out *fuse.EntryOut) (*fusefs.Inode, syscall.Errno) {
	if n.fsys.o.ReadOnly {
		return nil, syscall.EROFS
	}
	p := n.child(name)
	if _, e := n.fsys.do(ctx, &protocol.Mkdir{Export: n.fsys.o.Share, Path: p, Mode: mode & 0o7777}); e != 0 {
		return nil, e
	}
	a, e := n.stat(ctx, p)
	if e != 0 {
		return nil, e
	}
	n.fsys.fill(a, &out.Attr)
	return n.newChild(ctx, a), 0
}

func (n *node) Unlink(ctx context.Context, name string) syscall.Errno {
	if n.fsys.o.ReadOnly {
		return syscall.EROFS
	}
	_, e := n.fsys.do(ctx, &protocol.Remove{Export: n.fsys.o.Share, Path: n.child(name)})
	return e
}

func (n *node) Rmdir(ctx context.Context, name string) syscall.Errno {
	if n.fsys.o.ReadOnly {
		return syscall.EROFS
	}
	_, e := n.fsys.do(ctx, &protocol.Rmdir{Export: n.fsys.o.Share, Path: n.child(name)})
	return e
}

const renameNoReplace = 1

func (n *node) Rename(ctx context.Context, name string, newParent fusefs.InodeEmbedder, newName string, flags uint32) syscall.Errno {
	if n.fsys.o.ReadOnly {
		return syscall.EROFS
	}
	if flags&^renameNoReplace != 0 {
		return syscall.ENOTSUP
	}
	np, ok := newParent.(*node)
	if !ok {
		return syscall.EXDEV
	}
	_, e := n.fsys.do(ctx, &protocol.Rename{Export: n.fsys.o.Share, OldPath: n.child(name),
		NewPath: np.child(newName), Replace: flags&renameNoReplace == 0})
	return e
}

func (n *node) Setattr(ctx context.Context, fh fusefs.FileHandle, in *fuse.SetAttrIn, out *fuse.AttrOut) syscall.Errno {
	if n.fsys.o.ReadOnly {
		return syscall.EROFS
	}
	if f, ok := fh.(*file); ok {
		if e := f.wait(); e != 0 {
			return e
		}
	}
	req := &protocol.SetAttr{Export: n.fsys.o.Share, Path: n.path()}
	if size, ok := in.GetSize(); ok {
		req.Valid |= protocol.SetSize
		req.Size = size
	}
	if mode, ok := in.GetMode(); ok {
		req.Valid |= protocol.SetMode
		req.Mode = mode & 0o7777
	}
	if t, ok := in.GetMTime(); ok {
		req.Valid |= protocol.SetMTime
		req.MTime = t.UnixNano()
	}
	if t, ok := in.GetATime(); ok {
		req.Valid |= protocol.SetATime
		req.ATime = t.UnixNano()
	}
	if req.Valid != 0 {
		if _, e := n.fsys.do(ctx, req); e != 0 {
			return e
		}
	}
	return n.Getattr(ctx, nil, out)
}

func (n *node) Statfs(ctx context.Context, out *fuse.StatfsOut) syscall.Errno {
	resp, e := n.fsys.do(ctx, &protocol.StatFS{Export: n.fsys.o.Share})
	if e != 0 {
		// Show the last known sizes while the storage is offline.
		if last := n.fsys.statfs.Load(); last != nil {
			*out = *last
		}
		return 0
	}
	r, ok := resp.(*protocol.StatFSResp)
	if !ok {
		return syscall.EIO
	}
	bs := uint64(r.BlockSize)
	if bs == 0 {
		bs = 4096
	}
	*out = fuse.StatfsOut{
		Blocks: r.TotalBytes / bs, Bfree: r.FreeBytes / bs, Bavail: r.AvailBytes / bs,
		Files: r.TotalFiles, Ffree: r.FreeFiles, Bsize: uint32(bs), Frsize: uint32(bs), NameLen: r.NameMax,
	}
	if out.NameLen == 0 {
		out.NameLen = 255
	}
	cp := *out
	n.fsys.statfs.Store(&cp)
	return 0
}

var (
	_ fusefs.FileReader   = (*file)(nil)
	_ fusefs.FileWriter   = (*file)(nil)
	_ fusefs.FileFlusher  = (*file)(nil)
	_ fusefs.FileFsyncer  = (*file)(nil)
	_ fusefs.FileReleaser = (*file)(nil)
)

func (f *file) Write(ctx context.Context, data []byte, off int64) (uint32, syscall.Errno) {
	return f.writeAt(ctx, data, off)
}

func (f *file) Read(ctx context.Context, dest []byte, off int64) (fuse.ReadResult, syscall.Errno) {
	data, e := f.readAt(ctx, len(dest), off)
	if e != 0 {
		return nil, e
	}
	return fuse.ReadResultData(data), 0
}

func (f *file) Flush(ctx context.Context) syscall.Errno { return f.wait() }

func (f *file) Fsync(ctx context.Context, flags uint32) syscall.Errno { return f.fsync(ctx) }

func (f *file) Release(ctx context.Context) syscall.Errno { return f.release() }
