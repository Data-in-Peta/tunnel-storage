// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package storage serves file operations for the shared folders. Each
// share lists the client IDs allowed to use it. Every path is resolved
// through os.Root, so requests cannot reach outside a share (including via
// "..", symlinks or absolute paths).
package storage

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log/slog"
	"math/rand/v2"
	"os"
	"path"
	"regexp"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/diskstats"
	"storage-tunnel/internal/identity"
	"storage-tunnel/internal/protocol"
)

type export struct {
	cfg   config.Share
	tag   string // replica tag of ReplicaID or ReplicaOf
	quota *usageCache

	log  *slog.Logger
	mu   sync.Mutex
	root *os.Root
	// checked is when root was last compared with what the path now names,
	// or when opening it last failed.
	checked time.Time
	// problem says why the folder cannot be served ("" = it can); a change
	// is logged once.
	problem string
	failErr error
}

// rootRecheck bounds how long requests keep going to a folder after a disk
// was mounted over it (or the folder was replaced), and how often a folder
// that cannot be served is tried again.
var rootRecheck = 2 * time.Second

// getRoot opens the share lazily so a folder that appears after startup
// (e.g. a disk mounted late) becomes available without a restart. A
// missing folder is created, but only on the disk it was shared from.
func (e *export) getRoot() (*os.Root, error) {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.root != nil {
		if time.Since(e.checked) < rootRecheck {
			return e.root, nil
		}
		e.checked = time.Now()
		now, errPath := os.Stat(e.cfg.Path)
		was, errRoot := e.root.Stat(".")
		if errPath == nil && errRoot == nil && os.SameFile(now, was) {
			return e.root, nil
		}
		e.log.Warn("shared folder changed (disk mounted or folder replaced); reopening", "share", e.cfg.Name, "path", e.cfg.Path)
		// Requests may still be using the old root; let them finish.
		old := e.root
		time.AfterFunc(time.Minute, func() { old.Close() })
		e.root = nil
	} else if e.failErr != nil && time.Since(e.checked) < rootRecheck {
		return nil, e.failErr
	}
	r, problem := e.open()
	if problem != "" {
		if problem != e.problem {
			e.log.Warn("shared folder cannot be served", "share", e.cfg.Name, "path", e.cfg.Path, "reason", problem)
		}
		e.problem, e.checked = problem, time.Now()
		e.failErr = protocol.Errorf(protocol.CodeUnavailable, "share %q is not accessible on the storage machine: %s", e.cfg.Name, problem)
		return nil, e.failErr
	}
	if e.problem != "" {
		e.log.Info("shared folder available again", "share", e.cfg.Name, "path", e.cfg.Path)
	}
	e.root, e.checked, e.problem, e.failErr = r, time.Now(), "", nil
	return r, nil
}

// open checks the folder is on its disk, creates it when missing and opens
// it. The returned problem is "" on success.
func (e *export) open() (*os.Root, string) {
	if want := e.cfg.Filesystem; want != "" {
		got, err := diskstats.Filesystem(e.cfg.Path)
		if err != nil {
			return nil, "cannot check its disk: " + err.Error()
		}
		if got != "" && got != want {
			return nil, fmt.Sprintf("waiting for its disk (%s); now %s", want, got)
		}
	}
	r, err := os.OpenRoot(e.cfg.Path)
	if errors.Is(err, fs.ErrNotExist) {
		if mkErr := os.MkdirAll(e.cfg.Path, 0o755); mkErr != nil {
			return nil, "missing and cannot be created: " + mkErr.Error()
		}
		e.log.Warn("created missing shared folder", "share", e.cfg.Name, "path", e.cfg.Path)
		r, err = os.OpenRoot(e.cfg.Path)
	}
	if err != nil {
		return nil, err.Error()
	}
	return r, ""
}

// Problem says why the folder cannot be served right now ("" = it can),
// trying to open it first.
func (e *export) Problem() string {
	if _, err := e.getRoot(); err == nil {
		return ""
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.problem
}

func (e *export) close() {
	e.mu.Lock()
	if e.root != nil {
		e.root.Close()
		e.root = nil
	}
	e.mu.Unlock()
	if e.quota != nil {
		e.quota.stop()
	}
}

// Service is safe for concurrent use; the transfer workers of many clients
// hit it from many streams at once.
type Service struct {
	handles *handleTable
	log     *slog.Logger

	mu      sync.RWMutex
	exports map[string]*export
	order   []string
	// replicas are folders that keep copies of another storage's folder,
	// keyed by that folder's replica tag.
	replicas map[string]*export

	noCompress atomic.Bool
}

// SetCompression lets clients compress requests and replies (default on);
// off keeps every transfer uncompressed.
func (s *Service) SetCompression(on bool) { s.noCompress.Store(!on) }

func New(shares []config.Share, log *slog.Logger) *Service {
	s := &Service{exports: map[string]*export{}, handles: newHandleTable(), log: log.With("component", "storage")}
	s.Update(shares)
	return s
}

// Update applies a changed share list (e.g. after "storage share"). Shares
// whose folder did not change keep their open state.
func (s *Service) Update(shares []config.Share) {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := map[string]*export{}
	for _, e := range s.exports {
		old[e.cfg.Name] = e
	}
	for _, e := range s.replicas {
		old[e.cfg.Name] = e
	}
	s.exports, s.order, s.replicas = map[string]*export{}, nil, map[string]*export{}
	for _, c := range shares {
		e, ok := old[c.Name]
		if ok && e.cfg.Path == c.Path && e.cfg.QuotaBytes == c.QuotaBytes {
			delete(old, c.Name)
			e.mu.Lock()
			if e.cfg.Filesystem != c.Filesystem {
				e.checked, e.failErr = time.Time{}, nil
			}
			e.cfg = c
			e.mu.Unlock()
		} else {
			e = &export{cfg: c, log: s.log}
			if c.QuotaBytes > 0 {
				e.quota = newUsageCache(c.Path, s.log)
			}
			e.getRoot()
		}
		e.tag = ""
		if id := c.ReplicaID + c.ReplicaOf; id != "" {
			e.tag = identity.NewReplicaKey(id).Tag()
		}
		if c.IsReplica() {
			s.replicas[e.tag] = e
			continue
		}
		s.exports[c.Name] = e
		s.order = append(s.order, c.Name)
	}
	for _, e := range old {
		e.close()
	}
}

// diskFullPercent is the disk usage from which a folder reports a problem.
const diskFullPercent = 95

// Problems lists what keeps folders from being served or soon will, one
// "<share>: <problem>" line each, sorted. Folders that cannot be served are
// tried again, so a disk that came back is picked up without a request.
func (s *Service) Problems() []string {
	s.mu.RLock()
	all := make([]*export, 0, len(s.exports)+len(s.replicas))
	for _, e := range s.exports {
		all = append(all, e)
	}
	for _, e := range s.replicas {
		all = append(all, e)
	}
	s.mu.RUnlock()
	var out []string
	for _, e := range all {
		e.mu.Lock()
		name, path := e.cfg.Name, e.cfg.Path
		e.mu.Unlock()
		if p := e.Problem(); p != "" {
			out = append(out, name+": "+p)
			continue
		}
		if e.quota != nil {
			continue
		}
		if u, err := diskstats.Get(path); err == nil && u.Total > 0 {
			if used := 100 - u.Avail*100/u.Total; used >= diskFullPercent {
				out = append(out, fmt.Sprintf("%s: disk %d%% full (%s free)", name, used, humanBytes(u.Avail)))
			}
		}
	}
	sort.Strings(out)
	return out
}

func humanBytes(n uint64) string {
	const unit = 1024
	if n < unit {
		return fmt.Sprintf("%d B", n)
	}
	div, exp := uint64(unit), 0
	for m := n / unit; m >= unit; m /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %ciB", float64(n)/float64(div), "KMGTPE"[exp])
}

// CloseHandles closes every open file, e.g. when the server session ends.
func (s *Service) CloseHandles() int { return s.handles.closeAll() }

func (s *Service) Close() {
	s.CloseHandles()
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, e := range s.exports {
		e.close()
	}
	for _, e := range s.replicas {
		e.close()
	}
}

// export looks up a share the client is granted. Shares the client may not
// use look the same as missing ones.
func (s *Service) export(peer protocol.Peer, name string, write bool) (*export, *os.Root, error) {
	s.mu.RLock()
	if rx, ok := s.replicas[name]; ok {
		// The server only routes clients that may write to the original
		// folder; which operations are allowed is checked in handle.
		s.mu.RUnlock()
		r, err := rx.getRoot()
		return rx, r, err
	}
	e, ok := s.exports[name]
	var cfg config.Share
	if ok {
		cfg = e.cfg
	}
	s.mu.RUnlock()
	if !ok {
		return nil, nil, protocol.Errorf(protocol.CodeNotExist, "no share named %q", name)
	}
	g := cfg.Grant(peer.ClientID)
	if g == nil {
		return nil, nil, protocol.Errorf(protocol.CodeNotExist, "no share named %q", name)
	}
	if write && (cfg.ReadOnly || g.ReadOnly) {
		return nil, nil, protocol.Errorf(protocol.CodeReadOnly, "share %q is read-only", name)
	}
	r, err := e.getRoot()
	return e, r, err
}

// readOnlyFor reports whether the client may only read the share.
func readOnlyFor(cfg config.Share, clientID string) bool {
	g := cfg.Grant(clientID)
	return cfg.ReadOnly || g == nil || g.ReadOnly
}

// cleanPath turns a client path into a path relative to the export root.
func cleanPath(p string) (string, error) {
	if strings.ContainsRune(p, 0) {
		return "", protocol.Errorf(protocol.CodeInvalid, "path contains NUL")
	}
	if runtime.GOOS == "windows" && strings.ContainsAny(p, `\:*?"<>|`) {
		return "", protocol.Errorf(protocol.CodeInvalid, "path %q contains characters not allowed on Windows", p)
	}
	c := path.Clean("/" + p)
	if c == "/" {
		return ".", nil
	}
	return c[1:], nil
}

// Handle answers one request. Errors are mapped to portable codes.
func (s *Service) Handle(ctx context.Context, req protocol.Message) (protocol.Message, error) {
	resp, err := s.handle(ctx, req)
	if err != nil {
		var re *protocol.RemoteError
		if !errors.As(err, &re) {
			err = &protocol.RemoteError{Code: codeFor(err), Message: err.Error()}
		}
		return nil, err
	}
	return resp, nil
}

// OnEvent handles notifications from the relay.
func (s *Service) OnEvent(m protocol.Message) {
	if g, ok := m.(*protocol.ClientGone); ok {
		if n := s.handles.closeOwner(g.ClientID); n > 0 {
			s.log.Info("closed files left open by a disconnected client", "client", g.ClientID, "files", n)
		}
	}
}

func (s *Service) handle(ctx context.Context, req protocol.Message) (protocol.Message, error) {
	peer := protocol.PeerFrom(ctx)
	client := handleOwner{peer.Session, peer.ClientID}
	if name, ok := exportOf(req); ok && s.isReplica(name) {
		if err := replicaAllows(req); err != nil {
			return nil, err
		}
	}
	switch m := req.(type) {
	case *protocol.ListExports:
		resp := &protocol.ListExportsResp{}
		if !s.noCompress.Load() {
			resp.Features = []string{protocol.FeatureZstd}
		}
		s.mu.RLock()
		for _, name := range s.order {
			cfg := s.exports[name].cfg
			if g := cfg.Grant(peer.ClientID); g != nil {
				resp.Exports = append(resp.Exports, protocol.ExportInfo{Name: name, ReadOnly: readOnlyFor(cfg, peer.ClientID),
					Drive: g.Drive, ReplicaTag: s.exports[name].tag})
			}
		}
		s.mu.RUnlock()
		return resp, nil
	case *protocol.StatFS:
		return s.statFS(peer, m)
	case *protocol.Stat:
		_, r, p, err := s.resolve(peer, m.Export, m.Path, false)
		if err != nil {
			return nil, err
		}
		fi, err := r.Stat(p)
		if err != nil {
			return nil, err
		}
		return &protocol.StatResp{Attr: attrOf(fi)}, nil
	case *protocol.ReadDir:
		return s.readDir(peer, m)
	case *protocol.Open:
		return s.open(peer, m)
	case *protocol.Read:
		return s.read(client, m)
	case *protocol.Write:
		return s.write(client, m)
	case *protocol.Close:
		return &protocol.OK{}, s.handles.close(client, m.Handle)
	case *protocol.Fsync:
		h, err := s.handles.get(client, m.Handle)
		if err != nil {
			return nil, err
		}
		return &protocol.OK{}, h.f.Sync()
	case *protocol.Mkdir:
		_, r, p, err := s.resolve(peer, m.Export, m.Path, true)
		if err != nil {
			return nil, err
		}
		return &protocol.OK{}, r.Mkdir(p, permOr(m.Mode, 0o755))
	case *protocol.Remove:
		return s.remove(peer, m.Export, m.Path, false)
	case *protocol.Rmdir:
		return s.remove(peer, m.Export, m.Path, true)
	case *protocol.Rename:
		return s.rename(peer, m)
	case *protocol.SetAttr:
		return s.setAttr(peer, m)
	case *protocol.PutFile:
		return s.putFile(peer, m)
	case *protocol.GetFile:
		return s.getFile(peer, m)
	}
	return nil, protocol.Errorf(protocol.CodeUnsupported, "message type %d", req.Type())
}

func (s *Service) isReplica(name string) bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	_, ok := s.replicas[name]
	return ok
}

// exportOf returns the folder a path request addresses.
func exportOf(req protocol.Message) (string, bool) {
	switch m := req.(type) {
	case *protocol.StatFS:
		return m.Export, true
	case *protocol.Stat:
		return m.Export, true
	case *protocol.ReadDir:
		return m.Export, true
	case *protocol.Open:
		return m.Export, true
	case *protocol.Mkdir:
		return m.Export, true
	case *protocol.Remove:
		return m.Export, true
	case *protocol.Rmdir:
		return m.Export, true
	case *protocol.Rename:
		return m.Export, true
	case *protocol.SetAttr:
		return m.Export, true
	case *protocol.PutFile:
		return m.Export, true
	case *protocol.GetFile:
		return m.Export, true
	}
	return "", false
}

// tempName matches the temporary names uploads write before renaming:
// .<name>.st-<8 hex>.tmp
var tempName = regexp.MustCompile(`^\.(.+)\.st-[0-9a-f]{8}\.tmp$`)

// replicaAllows lets a replica folder only gain files and folders: create,
// write, set times/modes and the temporary-file steps of an upload. Deletes,
// renames and reading file contents are refused.
func replicaAllows(req protocol.Message) error {
	deny := func(what string) error {
		return protocol.Errorf(protocol.CodePermission, "replica folder: %s is not allowed (only creating and writing files and folders)", what)
	}
	switch m := req.(type) {
	case *protocol.StatFS, *protocol.Stat, *protocol.Mkdir, *protocol.SetAttr, *protocol.PutFile:
		return nil
	case *protocol.Open:
		if m.Flags&protocol.OpenAccMask != protocol.OpenWrite {
			return deny("reading")
		}
		return nil
	case *protocol.Remove:
		if tempName.MatchString(path.Base(m.Path)) {
			return nil
		}
		return deny("deleting")
	case *protocol.Rename:
		sub := tempName.FindStringSubmatch(path.Base(m.OldPath))
		if sub != nil && path.Clean("/"+m.NewPath) == path.Join("/", path.Dir(m.OldPath), sub[1]) {
			return nil
		}
		return deny("renaming")
	case *protocol.Rmdir:
		return deny("deleting")
	case *protocol.ReadDir, *protocol.GetFile:
		return deny("reading")
	}
	return deny(fmt.Sprintf("request %d", req.Type()))
}

func (s *Service) resolve(peer protocol.Peer, exportName, p string, write bool) (*export, *os.Root, string, error) {
	e, r, err := s.export(peer, exportName, write)
	if err != nil {
		return nil, nil, "", err
	}
	cp, err := cleanPath(p)
	if err != nil {
		return nil, nil, "", err
	}
	if write && cp == "." {
		return nil, nil, "", protocol.Errorf(protocol.CodePermission, "cannot modify the share root")
	}
	return e, r, cp, nil
}

func permOr(mode uint32, def fs.FileMode) fs.FileMode {
	if p := fs.FileMode(mode).Perm(); p != 0 {
		return p
	}
	return def
}

func (s *Service) statFS(peer protocol.Peer, m *protocol.StatFS) (protocol.Message, error) {
	e, _, err := s.export(peer, m.Export, false)
	if err != nil {
		return nil, err
	}
	u, err := diskstats.Get(e.cfg.Path)
	if err != nil {
		return nil, err
	}
	if q := e.cfg.QuotaBytes; q > 0 {
		used := e.quota.used()
		free := uint64(0)
		if used < q {
			free = q - used
		}
		u.Total = q
		u.Free = min(free, u.Free)
		u.Avail = min(free, u.Avail)
	}
	if !e.cfg.IsReplica() && readOnlyFor(e.cfg, peer.ClientID) {
		u.Avail = 0
	}
	return &protocol.StatFSResp{
		TotalBytes: u.Total, FreeBytes: u.Free, AvailBytes: u.Avail,
		TotalFiles: u.Files, FreeFiles: u.FilesFree,
		BlockSize: u.BlockSize, NameMax: u.NameMax,
	}, nil
}

// readDirBudget keeps a ReadDir page well under the frame size limit.
const readDirBudget = 768 << 10

func (s *Service) readDir(peer protocol.Peer, m *protocol.ReadDir) (protocol.Message, error) {
	_, r, p, err := s.resolve(peer, m.Export, m.Path, false)
	if err != nil {
		return nil, err
	}
	d, err := r.Open(p)
	if err != nil {
		return nil, err
	}
	defer d.Close()
	ents, err := d.ReadDir(-1)
	if err != nil {
		return nil, err
	}
	sort.Slice(ents, func(i, j int) bool { return ents[i].Name() < ents[j].Name() })

	resp := &protocol.ReadDirResp{}
	size := 0
	for i := int(m.Offset); i < len(ents); i++ {
		ent := ents[i]
		fi, err := ent.Info()
		if err != nil {
			continue // removed while listing
		}
		if fi.Mode()&fs.ModeSymlink != 0 {
			// Show the target; skip links that dangle or leave the export.
			if fi, err = r.Stat(path.Join(p, ent.Name())); err != nil {
				continue
			}
		}
		size += protocol.DirEntryWireSize + len(ent.Name())
		if size > readDirBudget && len(resp.Entries) > 0 {
			resp.More = true
			break
		}
		resp.Entries = append(resp.Entries, protocol.DirEntry{Name: ent.Name(), Attr: attrOf(fi)})
	}
	return resp, nil
}

func (s *Service) open(peer protocol.Peer, m *protocol.Open) (protocol.Message, error) {
	acc := m.Flags & protocol.OpenAccMask
	write := acc != protocol.OpenRead || m.Flags&(protocol.OpenCreate|protocol.OpenTruncate|protocol.OpenAppend) != 0
	_, r, p, err := s.resolve(peer, m.Export, m.Path, write)
	if err != nil {
		return nil, err
	}
	var flags int
	switch acc {
	case protocol.OpenRead:
		flags = os.O_RDONLY
	case protocol.OpenWrite:
		flags = os.O_WRONLY
	case protocol.OpenReadWrite:
		flags = os.O_RDWR
	default:
		return nil, protocol.Errorf(protocol.CodeInvalid, "bad access mode %d", acc)
	}
	if m.Flags&protocol.OpenCreate != 0 {
		flags |= os.O_CREATE
	}
	if m.Flags&protocol.OpenExclusive != 0 {
		flags |= os.O_EXCL
	}
	if m.Flags&protocol.OpenTruncate != 0 {
		flags |= os.O_TRUNC
	}
	f, err := r.OpenFile(p, flags, permOr(m.Mode, 0o644))
	if err != nil {
		return nil, err
	}
	fi, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	h, err := s.handles.add(&openFile{
		f:        f,
		owner:    handleOwner{peer.Session, peer.ClientID},
		writable: acc != protocol.OpenRead,
		append:   m.Flags&protocol.OpenAppend != 0,
	})
	if err != nil {
		f.Close()
		return nil, err
	}
	return &protocol.OpenResp{Handle: h, Attr: attrOf(fi)}, nil
}

func (s *Service) read(client handleOwner, m *protocol.Read) (protocol.Message, error) {
	h, err := s.handles.get(client, m.Handle)
	if err != nil {
		return nil, err
	}
	if m.Size > protocol.MaxIOSize {
		return nil, protocol.Errorf(protocol.CodeInvalid, "read of %d bytes exceeds limit", m.Size)
	}
	buf := make([]byte, m.Size)
	n, err := h.f.ReadAt(buf, m.Offset)
	if err != nil && !errors.Is(err, io.EOF) {
		return nil, err
	}
	return &protocol.ReadResp{Data: buf[:n], EOF: errors.Is(err, io.EOF)}, nil
}

func (s *Service) write(client handleOwner, m *protocol.Write) (protocol.Message, error) {
	h, err := s.handles.get(client, m.Handle)
	if err != nil {
		return nil, err
	}
	if !h.writable {
		return nil, protocol.Errorf(protocol.CodeBadHandle, "file not open for writing")
	}
	var n int
	if h.append {
		h.appendMu.Lock()
		n, err = h.f.Write(m.Data)
		h.appendMu.Unlock()
	} else {
		n, err = h.f.WriteAt(m.Data, m.Offset)
	}
	if err != nil {
		return nil, err
	}
	return &protocol.WriteResp{Written: uint32(n)}, nil
}

func (s *Service) remove(peer protocol.Peer, exportName, p string, dir bool) (protocol.Message, error) {
	_, r, cp, err := s.resolve(peer, exportName, p, true)
	if err != nil {
		return nil, err
	}
	fi, err := r.Lstat(cp)
	if err != nil {
		return nil, err
	}
	switch {
	case dir && !fi.IsDir():
		return nil, protocol.Errorf(protocol.CodeNotDir, "%s", p)
	case !dir && fi.IsDir():
		return nil, protocol.Errorf(protocol.CodeIsDir, "%s", p)
	}
	return &protocol.OK{}, r.Remove(cp)
}

func (s *Service) rename(peer protocol.Peer, m *protocol.Rename) (protocol.Message, error) {
	_, r, oldP, err := s.resolve(peer, m.Export, m.OldPath, true)
	if err != nil {
		return nil, err
	}
	newP, err := cleanPath(m.NewPath)
	if err != nil {
		return nil, err
	}
	if newP == "." {
		return nil, protocol.Errorf(protocol.CodePermission, "cannot replace the export root")
	}
	if !m.Replace {
		if _, err := r.Lstat(newP); err == nil {
			return nil, protocol.Errorf(protocol.CodeExist, "%s", m.NewPath)
		}
	}
	return &protocol.OK{}, r.Rename(oldP, newP)
}

func (s *Service) setAttr(peer protocol.Peer, m *protocol.SetAttr) (protocol.Message, error) {
	_, r, p, err := s.resolve(peer, m.Export, m.Path, true)
	if err != nil {
		return nil, err
	}
	if m.Valid&protocol.SetSize != 0 {
		f, err := r.OpenFile(p, os.O_WRONLY, 0)
		if err != nil {
			return nil, err
		}
		err = f.Truncate(int64(m.Size))
		if cerr := f.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			return nil, err
		}
	}
	if m.Valid&protocol.SetMode != 0 {
		if err := r.Chmod(p, fs.FileMode(m.Mode).Perm()); err != nil {
			return nil, err
		}
	}
	if m.Valid&(protocol.SetATime|protocol.SetMTime) != 0 {
		var at, mt time.Time // zero leaves the time unchanged
		if m.Valid&protocol.SetATime != 0 {
			at = time.Unix(0, m.ATime)
		}
		if m.Valid&protocol.SetMTime != 0 {
			mt = time.Unix(0, m.MTime)
		}
		if err := r.Chtimes(p, at, mt); err != nil {
			return nil, err
		}
	}
	return &protocol.OK{}, nil
}

func (s *Service) putFile(peer protocol.Peer, m *protocol.PutFile) (protocol.Message, error) {
	if len(m.Data) > protocol.MaxIOSize {
		return nil, protocol.Errorf(protocol.CodeInvalid, "file of %d bytes exceeds the single-request limit", len(m.Data))
	}
	_, r, p, err := s.resolve(peer, m.Export, m.Path, true)
	if err != nil {
		return nil, err
	}
	tmp := path.Join(path.Dir(p), fmt.Sprintf(".%s.st-%08x.tmp", path.Base(p), rand.Uint32()))
	f, err := r.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL, permOr(m.Mode, 0o644))
	if err != nil {
		return nil, err
	}
	_, err = f.Write(m.Data)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err == nil && m.MTime != 0 {
		mt := time.Unix(0, m.MTime)
		err = r.Chtimes(tmp, mt, mt)
	}
	if err == nil {
		err = r.Rename(tmp, p)
	}
	if err != nil {
		r.Remove(tmp)
		return nil, err
	}
	return &protocol.OK{}, nil
}

func (s *Service) getFile(peer protocol.Peer, m *protocol.GetFile) (protocol.Message, error) {
	_, r, p, err := s.resolve(peer, m.Export, m.Path, false)
	if err != nil {
		return nil, err
	}
	f, err := r.Open(p)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	resp := &protocol.GetFileResp{Attr: attrOf(fi)}
	limit := int64(min(m.MaxSize, protocol.MaxIOSize))
	if !fi.Mode().IsRegular() || fi.Size() > limit {
		return resp, nil
	}
	// Read one byte more than expected to notice a file that grew; the
	// client then falls back to reading it in chunks.
	buf := make([]byte, fi.Size()+1)
	n, err := io.ReadFull(f, buf)
	if err != nil && !errors.Is(err, io.ErrUnexpectedEOF) && !errors.Is(err, io.EOF) {
		return nil, err
	}
	if int64(n) > fi.Size() {
		return resp, nil
	}
	resp.Data, resp.Complete = buf[:n], true
	resp.Attr.Size = uint64(n)
	return resp, nil
}

func attrOf(fi fs.FileInfo) protocol.Attr {
	a := protocol.Attr{
		Size:  uint64(fi.Size()),
		Mode:  uint32(fi.Mode()),
		MTime: fi.ModTime().UnixNano(),
	}
	if fi.IsDir() {
		a.Size = 0
	}
	sysAttr(fi, &a)
	if a.ATime == 0 {
		a.ATime = a.MTime
	}
	if a.CTime == 0 {
		a.CTime = a.MTime
	}
	return a
}

func codeFor(err error) protocol.ErrCode {
	if c, ok := osCode(err); ok {
		return c
	}
	if strings.Contains(err.Error(), "path escapes from parent") {
		return protocol.CodePermission
	}
	if c := protocol.CodeOf(err); c != protocol.CodeUnknown {
		return c
	}
	return protocol.CodeIO
}

var errTooManyHandles = fmt.Errorf("too many open files on the storage machine")

// Announcement describes cfg to the server: shared folders with their
// clients and replica claims, replica folders, encryption and settings.
// Claims are signed with keys derived from the secret replica IDs, which
// never leave this machine.
func Announcement(cfg *config.Storage, agentID string) *protocol.Announce {
	a := &protocol.Announce{Name: cfg.Name, Clients: cfg.ClientIDs(), Encrypt: cfg.Encrypt,
		Settings: []string{
			"connections=" + fmt.Sprint(cfg.Server.Connections),
			"heartbeat=" + cfg.Server.Heartbeat.String(),
			"transport=" + string(cfg.Server.Transport),
			"compression=" + map[bool]string{true: "on", false: "off"}[cfg.CompressionEnabled()],
		}}
	claim := func(id string, role byte) protocol.ReplicaClaim {
		k := identity.NewReplicaKey(id)
		return protocol.ReplicaClaim{Tag: k.Tag(), Key: k.Public(), Proof: k.Prove(role, agentID)}
	}
	for _, sh := range cfg.Shares {
		if sh.IsReplica() {
			a.Replicas = append(a.Replicas, claim(sh.ReplicaOf, identity.ReplicaHolderRole))
			continue
		}
		as := protocol.AnnouncedShare{Name: sh.Name, ReadOnly: sh.ReadOnly, AllowedReplicas: sh.ReplicaAllow}
		if sh.ReplicaID != "" {
			as.Replica = claim(sh.ReplicaID, identity.ReplicaOwnerRole)
		}
		for _, g := range sh.Clients {
			if !sh.ReadOnly && !g.ReadOnly {
				as.Clients = append(as.Clients, g.ID)
			}
		}
		a.Shares = append(a.Shares, as)
	}
	return a
}
