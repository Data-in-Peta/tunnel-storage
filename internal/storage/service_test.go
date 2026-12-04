// Organization: Data in Peta
// Author: Arpana Shrivastva

package storage

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/diskstats"
	"storage-tunnel/internal/logging"
	"storage-tunnel/internal/protocol"
)

const (
	alice = "AAAA-AAAA-AAAA-AAAA-AAAA"
	bob   = "BBBB-BBBB-BBBB-BBBB-BBBB"
	eve   = "EEEE-EEEE-EEEE-EEEE-EEEE"
)

// newService shares one folder as "data" with alice and bob (sessions 1 and 2).
func newService(t *testing.T, readOnly bool) (*Service, string) {
	t.Helper()
	root := t.TempDir()
	svc := New([]config.Share{{Name: "data", Path: root, ReadOnly: readOnly,
		Clients: []config.Grant{{ID: alice}, {ID: bob}}}}, logging.Discard())
	t.Cleanup(svc.Close)
	return svc, root
}

var sessionIDs = map[uint64]string{1: alice, 2: bob, 3: eve}

func call(svc *Service, session uint64, req protocol.Message) (protocol.Message, error) {
	return callAs(svc, session, sessionIDs[session], req)
}

func callAs(svc *Service, session uint64, id string, req protocol.Message) (protocol.Message, error) {
	return svc.Handle(protocol.WithPeer(context.Background(), protocol.Peer{Session: session, ClientID: id}), req)
}

func code(err error) protocol.ErrCode {
	var re *protocol.RemoteError
	if errors.As(err, &re) {
		return re.Code
	}
	return protocol.CodeOK
}

func TestPathsStayInsideExport(t *testing.T) {
	svc, root := newService(t, false)
	outside := t.TempDir()
	os.WriteFile(filepath.Join(outside, "secret"), []byte("x"), 0o600)
	if runtime.GOOS != "windows" {
		os.Symlink(outside, filepath.Join(root, "escape"))
	}
	for _, p := range []string{"../secret", "/../../secret", "escape/secret"} {
		_, err := call(svc, 1, &protocol.Open{Export: "data", Path: p, Flags: protocol.OpenRead})
		if err == nil {
			t.Errorf("open %q succeeded; must stay inside the export", p)
		}
	}
	// ".." is clamped at the root, so this is just "secret" inside the export.
	_, err := call(svc, 1, &protocol.Stat{Export: "data", Path: "../../secret"})
	if code(err) != protocol.CodeNotExist {
		t.Errorf("stat ../../secret: %v", err)
	}
}

func TestFileLifecycle(t *testing.T) {
	svc, root := newService(t, false)
	must := func(m protocol.Message, err error) protocol.Message {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return m
	}
	must(call(svc, 1, &protocol.Mkdir{Export: "data", Path: "dir"}))
	o := must(call(svc, 1, &protocol.Open{Export: "data", Path: "dir/f.txt",
		Flags: protocol.OpenReadWrite | protocol.OpenCreate, Mode: 0o644})).(*protocol.OpenResp)
	must(call(svc, 1, &protocol.Write{Handle: o.Handle, Offset: 0, Data: []byte("hello world")}))
	r := must(call(svc, 1, &protocol.Read{Handle: o.Handle, Offset: 6, Size: 100})).(*protocol.ReadResp)
	if string(r.Data) != "world" || !r.EOF {
		t.Fatalf("read = %q eof=%v", r.Data, r.EOF)
	}
	must(call(svc, 1, &protocol.Close{Handle: o.Handle}))
	must(call(svc, 1, &protocol.Rename{Export: "data", OldPath: "dir/f.txt", NewPath: "dir/g.txt"}))
	must(call(svc, 1, &protocol.SetAttr{Export: "data", Path: "dir/g.txt", Valid: protocol.SetSize, Size: 5}))
	if b, _ := os.ReadFile(filepath.Join(root, "dir", "g.txt")); string(b) != "hello" {
		t.Fatalf("after truncate: %q", b)
	}

	_, err := call(svc, 1, &protocol.Rmdir{Export: "data", Path: "dir"})
	if code(err) != protocol.CodeNotEmpty {
		t.Fatalf("rmdir non-empty: %v", err)
	}
	_, err = call(svc, 1, &protocol.Remove{Export: "data", Path: "dir"})
	if code(err) != protocol.CodeIsDir {
		t.Fatalf("remove dir: %v", err)
	}
	must(call(svc, 1, &protocol.Remove{Export: "data", Path: "dir/g.txt"}))
	must(call(svc, 1, &protocol.Rmdir{Export: "data", Path: "dir"}))
	_, err = call(svc, 1, &protocol.Stat{Export: "data", Path: "dir"})
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("stat removed dir: %v", err)
	}
}

func TestHandlesBelongToTheirClient(t *testing.T) {
	svc, root := newService(t, false)
	os.WriteFile(filepath.Join(root, "f"), []byte("abc"), 0o644)
	resp, err := call(svc, 1, &protocol.Open{Export: "data", Path: "f", Flags: protocol.OpenRead})
	if err != nil {
		t.Fatal(err)
	}
	h := resp.(*protocol.OpenResp).Handle
	if _, err := call(svc, 2, &protocol.Read{Handle: h, Size: 3}); code(err) != protocol.CodeBadHandle {
		t.Fatalf("client 2 used client 1's handle: %v", err)
	}
	svc.OnEvent(&protocol.ClientGone{ClientID: 1})
	if _, err := call(svc, 1, &protocol.Read{Handle: h, Size: 3}); code(err) != protocol.CodeBadHandle {
		t.Fatalf("handle survived ClientGone: %v", err)
	}
}

func TestReadOnlyExport(t *testing.T) {
	svc, root := newService(t, true)
	os.WriteFile(filepath.Join(root, "f"), []byte("abc"), 0o644)
	for _, req := range []protocol.Message{
		&protocol.Open{Export: "data", Path: "f", Flags: protocol.OpenWrite},
		&protocol.Open{Export: "data", Path: "new", Flags: protocol.OpenRead | protocol.OpenCreate},
		&protocol.Mkdir{Export: "data", Path: "d"},
		&protocol.Remove{Export: "data", Path: "f"},
		&protocol.Rename{Export: "data", OldPath: "f", NewPath: "g"},
		&protocol.PutFile{Export: "data", Path: "f", Data: []byte("x")},
	} {
		if _, err := call(svc, 1, req); code(err) != protocol.CodeReadOnly {
			t.Errorf("%T on read-only export: %v", req, err)
		}
	}
	if _, err := call(svc, 1, &protocol.Open{Export: "data", Path: "f", Flags: protocol.OpenRead}); err != nil {
		t.Errorf("read on read-only export: %v", err)
	}
	r, err := call(svc, 1, &protocol.StatFS{Export: "data"})
	if err != nil || r.(*protocol.StatFSResp).AvailBytes != 0 {
		t.Errorf("read-only statfs should report 0 available: %v %+v", err, r)
	}
}

func TestReadDirPaging(t *testing.T) {
	svc, root := newService(t, false)
	long := fmt.Sprintf("%0200d", 0)
	const n = 5000 // ~1.2 MB of names: needs more than one page
	for i := range n {
		os.WriteFile(filepath.Join(root, fmt.Sprintf("%s-%05d", long, i)), nil, 0o644)
	}
	var got []protocol.DirEntry
	pages := 0
	for {
		r, err := call(svc, 1, &protocol.ReadDir{Export: "data", Path: "/", Offset: uint32(len(got))})
		if err != nil {
			t.Fatal(err)
		}
		page := r.(*protocol.ReadDirResp)
		got = append(got, page.Entries...)
		pages++
		if !page.More {
			break
		}
	}
	if len(got) != n || pages < 2 {
		t.Fatalf("got %d entries in %d pages", len(got), pages)
	}
}

func TestStatFSReportsDisk(t *testing.T) {
	svc, _ := newService(t, false)
	r, err := call(svc, 1, &protocol.StatFS{Export: "data"})
	if err != nil {
		t.Fatal(err)
	}
	st := r.(*protocol.StatFSResp)
	if st.TotalBytes == 0 || st.AvailBytes > st.TotalBytes {
		t.Fatalf("implausible statfs %+v", st)
	}
}

func TestUngrantedClientSeesNothing(t *testing.T) {
	svc, root := newService(t, false)
	os.WriteFile(filepath.Join(root, "f"), []byte("abc"), 0o644)
	if _, err := call(svc, 3, &protocol.Stat{Export: "data", Path: "f"}); code(err) != protocol.CodeNotExist {
		t.Fatalf("ungranted client stat: %v", err)
	}
	r, err := call(svc, 3, &protocol.ListExports{})
	if err != nil || len(r.(*protocol.ListExportsResp).Exports) != 0 {
		t.Fatalf("ungranted client lists shares: %v %+v", err, r)
	}
	r, err = call(svc, 1, &protocol.ListExports{})
	if err != nil || len(r.(*protocol.ListExportsResp).Exports) != 1 {
		t.Fatalf("granted client: %v %+v", err, r)
	}
}

func TestCompressionCanBeTurnedOff(t *testing.T) {
	svc, _ := newService(t, false)
	features := func() []string {
		r, err := call(svc, 1, &protocol.ListExports{})
		if err != nil {
			t.Fatal(err)
		}
		return r.(*protocol.ListExportsResp).Features
	}
	if f := features(); len(f) != 1 || f[0] != protocol.FeatureZstd {
		t.Fatalf("default features %v", f)
	}
	svc.SetCompression(false)
	if f := features(); len(f) != 0 {
		t.Fatalf("compression off but storage offers %v", f)
	}
}

func TestPerClientReadOnlyGrant(t *testing.T) {
	root := t.TempDir()
	svc := New([]config.Share{{Name: "data", Path: root,
		Clients: []config.Grant{{ID: alice}, {ID: bob, ReadOnly: true}}}}, logging.Discard())
	defer svc.Close()
	if _, err := call(svc, 1, &protocol.Mkdir{Export: "data", Path: "a"}); err != nil {
		t.Fatalf("read-write client: %v", err)
	}
	if _, err := call(svc, 2, &protocol.Mkdir{Export: "data", Path: "b"}); code(err) != protocol.CodeReadOnly {
		t.Fatalf("read-only client: %v", err)
	}
	// Revoking alice takes effect immediately.
	svc.Update([]config.Share{{Name: "data", Path: root, Clients: []config.Grant{{ID: bob}}}})
	if _, err := call(svc, 1, &protocol.Stat{Export: "data", Path: "a"}); code(err) != protocol.CodeNotExist {
		t.Fatalf("revoked client: %v", err)
	}
}

func TestWholeFilePutAndGet(t *testing.T) {
	svc, root := newService(t, false)
	os.WriteFile(filepath.Join(root, "f"), []byte("old contents that are longer"), 0o644)
	mtime := int64(1_700_000_000_000_000_000)
	if _, err := call(svc, 1, &protocol.PutFile{Export: "data", Path: "f", Mode: 0o640, MTime: mtime, Data: []byte("new")}); err != nil {
		t.Fatal(err)
	}
	if b, _ := os.ReadFile(filepath.Join(root, "f")); string(b) != "new" {
		t.Fatalf("after put: %q", b)
	}
	if ents, _ := os.ReadDir(root); len(ents) != 1 {
		t.Fatalf("temporary files left behind: %v", ents)
	}
	r, err := call(svc, 1, &protocol.GetFile{Export: "data", Path: "f", MaxSize: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	g := r.(*protocol.GetFileResp)
	if !g.Complete || string(g.Data) != "new" || g.Attr.MTime != mtime || g.Attr.Size != 3 {
		t.Fatalf("get = %+v", g)
	}
	// Too large for one request: attributes only, the client reads chunks.
	r, err = call(svc, 1, &protocol.GetFile{Export: "data", Path: "f", MaxSize: 2})
	if err != nil || r.(*protocol.GetFileResp).Complete || r.(*protocol.GetFileResp).Attr.Size != 3 {
		t.Fatalf("get with small limit = %+v, %v", r, err)
	}
	if _, err := call(svc, 1, &protocol.PutFile{Export: "data", Path: "missing/f", Data: []byte("x")}); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("put into a missing folder: %v", err)
	}
	if _, err := call(svc, 1, &protocol.PutFile{Export: "data", Path: "../escape", Data: []byte("x")}); err == nil {
		if _, serr := os.Stat(filepath.Join(filepath.Dir(root), "escape")); serr == nil {
			t.Fatal("put escaped the export")
		}
	}
}

func TestMissingFolderIsCreatedAndRemountsFollowed(t *testing.T) {
	defer func(d time.Duration) { rootRecheck = d }(rootRecheck)
	rootRecheck = 0
	path := filepath.Join(t.TempDir(), "disk", "metadata")
	svc := New([]config.Share{{Name: "data", Path: path, Clients: []config.Grant{{ID: alice}}}}, logging.Discard())
	t.Cleanup(svc.Close)
	if st, err := os.Stat(path); err != nil || !st.IsDir() {
		t.Fatalf("missing shared folder not created: %v", err)
	}
	if _, err := call(svc, 1, &protocol.PutFile{Export: "data", Path: "local", Data: []byte("x")}); err != nil {
		t.Fatal(err)
	}

	// Another folder takes the path, as when a disk is mounted over it.
	os.Rename(path, path+".hidden")
	os.Mkdir(path, 0o755)
	os.WriteFile(filepath.Join(path, "mounted"), []byte("y"), 0o644)
	if _, err := call(svc, 1, &protocol.Stat{Export: "data", Path: "mounted"}); err != nil {
		t.Fatalf("requests still go to the old folder: %v", err)
	}
	if _, err := call(svc, 1, &protocol.Stat{Export: "data", Path: "local"}); code(err) != protocol.CodeNotExist {
		t.Fatalf("old folder still visible: %v", err)
	}

	// Removed while running: created again on the next request.
	os.RemoveAll(path)
	if _, err := call(svc, 1, &protocol.PutFile{Export: "data", Path: "again", Data: []byte("z")}); err != nil {
		t.Fatalf("put after the folder vanished: %v", err)
	}
	if b, _ := os.ReadFile(filepath.Join(path, "again")); string(b) != "z" {
		t.Fatalf("file not in the recreated folder: %q", b)
	}
}

func TestFolderWaitsForItsDisk(t *testing.T) {
	defer func(d time.Duration) { rootRecheck = d }(rootRecheck)
	rootRecheck = 0
	path := filepath.Join(t.TempDir(), "metadata")
	here, err := diskstats.Filesystem(path)
	if err != nil || here == "" {
		t.Skip("filesystem identity not available:", err)
	}
	sh := config.Share{Name: "data", Path: path, Clients: []config.Grant{{ID: alice}},
		Filesystem: "nfs4 10.0.0.5:/vol on /var/lib/raw"}
	svc := New([]config.Share{sh}, logging.Discard())
	t.Cleanup(svc.Close)
	if _, err := os.Stat(path); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("folder created on the wrong disk: %v", err)
	}
	if _, err := call(svc, 1, &protocol.PutFile{Export: "data", Path: "f", Data: []byte("x")}); code(err) != protocol.CodeUnavailable {
		t.Fatalf("write while the disk is missing: %v", err)
	}
	if p := svc.Problems(); len(p) != 1 || !strings.Contains(p[0], "waiting for its disk") {
		t.Fatalf("problems = %q", p)
	}

	sh.Filesystem = here // the disk is back
	svc.Update([]config.Share{sh})
	if p := svc.Problems(); len(p) != 0 {
		t.Fatalf("problems after the disk came back = %q", p)
	}
	if _, err := call(svc, 1, &protocol.PutFile{Export: "data", Path: "f", Data: []byte("x")}); err != nil {
		t.Fatal(err)
	}
}
