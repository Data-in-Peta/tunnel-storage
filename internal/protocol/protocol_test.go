// Organization: Data in Peta
// Author: Arpana Shrivastva

package protocol

import (
	"bytes"
	"errors"
	"io/fs"
	"reflect"
	"testing"
)

func TestRoundTripAllMessages(t *testing.T) {
	attr := Attr{Size: 42, Mode: uint32(fs.ModeDir | 0o755), ATime: 1, MTime: 2, CTime: 3, Ino: 9}
	msgs := []Message{
		&Hello{ProtoVersion: Version, Role: RoleClient, PublicKey: []byte{1, 2, 3}, AgentName: "pc", AgentVersion: "v", OS: "linux", Features: []string{"a", "b"}, Join: "17"},
		&Welcome{ProtoVersion: Version, SessionID: "s", ServerVersion: "v", AgentID: "ABCD"},
		&Challenge{Nonce: []byte{9, 9}},
		&Proof{Signature: []byte{7}},
		&Announce{Name: "nas", Clients: []string{"A", "B"},
			Shares: []AnnouncedShare{{Name: "raw", ReadOnly: true, Clients: []string{"A"},
				Replica: ReplicaClaim{Tag: "T1", Key: []byte{1, 2}, Proof: []byte{3}}, AllowedReplicas: []string{"S"}}},
			Replicas: []ReplicaClaim{{Tag: "T2", Key: []byte{4}, Proof: []byte{5, 6}}}, Encrypt: true, Settings: []string{"connections=8"},
			Problems: []string{"raw: disk 96% full"}, Clock: 1_700_000_000_000_000_000, Direct: []string{"10.0.0.5:7444"}},
		&ListReplicas{Tags: []string{"T1", "T2"}},
		&ReplicaList{Replicas: []ReplicaInfo{{Tag: "T1", StorageID: "S", Name: "copy"}}},
		&ListStorages{},
		&GetRelease{},
		&Release{Manifest: []byte(`{"version":"1.0.0"}`), Signature: []byte{1, 2}},
		&GetReleaseFile{Name: "client-linux-amd64", Offset: 1 << 20, Size: 1 << 20},
		&ReleaseData{Data: []byte("bin")},
		&StorageList{Storages: []StorageInfo{{"S1", "nas"}, {"S2", "lab"}}, Direct: []DirectRoute{{"S1", []string{"10.0.0.5:7444"}}}},
		&Error{Code: CodeNotExist, Message: "gone"},
		&Ping{Nonce: 7, UnixNano: -5},
		&Pong{Nonce: 7, UnixNano: 5},
		&OK{},
		&ClientGone{ClientID: 12},
		&ListExports{},
		&ListExportsResp{Exports: []ExportInfo{{"a", true, "Office Data", "R1"}, {"b", false, "", ""}}, Features: []string{FeatureZstd}},
		&StatFS{Export: "data"},
		&StatFSResp{TotalBytes: 1 << 40, FreeBytes: 1 << 30, AvailBytes: 1 << 29, TotalFiles: 10, FreeFiles: 5, BlockSize: 4096, NameMax: 255},
		&Stat{Export: "data", Path: "a/b"},
		&StatResp{Attr: attr},
		&ReadDir{Export: "data", Path: "a", Offset: 7},
		&ReadDirResp{Entries: []DirEntry{{"x", attr}, {"y", attr}}, More: true},
		&Open{Export: "data", Path: "f", Flags: OpenReadWrite | OpenCreate, Mode: 0o644},
		&OpenResp{Handle: 3, Attr: attr},
		&Read{Handle: 3, Offset: 100, Size: 4096},
		&ReadResp{Data: []byte("hello"), EOF: true},
		&Write{Handle: 3, Offset: 5, Data: []byte("world")},
		&WriteResp{Written: 5},
		&Close{Handle: 3},
		&Fsync{Handle: 3},
		&Mkdir{Export: "data", Path: "d", Mode: 0o755},
		&Remove{Export: "data", Path: "f"},
		&Rmdir{Export: "data", Path: "d"},
		&Rename{Export: "data", OldPath: "a", NewPath: "b", Replace: true},
		&SetAttr{Export: "data", Path: "f", Valid: SetMode | SetMTime, Mode: 0o600, Size: 1, ATime: 2, MTime: 3},
		&PutFile{Export: "data", Path: "f", Mode: 0o640, MTime: 99, Data: []byte("whole")},
		&GetFile{Export: "data", Path: "f", MaxSize: 1 << 20},
		&GetFileResp{Attr: attr, Complete: true, Data: []byte("whole")},
	}
	if len(msgs) != len(registry) {
		t.Fatalf("test covers %d messages, registry has %d", len(msgs), len(registry))
	}
	var buf bytes.Buffer
	c := NewConn(&buf)
	for i, m := range msgs {
		if err := c.WriteMsg(uint32(i), m); err != nil {
			t.Fatalf("write %T: %v", m, err)
		}
	}
	for i, want := range msgs {
		id, got, err := c.ReadMsg()
		if err != nil {
			t.Fatalf("read %T: %v", want, err)
		}
		if id != uint32(i) || !reflect.DeepEqual(got, want) {
			t.Errorf("message %d: got %#v (id %d), want %#v", i, got, id, want)
		}
	}
}

func TestTruncatedFrameRejected(t *testing.T) {
	var buf bytes.Buffer
	if err := NewConn(&buf).WriteMsg(1, &Stat{Export: "data", Path: "file"}); err != nil {
		t.Fatal(err)
	}
	raw := buf.Bytes()
	// Shrink the declared body length so string fields run past the end.
	raw[3] -= 3
	_, _, err := NewConn(bytes.NewBuffer(raw[:len(raw)-3])).ReadMsg()
	if err == nil {
		t.Fatal("expected decode error")
	}
}

func TestOversizedFrameRejected(t *testing.T) {
	hdr := []byte{0xff, 0xff, 0xff, 0xff, 0, byte(TypePing), 0, 0, 0, 1}
	if _, _, err := NewConn(bytes.NewBuffer(hdr)).ReadMsg(); err == nil {
		t.Fatal("expected size error")
	}
}

func TestRemoteErrorIs(t *testing.T) {
	err := error(&RemoteError{Code: CodeNotExist})
	if !errors.Is(err, fs.ErrNotExist) {
		t.Fatal("RemoteError should match fs.ErrNotExist")
	}
	if got := ToError(err); got.Code != CodeNotExist || got.Message != "" {
		t.Fatalf("ToError = %+v", got)
	}
}

// Announcements from agents without Problems and Clock still decode.
func TestAnnounceFromOlderAgents(t *testing.T) {
	var e Encoder
	(&Announce{Name: "nas", Settings: []string{"a=b"}}).Encode(&e)
	old := e.Bytes()[:len(e.Bytes())-4-8-4] // drop the empty Problems list, Clock and Direct
	var m Announce
	d := NewDecoder(old)
	m.Decode(d)
	if d.Err() != nil || m.Name != "nas" || len(m.Settings) != 1 || m.Problems != nil || m.Clock != 0 {
		t.Fatalf("decoded %+v, %v", m, d.Err())
	}
}
