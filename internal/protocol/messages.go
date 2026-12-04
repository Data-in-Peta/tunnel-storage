// Organization: Data in Peta
// Author: Arpana Shrivastva

package protocol

import "fmt"

// Version is the wire protocol version exchanged in Hello/Welcome.
const Version uint16 = 3

type MsgType uint16

const (
	// Control plane (agent <-> server).
	TypeHello   MsgType = 1
	TypeWelcome MsgType = 2
	TypeError   MsgType = 3
	TypePing    MsgType = 4
	TypePong    MsgType = 5
	TypeOK      MsgType = 6
	// TypeClientGone is sent by the relay to a storage agent.
	TypeClientGone   MsgType = 7
	TypeChallenge    MsgType = 8
	TypeProof        MsgType = 9
	TypeAnnounce     MsgType = 10
	TypeListStorages MsgType = 11
	TypeStorageList  MsgType = 12
	TypeListReplicas MsgType = 13
	TypeReplicaList  MsgType = 14
	// Releases offered by the relay for agents to update themselves.
	TypeGetRelease     MsgType = 15
	TypeRelease        MsgType = 16
	TypeGetReleaseFile MsgType = 17
	TypeReleaseData    MsgType = 18

	// Filesystem plane (client <-> storage).
	TypeListExports     MsgType = 32
	TypeListExportsResp MsgType = 33
	TypeStatFS          MsgType = 34
	TypeStatFSResp      MsgType = 35
	TypeStat            MsgType = 36
	TypeStatResp        MsgType = 37
	TypeReadDir         MsgType = 38
	TypeReadDirResp     MsgType = 39
	TypeOpen            MsgType = 40
	TypeOpenResp        MsgType = 41
	TypeRead            MsgType = 42
	TypeReadResp        MsgType = 43
	TypeWrite           MsgType = 44
	TypeWriteResp       MsgType = 45
	TypeClose           MsgType = 46
	TypeFsync           MsgType = 47
	TypeMkdir           MsgType = 48
	TypeRemove          MsgType = 49
	TypeRmdir           MsgType = 50
	TypeRename          MsgType = 51
	TypeSetAttr         MsgType = 52
	TypePutFile         MsgType = 53
	TypeGetFile         MsgType = 54
	TypeGetFileResp     MsgType = 55
)

// Message is implemented by every wire message.
type Message interface {
	Type() MsgType
	Encode(e *Encoder)
	Decode(d *Decoder)
}

var registry = map[MsgType]func() Message{
	TypeHello:           func() Message { return &Hello{} },
	TypeWelcome:         func() Message { return &Welcome{} },
	TypeError:           func() Message { return &Error{} },
	TypePing:            func() Message { return &Ping{} },
	TypePong:            func() Message { return &Pong{} },
	TypeOK:              func() Message { return &OK{} },
	TypeClientGone:      func() Message { return &ClientGone{} },
	TypeChallenge:       func() Message { return &Challenge{} },
	TypeProof:           func() Message { return &Proof{} },
	TypeAnnounce:        func() Message { return &Announce{} },
	TypeListStorages:    func() Message { return &ListStorages{} },
	TypeStorageList:     func() Message { return &StorageList{} },
	TypeListReplicas:    func() Message { return &ListReplicas{} },
	TypeReplicaList:     func() Message { return &ReplicaList{} },
	TypeGetRelease:      func() Message { return &GetRelease{} },
	TypeRelease:         func() Message { return &Release{} },
	TypeGetReleaseFile:  func() Message { return &GetReleaseFile{} },
	TypeReleaseData:     func() Message { return &ReleaseData{} },
	TypeListExports:     func() Message { return &ListExports{} },
	TypeListExportsResp: func() Message { return &ListExportsResp{} },
	TypeStatFS:          func() Message { return &StatFS{} },
	TypeStatFSResp:      func() Message { return &StatFSResp{} },
	TypeStat:            func() Message { return &Stat{} },
	TypeStatResp:        func() Message { return &StatResp{} },
	TypeReadDir:         func() Message { return &ReadDir{} },
	TypeReadDirResp:     func() Message { return &ReadDirResp{} },
	TypeOpen:            func() Message { return &Open{} },
	TypeOpenResp:        func() Message { return &OpenResp{} },
	TypeRead:            func() Message { return &Read{} },
	TypeReadResp:        func() Message { return &ReadResp{} },
	TypeWrite:           func() Message { return &Write{} },
	TypeWriteResp:       func() Message { return &WriteResp{} },
	TypeClose:           func() Message { return &Close{} },
	TypeFsync:           func() Message { return &Fsync{} },
	TypeMkdir:           func() Message { return &Mkdir{} },
	TypeRemove:          func() Message { return &Remove{} },
	TypeRmdir:           func() Message { return &Rmdir{} },
	TypeRename:          func() Message { return &Rename{} },
	TypeSetAttr:         func() Message { return &SetAttr{} },
	TypePutFile:         func() Message { return &PutFile{} },
	TypeGetFile:         func() Message { return &GetFile{} },
	TypeGetFileResp:     func() Message { return &GetFileResp{} },
}

func newMessage(t MsgType) (Message, error) {
	f, ok := registry[t]
	if !ok {
		return nil, fmt.Errorf("protocol: unknown message type %d", t)
	}
	return f(), nil
}

// ---- Control plane ----------------------------------------------------

// GetRelease asks the relay for the release it offers.
type GetRelease struct{}

func (*GetRelease) Type() MsgType   { return TypeGetRelease }
func (*GetRelease) Encode(*Encoder) {}
func (*GetRelease) Decode(*Decoder) {}

// Release is a signed release manifest (see package update).
type Release struct {
	Manifest  []byte
	Signature []byte
}

func (*Release) Type() MsgType { return TypeRelease }
func (m *Release) Encode(e *Encoder) {
	e.Blob(m.Manifest)
	e.Blob(m.Signature)
}
func (m *Release) Decode(d *Decoder) {
	m.Manifest = d.Blob()
	m.Signature = d.Blob()
}

// GetReleaseFile asks for part of a file listed in the release.
type GetReleaseFile struct {
	Name   string
	Offset uint64
	Size   uint32
}

func (*GetReleaseFile) Type() MsgType { return TypeGetReleaseFile }
func (m *GetReleaseFile) Encode(e *Encoder) {
	e.String(m.Name)
	e.U64(m.Offset)
	e.U32(m.Size)
}
func (m *GetReleaseFile) Decode(d *Decoder) {
	m.Name = d.String()
	m.Offset = d.U64()
	m.Size = d.U32()
}

type ReleaseData struct{ Data []byte }

func (*ReleaseData) Type() MsgType       { return TypeReleaseData }
func (m *ReleaseData) Encode(e *Encoder) { e.Blob(m.Data) }
func (m *ReleaseData) Decode(d *Decoder) { m.Data = d.Blob() }

type Role uint8

const (
	RoleStorage Role = 1
	RoleClient  Role = 2
)

func (r Role) String() string {
	switch r {
	case RoleStorage:
		return "storage"
	case RoleClient:
		return "client"
	}
	return fmt.Sprintf("role(%d)", uint8(r))
}

// Hello is the first message an agent sends on its control stream. The
// server answers with a Challenge, the agent signs it (Proof), and the
// server replies Welcome or Error.
type Hello struct {
	ProtoVersion uint16
	Role         Role
	PublicKey    []byte // ed25519; the agent's ID is derived from it
	AgentName    string
	AgentVersion string
	OS           string
	Features     []string
	// Join is the SessionID of this agent's existing session when the
	// connection is an extra data lane for it; empty for a new session.
	Join string
}

func (*Hello) Type() MsgType { return TypeHello }
func (m *Hello) Encode(e *Encoder) {
	e.U16(m.ProtoVersion)
	e.U8(uint8(m.Role))
	e.Blob(m.PublicKey)
	e.String(m.AgentName)
	e.String(m.AgentVersion)
	e.String(m.OS)
	e.Strings(m.Features)
	e.String(m.Join)
}
func (m *Hello) Decode(d *Decoder) {
	m.ProtoVersion = d.U16()
	m.Role = Role(d.U8())
	m.PublicKey = d.Blob()
	m.AgentName = d.String()
	m.AgentVersion = d.String()
	m.OS = d.String()
	m.Features = d.Strings()
	if d.More() {
		m.Join = d.String()
	}
}

type Challenge struct{ Nonce []byte }

func (*Challenge) Type() MsgType       { return TypeChallenge }
func (m *Challenge) Encode(e *Encoder) { e.Blob(m.Nonce) }
func (m *Challenge) Decode(d *Decoder) { m.Nonce = d.Blob() }

type Proof struct{ Signature []byte }

func (*Proof) Type() MsgType       { return TypeProof }
func (m *Proof) Encode(e *Encoder) { e.Blob(m.Signature) }
func (m *Proof) Decode(d *Decoder) { m.Signature = d.Blob() }

type Welcome struct {
	ProtoVersion  uint16
	SessionID     string
	ServerVersion string
	// AgentID is the ID the server verified for this agent.
	AgentID string
}

func (*Welcome) Type() MsgType { return TypeWelcome }
func (m *Welcome) Encode(e *Encoder) {
	e.U16(m.ProtoVersion)
	e.String(m.SessionID)
	e.String(m.ServerVersion)
	e.String(m.AgentID)
}
func (m *Welcome) Decode(d *Decoder) {
	m.ProtoVersion = d.U16()
	m.SessionID = d.String()
	m.ServerVersion = d.String()
	m.AgentID = d.String()
}

// Announce tells the server an agent's current configuration. A storage
// sends its display name, the client IDs it shares at least one folder with
// (the server only routes those clients to it), its folders with their
// replica tags, and the replica folders it keeps copies for. A client sends
// only Settings. Sent after connecting and whenever the configuration
// changes. The server answers OK even when it ignores invalid parts, so a
// wrong replica ID cannot be told apart from a right one.
type Announce struct {
	Name     string
	Clients  []string
	Shares   []AnnouncedShare
	Replicas []ReplicaClaim // folders this storage keeps copies of
	Encrypt  bool
	// Settings are "key=value" pairs shown in the server's directory.
	Settings []string
	// Problems are human-readable issues the agent sees (a folder waiting
	// for its disk, a full disk, a replica that is down). Agents announce
	// again when they change.
	Problems []string
	// Clock is the agent's time (Unix nanoseconds) when sending, so the
	// server can report clock differences. 0 = not sent.
	Clock int64
	// Direct lists "host:port" addresses where a storage accepts direct
	// client connections (same network, no relay).
	Direct []string
}

// AnnouncedShare is one shared folder of a storage. Clients may write
// copies to the replicas of ReplicaTag.
type AnnouncedShare struct {
	Name     string
	ReadOnly bool
	Clients  []string // clients that may write
	Replica  ReplicaClaim
	// AllowedReplicas optionally limits which storage IDs may keep copies.
	AllowedReplicas []string
}

// ReplicaClaim proves knowledge of a folder's secret replica ID: Key is the
// public key derived from it, Tag the address derived from Key, and Proof a
// signature binding the claim to the announcing storage.
type ReplicaClaim struct {
	Tag   string
	Key   []byte
	Proof []byte
}

func (c *ReplicaClaim) encode(e *Encoder) {
	e.String(c.Tag)
	e.Blob(c.Key)
	e.Blob(c.Proof)
}

func (c *ReplicaClaim) decode(d *Decoder) {
	c.Tag = d.String()
	c.Key = d.Blob()
	c.Proof = d.Blob()
}

func (*Announce) Type() MsgType { return TypeAnnounce }
func (m *Announce) Encode(e *Encoder) {
	e.String(m.Name)
	e.Strings(m.Clients)
	e.U32(uint32(len(m.Shares)))
	for _, s := range m.Shares {
		e.String(s.Name)
		e.Bool(s.ReadOnly)
		e.Strings(s.Clients)
		s.Replica.encode(e)
		e.Strings(s.AllowedReplicas)
	}
	e.U32(uint32(len(m.Replicas)))
	for _, r := range m.Replicas {
		r.encode(e)
	}
	e.Bool(m.Encrypt)
	e.Strings(m.Settings)
	e.Strings(m.Problems)
	e.I64(m.Clock)
	e.Strings(m.Direct)
}
func (m *Announce) Decode(d *Decoder) {
	m.Name = d.String()
	m.Clients = d.Strings()
	n := d.U32()
	if d.Err() != nil || int(n) > len(d.buf)/25 {
		d.err = errShortBuffer
		return
	}
	m.Shares = make([]AnnouncedShare, n)
	for i := range m.Shares {
		s := &m.Shares[i]
		s.Name = d.String()
		s.ReadOnly = d.Bool()
		s.Clients = d.Strings()
		s.Replica.decode(d)
		s.AllowedReplicas = d.Strings()
	}
	n = d.U32()
	if d.Err() != nil || int(n) > len(d.buf)/12 {
		d.err = errShortBuffer
		return
	}
	m.Replicas = make([]ReplicaClaim, n)
	for i := range m.Replicas {
		m.Replicas[i].decode(d)
	}
	m.Encrypt = d.Bool()
	m.Settings = d.Strings()
	if d.More() {
		m.Problems = d.Strings()
		m.Clock = d.I64()
	}
	if d.More() {
		m.Direct = d.Strings()
	}
}

// ListReplicas asks the server's directory which replica storages are
// online and healthy for the given replica tags. Only tags of folders the
// asking client may write to are answered.
type ListReplicas struct{ Tags []string }

func (*ListReplicas) Type() MsgType       { return TypeListReplicas }
func (m *ListReplicas) Encode(e *Encoder) { e.Strings(m.Tags) }
func (m *ListReplicas) Decode(d *Decoder) { m.Tags = d.Strings() }

type ReplicaInfo struct {
	Tag       string
	StorageID string // the replica storage's own ID
	Name      string
}

type ReplicaList struct{ Replicas []ReplicaInfo }

func (*ReplicaList) Type() MsgType { return TypeReplicaList }
func (m *ReplicaList) Encode(e *Encoder) {
	e.U32(uint32(len(m.Replicas)))
	for _, r := range m.Replicas {
		e.String(r.Tag)
		e.String(r.StorageID)
		e.String(r.Name)
	}
}
func (m *ReplicaList) Decode(d *Decoder) {
	n := d.U32()
	if d.Err() != nil || int(n) > len(d.buf)/12 {
		d.err = errShortBuffer
		return
	}
	m.Replicas = make([]ReplicaInfo, n)
	for i := range m.Replicas {
		m.Replicas[i].Tag = d.String()
		m.Replicas[i].StorageID = d.String()
		m.Replicas[i].Name = d.String()
	}
}

// ListStorages asks the relay which online storages share with the client.
type ListStorages struct{}

func (*ListStorages) Type() MsgType   { return TypeListStorages }
func (*ListStorages) Encode(*Encoder) {}
func (*ListStorages) Decode(*Decoder) {}

type StorageInfo struct {
	ID   string
	Name string
}

type StorageList struct {
	Storages []StorageInfo
	// Direct gives the addresses where listed storages accept direct
	// connections from this client.
	Direct []DirectRoute
}

type DirectRoute struct {
	StorageID string
	Addrs     []string
}

func (*StorageList) Type() MsgType { return TypeStorageList }
func (m *StorageList) Encode(e *Encoder) {
	e.U32(uint32(len(m.Storages)))
	for _, s := range m.Storages {
		e.String(s.ID)
		e.String(s.Name)
	}
	e.U32(uint32(len(m.Direct)))
	for _, r := range m.Direct {
		e.String(r.StorageID)
		e.Strings(r.Addrs)
	}
}
func (m *StorageList) Decode(d *Decoder) {
	n := d.U32()
	if d.Err() != nil || int(n) > len(d.buf)/8 {
		d.err = errShortBuffer
		return
	}
	m.Storages = make([]StorageInfo, n)
	for i := range m.Storages {
		m.Storages[i].ID = d.String()
		m.Storages[i].Name = d.String()
	}
	if !d.More() {
		return
	}
	n = d.U32()
	if d.Err() != nil || int(n) > len(d.buf)/8 {
		d.err = errShortBuffer
		return
	}
	m.Direct = make([]DirectRoute, n)
	for i := range m.Direct {
		m.Direct[i].StorageID = d.String()
		m.Direct[i].Addrs = d.Strings()
	}
}

// Error is the failure response to any request.
type Error struct {
	Code    ErrCode
	Message string
}

func (*Error) Type() MsgType { return TypeError }
func (m *Error) Encode(e *Encoder) {
	e.U32(uint32(m.Code))
	e.String(m.Message)
}
func (m *Error) Decode(d *Decoder) {
	m.Code = ErrCode(d.U32())
	m.Message = d.String()
}
func (m *Error) Err() *RemoteError { return &RemoteError{Code: m.Code, Message: m.Message} }

type Ping struct {
	Nonce    uint64
	UnixNano int64
}

func (*Ping) Type() MsgType { return TypePing }
func (m *Ping) Encode(e *Encoder) {
	e.U64(m.Nonce)
	e.I64(m.UnixNano)
}
func (m *Ping) Decode(d *Decoder) {
	m.Nonce = d.U64()
	m.UnixNano = d.I64()
}

type Pong struct {
	Nonce    uint64
	UnixNano int64
}

func (*Pong) Type() MsgType { return TypePong }
func (m *Pong) Encode(e *Encoder) {
	e.U64(m.Nonce)
	e.I64(m.UnixNano)
}
func (m *Pong) Decode(d *Decoder) {
	m.Nonce = d.U64()
	m.UnixNano = d.I64()
}

// OK is the empty success response.
type OK struct{}

func (*OK) Type() MsgType   { return TypeOK }
func (*OK) Encode(*Encoder) {}
func (*OK) Decode(*Decoder) {}

// ClientGone tells a storage agent that a client disconnected, so it can
// close the files that client left open.
type ClientGone struct{ ClientID uint64 }

func (*ClientGone) Type() MsgType       { return TypeClientGone }
func (m *ClientGone) Encode(e *Encoder) { e.U64(m.ClientID) }
func (m *ClientGone) Decode(d *Decoder) { m.ClientID = d.U64() }

// ---- Filesystem plane -------------------------------------------------

// Attr carries file metadata. Mode uses Go's portable io/fs.FileMode bits;
// times are Unix nanoseconds.
type Attr struct {
	Size  uint64
	Mode  uint32
	ATime int64
	MTime int64
	CTime int64
	Ino   uint64
}

func (a *Attr) encode(e *Encoder) {
	e.U64(a.Size)
	e.U32(a.Mode)
	e.I64(a.ATime)
	e.I64(a.MTime)
	e.I64(a.CTime)
	e.U64(a.Ino)
}

func (a *Attr) decode(d *Decoder) {
	a.Size = d.U64()
	a.Mode = d.U32()
	a.ATime = d.I64()
	a.MTime = d.I64()
	a.CTime = d.I64()
	a.Ino = d.U64()
}

type ExportInfo struct {
	Name     string
	ReadOnly bool
	Drive    string // drive name the storage chose for this client ("" = share name)
	// ReplicaTag addresses the folder's replicas; written data is copied to
	// the healthy ones ("" when the folder has none).
	ReplicaTag string
}

type ListExports struct{}

func (*ListExports) Type() MsgType   { return TypeListExports }
func (*ListExports) Encode(*Encoder) {}
func (*ListExports) Decode(*Decoder) {}

type ListExportsResp struct {
	Exports []ExportInfo
	// Features lists optional protocol abilities of the storage, such as
	// FeatureZstd.
	Features []string
}

// FeatureZstd: the storage reads zstd-compressed frames and compresses its
// replies to them.
const FeatureZstd = "zstd"

func (*ListExportsResp) Type() MsgType { return TypeListExportsResp }
func (m *ListExportsResp) Encode(e *Encoder) {
	e.U32(uint32(len(m.Exports)))
	for _, x := range m.Exports {
		e.String(x.Name)
		e.Bool(x.ReadOnly)
		e.String(x.Drive)
		e.String(x.ReplicaTag)
	}
	e.Strings(m.Features)
}
func (m *ListExportsResp) Decode(d *Decoder) {
	n := d.U32()
	if d.Err() != nil || int(n) > len(d.buf)/9 {
		d.err = errShortBuffer
		return
	}
	m.Exports = make([]ExportInfo, n)
	for i := range m.Exports {
		m.Exports[i].Name = d.String()
		m.Exports[i].ReadOnly = d.Bool()
		m.Exports[i].Drive = d.String()
		m.Exports[i].ReplicaTag = d.String()
	}
	if d.More() {
		m.Features = d.Strings()
	}
}

type StatFS struct{ Export string }

func (*StatFS) Type() MsgType       { return TypeStatFS }
func (m *StatFS) Encode(e *Encoder) { e.String(m.Export) }
func (m *StatFS) Decode(d *Decoder) { m.Export = d.String() }

// StatFSResp is what "df" / Explorer show: sizes in bytes.
type StatFSResp struct {
	TotalBytes uint64
	FreeBytes  uint64 // free for root/administrator
	AvailBytes uint64 // free for unprivileged users
	TotalFiles uint64
	FreeFiles  uint64
	BlockSize  uint32
	NameMax    uint32
}

func (*StatFSResp) Type() MsgType { return TypeStatFSResp }
func (m *StatFSResp) Encode(e *Encoder) {
	e.U64(m.TotalBytes)
	e.U64(m.FreeBytes)
	e.U64(m.AvailBytes)
	e.U64(m.TotalFiles)
	e.U64(m.FreeFiles)
	e.U32(m.BlockSize)
	e.U32(m.NameMax)
}
func (m *StatFSResp) Decode(d *Decoder) {
	m.TotalBytes = d.U64()
	m.FreeBytes = d.U64()
	m.AvailBytes = d.U64()
	m.TotalFiles = d.U64()
	m.FreeFiles = d.U64()
	m.BlockSize = d.U32()
	m.NameMax = d.U32()
}

// Paths are slash-separated and relative to the export root.
type Stat struct {
	Export string
	Path   string
}

func (*Stat) Type() MsgType { return TypeStat }
func (m *Stat) Encode(e *Encoder) {
	e.String(m.Export)
	e.String(m.Path)
}
func (m *Stat) Decode(d *Decoder) {
	m.Export = d.String()
	m.Path = d.String()
}

type StatResp struct{ Attr Attr }

func (*StatResp) Type() MsgType       { return TypeStatResp }
func (m *StatResp) Encode(e *Encoder) { m.Attr.encode(e) }
func (m *StatResp) Decode(d *Decoder) { m.Attr.decode(d) }

// ReadDir lists a directory page by page; Offset is the index of the first
// entry in name order. Large folders take several requests.
type ReadDir struct {
	Export string
	Path   string
	Offset uint32
}

func (*ReadDir) Type() MsgType { return TypeReadDir }
func (m *ReadDir) Encode(e *Encoder) {
	e.String(m.Export)
	e.String(m.Path)
	e.U32(m.Offset)
}
func (m *ReadDir) Decode(d *Decoder) {
	m.Export = d.String()
	m.Path = d.String()
	m.Offset = d.U32()
}

// DirEntry includes attributes so listing a folder costs one round trip.
type DirEntry struct {
	Name string
	Attr Attr
}

// DirEntryWireSize is the encoded size of an entry excluding its name.
const DirEntryWireSize = 4 + 44

type ReadDirResp struct {
	Entries []DirEntry
	More    bool // request again with Offset += len(Entries)
}

func (*ReadDirResp) Type() MsgType { return TypeReadDirResp }
func (m *ReadDirResp) Encode(e *Encoder) {
	e.U32(uint32(len(m.Entries)))
	for i := range m.Entries {
		e.String(m.Entries[i].Name)
		m.Entries[i].Attr.encode(e)
	}
	e.Bool(m.More)
}
func (m *ReadDirResp) Decode(d *Decoder) {
	n := d.U32()
	if d.Err() != nil || int(n) > len(d.buf)/DirEntryWireSize {
		d.err = errShortBuffer
		return
	}
	m.Entries = make([]DirEntry, n)
	for i := range m.Entries {
		m.Entries[i].Name = d.String()
		m.Entries[i].Attr.decode(d)
	}
	m.More = d.Bool()
}

// Open flags, independent of the host OS.
const (
	OpenRead      uint32 = 0
	OpenWrite     uint32 = 1
	OpenReadWrite uint32 = 2
	OpenAccMask   uint32 = 3
	OpenCreate    uint32 = 1 << 4
	OpenExclusive uint32 = 1 << 5
	OpenTruncate  uint32 = 1 << 6
	OpenAppend    uint32 = 1 << 7
)

type Open struct {
	Export string
	Path   string
	Flags  uint32
	Mode   uint32 // permission bits for newly created files
}

func (*Open) Type() MsgType { return TypeOpen }
func (m *Open) Encode(e *Encoder) {
	e.String(m.Export)
	e.String(m.Path)
	e.U32(m.Flags)
	e.U32(m.Mode)
}
func (m *Open) Decode(d *Decoder) {
	m.Export = d.String()
	m.Path = d.String()
	m.Flags = d.U32()
	m.Mode = d.U32()
}

type OpenResp struct {
	Handle uint64
	Attr   Attr
}

func (*OpenResp) Type() MsgType { return TypeOpenResp }
func (m *OpenResp) Encode(e *Encoder) {
	e.U64(m.Handle)
	m.Attr.encode(e)
}
func (m *OpenResp) Decode(d *Decoder) {
	m.Handle = d.U64()
	m.Attr.decode(d)
}

// MaxIOSize bounds a single Read/Write payload.
const MaxIOSize = 1 << 20

type Read struct {
	Handle uint64
	Offset int64
	Size   uint32
}

func (*Read) Type() MsgType { return TypeRead }
func (m *Read) Encode(e *Encoder) {
	e.U64(m.Handle)
	e.I64(m.Offset)
	e.U32(m.Size)
}
func (m *Read) Decode(d *Decoder) {
	m.Handle = d.U64()
	m.Offset = d.I64()
	m.Size = d.U32()
}

type ReadResp struct {
	Data []byte
	EOF  bool
}

func (*ReadResp) Type() MsgType { return TypeReadResp }
func (m *ReadResp) Encode(e *Encoder) {
	e.Blob(m.Data)
	e.Bool(m.EOF)
}
func (m *ReadResp) Decode(d *Decoder) {
	m.Data = d.Blob()
	m.EOF = d.Bool()
}

type Write struct {
	Handle uint64
	Offset int64
	Data   []byte
}

func (*Write) Type() MsgType { return TypeWrite }
func (m *Write) Encode(e *Encoder) {
	e.U64(m.Handle)
	e.I64(m.Offset)
	e.Blob(m.Data)
}
func (m *Write) Decode(d *Decoder) {
	m.Handle = d.U64()
	m.Offset = d.I64()
	m.Data = d.Blob()
}

type WriteResp struct{ Written uint32 }

func (*WriteResp) Type() MsgType       { return TypeWriteResp }
func (m *WriteResp) Encode(e *Encoder) { e.U32(m.Written) }
func (m *WriteResp) Decode(d *Decoder) { m.Written = d.U32() }

type Close struct{ Handle uint64 }

func (*Close) Type() MsgType       { return TypeClose }
func (m *Close) Encode(e *Encoder) { e.U64(m.Handle) }
func (m *Close) Decode(d *Decoder) { m.Handle = d.U64() }

type Fsync struct{ Handle uint64 }

func (*Fsync) Type() MsgType       { return TypeFsync }
func (m *Fsync) Encode(e *Encoder) { e.U64(m.Handle) }
func (m *Fsync) Decode(d *Decoder) { m.Handle = d.U64() }

type Mkdir struct {
	Export string
	Path   string
	Mode   uint32
}

func (*Mkdir) Type() MsgType { return TypeMkdir }
func (m *Mkdir) Encode(e *Encoder) {
	e.String(m.Export)
	e.String(m.Path)
	e.U32(m.Mode)
}
func (m *Mkdir) Decode(d *Decoder) {
	m.Export = d.String()
	m.Path = d.String()
	m.Mode = d.U32()
}

type Remove struct {
	Export string
	Path   string
}

func (*Remove) Type() MsgType { return TypeRemove }
func (m *Remove) Encode(e *Encoder) {
	e.String(m.Export)
	e.String(m.Path)
}
func (m *Remove) Decode(d *Decoder) {
	m.Export = d.String()
	m.Path = d.String()
}

type Rmdir struct {
	Export string
	Path   string
}

func (*Rmdir) Type() MsgType { return TypeRmdir }
func (m *Rmdir) Encode(e *Encoder) {
	e.String(m.Export)
	e.String(m.Path)
}
func (m *Rmdir) Decode(d *Decoder) {
	m.Export = d.String()
	m.Path = d.String()
}

type Rename struct {
	Export  string
	OldPath string
	NewPath string
	Replace bool // overwrite an existing destination
}

func (*Rename) Type() MsgType { return TypeRename }
func (m *Rename) Encode(e *Encoder) {
	e.String(m.Export)
	e.String(m.OldPath)
	e.String(m.NewPath)
	e.Bool(m.Replace)
}
func (m *Rename) Decode(d *Decoder) {
	m.Export = d.String()
	m.OldPath = d.String()
	m.NewPath = d.String()
	m.Replace = d.Bool()
}

// SetAttr fields that should be applied.
const (
	SetMode  uint32 = 1 << 0
	SetSize  uint32 = 1 << 1
	SetATime uint32 = 1 << 2
	SetMTime uint32 = 1 << 3
)

type SetAttr struct {
	Export string
	Path   string
	Valid  uint32
	Mode   uint32
	Size   uint64
	ATime  int64
	MTime  int64
}

func (*SetAttr) Type() MsgType { return TypeSetAttr }
func (m *SetAttr) Encode(e *Encoder) {
	e.String(m.Export)
	e.String(m.Path)
	e.U32(m.Valid)
	e.U32(m.Mode)
	e.U64(m.Size)
	e.I64(m.ATime)
	e.I64(m.MTime)
}
func (m *SetAttr) Decode(d *Decoder) {
	m.Export = d.String()
	m.Path = d.String()
	m.Valid = d.U32()
	m.Mode = d.U32()
	m.Size = d.U64()
	m.ATime = d.I64()
	m.MTime = d.I64()
}

// PutFile creates or replaces a whole file of at most MaxIOSize bytes in one
// round trip. The storage writes a temporary file and renames it into
// place, so nobody sees a partly written file. Answered with OK.
type PutFile struct {
	Export string
	Path   string
	Mode   uint32 // permission bits
	MTime  int64  // unix nanoseconds; 0 = now
	Data   []byte
}

func (*PutFile) Type() MsgType { return TypePutFile }
func (m *PutFile) Encode(e *Encoder) {
	e.String(m.Export)
	e.String(m.Path)
	e.U32(m.Mode)
	e.I64(m.MTime)
	e.Blob(m.Data)
}
func (m *PutFile) Decode(d *Decoder) {
	m.Export = d.String()
	m.Path = d.String()
	m.Mode = d.U32()
	m.MTime = d.I64()
	m.Data = d.Blob()
}

// GetFile reads a whole file in one round trip when it is at most MaxSize
// bytes (capped at MaxIOSize); larger files return only their attributes.
type GetFile struct {
	Export  string
	Path    string
	MaxSize uint32
}

func (*GetFile) Type() MsgType { return TypeGetFile }
func (m *GetFile) Encode(e *Encoder) {
	e.String(m.Export)
	e.String(m.Path)
	e.U32(m.MaxSize)
}
func (m *GetFile) Decode(d *Decoder) {
	m.Export = d.String()
	m.Path = d.String()
	m.MaxSize = d.U32()
}

type GetFileResp struct {
	Attr     Attr
	Complete bool // Data holds the whole file
	Data     []byte
}

func (*GetFileResp) Type() MsgType { return TypeGetFileResp }
func (m *GetFileResp) Encode(e *Encoder) {
	m.Attr.encode(e)
	e.Bool(m.Complete)
	e.Blob(m.Data)
}
func (m *GetFileResp) Decode(d *Decoder) {
	m.Attr.decode(d)
	m.Complete = d.Bool()
	m.Data = d.Blob()
}
