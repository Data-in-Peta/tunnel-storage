// Organization: Data in Peta
// Author: Arpana Shrivastva

package protocol

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync/atomic"
	"time"

	"storage-tunnel/internal/e2e"
	"storage-tunnel/internal/identity"
)

// Every stream after the handshake starts with a kind byte written by the
// opener; the receiver answers with a status byte before any frames flow.
//
//	agent -> relay:   kind [, storage id (u8 length + bytes), StreamPeer only]
//	relay -> storage: kind [, client session (u64), client id (u8 length + bytes), StreamPeer only]
const (
	// StreamRelay carries requests answered by the relay itself (ping).
	StreamRelay byte = 'R'
	// StreamPeer is forwarded from a client to one storage.
	StreamPeer byte = 'P'
	// StreamEvent carries one notification from the relay to a storage.
	StreamEvent byte = 'E'

	statusOK          byte = 0
	statusUnavailable byte = 1
	statusDenied      byte = 2
	// statusEncrypted is statusOK from a storage that requires end-to-end
	// encryption; a TLS handshake follows before any frames.
	statusEncrypted byte = 3
)

const setupTimeout = 30 * time.Second

// KindOpener opens streams of one kind and waits for the receiver's status.
type KindOpener struct {
	O    Opener
	Kind byte
}

func (k KindOpener) Open() (net.Conn, error) {
	st, _, err := openStream(k.O, []byte{k.Kind})
	return st, err
}

// Security records how the latest stream to a storage was protected and
// whether the storage requires end-to-end encryption.
type Security struct{ v atomic.Pointer[securityState] }

type securityState struct {
	desc            string
	storageEncrypts bool
}

func (s *Security) set(desc string) { s.v.Store(&securityState{desc, desc != "none"}) }

// Set records how the latest stream was protected (for other transports).
func (s *Security) Set(desc string) { s.set(desc) }

// SetDirect records a direct stream, which is always encrypted on the
// wire; storageEncrypts is the storage's own encryption setting.
func (s *Security) SetDirect(desc string, storageEncrypts bool) {
	desc += ", direct"
	if !storageEncrypts {
		desc += " (storage encryption off)"
	}
	s.v.Store(&securityState{desc, storageEncrypts})
}

// String is "" before the first stream, "none" or the cipher in use.
func (s *Security) String() string {
	if p := s.v.Load(); p != nil {
		return p.desc
	}
	return ""
}

// StorageEncrypts reports whether the storage requires end-to-end
// encryption (its "encrypt" setting), as of the latest stream; false before
// the first one.
func (s *Security) StorageEncrypts() bool {
	p := s.v.Load()
	return p != nil && p.storageEncrypts
}

// PeerOpener opens client streams to one storage through the relay. When
// the storage requires encryption, the stream is wrapped in end-to-end TLS
// authenticated with Identity.
type PeerOpener struct {
	O         Opener
	StorageID string
	Identity  *identity.Identity
	Security  *Security // optional
	// RequireEncryption, when it returns true, refuses streams the storage
	// does not encrypt end to end.
	RequireEncryption func() bool
}

func (p PeerOpener) Open() (net.Conn, error) {
	st, status, err := openStream(p.O, appendID([]byte{StreamPeer}, p.StorageID))
	if err != nil {
		return nil, err
	}
	if status != statusEncrypted && p.RequireEncryption != nil && p.RequireEncryption() {
		st.Close()
		if p.Security != nil {
			p.Security.set("none")
		}
		return nil, Errorf(CodeUnavailable, "storage %s does not encrypt; refusing to send data unencrypted", p.StorageID)
	}
	if status != statusEncrypted {
		if p.Security != nil {
			p.Security.set("none")
		}
		return st, nil
	}
	if p.Identity == nil {
		st.Close()
		return nil, Errorf(CodeUnsupported, "storage requires encryption but no identity is configured")
	}
	tc, err := e2e.Client(st, p.Identity, p.StorageID)
	if err != nil {
		return nil, err
	}
	if p.Security != nil {
		p.Security.set(e2e.Describe(tc))
	}
	return tc, nil
}

// OpenForClient opens a stream to a storage agent on behalf of a client and
// returns the storage's status, which the relay passes on unchanged.
func OpenForClient(o Opener, session uint64, clientID string) (net.Conn, byte, error) {
	preface := binary.BigEndian.AppendUint64([]byte{StreamPeer}, session)
	return openStream(o, appendID(preface, clientID))
}

// ForwardStatus accepts a client stream with the storage's status byte.
func ForwardStatus(st net.Conn, status byte) error { return writeStatus(st, status) }

func appendID(b []byte, id string) []byte {
	return append(append(b, byte(len(id))), id...)
}

// ReadID reads a length-prefixed ID from a stream preface.
func ReadID(st net.Conn) (string, error) {
	_ = st.SetReadDeadline(time.Now().Add(setupTimeout))
	defer st.SetReadDeadline(time.Time{})
	var n [1]byte
	if _, err := io.ReadFull(st, n[:]); err != nil {
		return "", err
	}
	id := make([]byte, n[0])
	if _, err := io.ReadFull(st, id); err != nil {
		return "", err
	}
	return string(id), nil
}

// SendEvent delivers one message to a storage agent on its own stream.
func SendEvent(o Opener, m Message) error {
	st, _, err := openStream(o, []byte{StreamEvent})
	if err != nil {
		return err
	}
	defer st.Close()
	_ = st.SetDeadline(time.Now().Add(setupTimeout))
	return NewConn(st).WriteMsg(0, m)
}

func openStream(o Opener, preface []byte) (net.Conn, byte, error) {
	st, err := o.Open()
	if err != nil {
		return nil, 0, err
	}
	_ = st.SetDeadline(time.Now().Add(setupTimeout))
	if _, err := st.Write(preface); err != nil {
		st.Close()
		return nil, 0, err
	}
	var b [1]byte
	if _, err := io.ReadFull(st, b[:]); err != nil {
		st.Close()
		return nil, 0, fmt.Errorf("stream setup: %w", err)
	}
	_ = st.SetDeadline(time.Time{})
	switch b[0] {
	case statusOK, statusEncrypted:
		return st, b[0], nil
	case statusUnavailable:
		st.Close()
		return nil, 0, Errorf(CodeUnavailable, "the storage machine is offline or does not share with this client")
	case statusDenied:
		st.Close()
		return nil, 0, Errorf(CodePermission, "stream not allowed")
	}
	st.Close()
	return nil, 0, Errorf(CodeProtocol, "bad stream status %d", b[0])
}

// ReadKind reads the kind byte from a newly accepted stream.
func ReadKind(st net.Conn, timeout time.Duration) (byte, error) {
	_ = st.SetReadDeadline(time.Now().Add(timeout))
	var b [1]byte
	_, err := io.ReadFull(st, b[:])
	_ = st.SetReadDeadline(time.Time{})
	return b[0], err
}

func writeStatus(st net.Conn, status byte) error {
	_, err := st.Write([]byte{status})
	return err
}

func AcceptStream(st net.Conn) error      { return writeStatus(st, statusOK) }
func RejectUnavailable(st net.Conn) error { return writeStatus(st, statusUnavailable) }
func RejectDenied(st net.Conn) error      { return writeStatus(st, statusDenied) }

// Peer identifies the client behind a request served by a storage agent.
type Peer struct {
	Session  uint64 // relay session; differs per connection
	ClientID string // verified client ID
}

type peerKey struct{}

func PeerFrom(ctx context.Context) Peer {
	p, _ := ctx.Value(peerKey{}).(Peer)
	return p
}

func WithPeer(ctx context.Context, p Peer) context.Context {
	return context.WithValue(ctx, peerKey{}, p)
}

// PeerSecurity configures end-to-end encryption on a storage agent. With
// Encrypt nil or returning false, client streams are not encrypted.
type PeerSecurity struct {
	Identity *identity.Identity
	Encrypt  func() bool
}

func (p PeerSecurity) on() bool { return p.Identity != nil && p.Encrypt != nil && p.Encrypt() }

// ServePeer runs on a storage agent: it answers client streams forwarded by
// the relay with h (the client id is in the request context) and passes
// relay notifications to onEvent.
func ServePeer(ctx context.Context, a Accepter, h Handler, onEvent func(Message), sec PeerSecurity, log *slog.Logger) error {
	for {
		st, err := a.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return err
		}
		go servePeerStream(ctx, st, h, onEvent, sec, log)
	}
}

func servePeerStream(ctx context.Context, st net.Conn, h Handler, onEvent func(Message), sec PeerSecurity, log *slog.Logger) {
	kind, err := ReadKind(st, setupTimeout)
	if err != nil {
		st.Close()
		return
	}
	switch kind {
	case StreamPeer:
		var sess [8]byte
		_ = st.SetReadDeadline(time.Now().Add(setupTimeout))
		if _, err := io.ReadFull(st, sess[:]); err != nil {
			st.Close()
			return
		}
		client, err := ReadID(st)
		encrypt := sec.on()
		status := statusOK
		if encrypt {
			status = statusEncrypted
		}
		if err != nil || writeStatus(st, status) != nil {
			st.Close()
			return
		}
		var conn net.Conn = st
		if encrypt {
			tc, err := e2e.Server(st, sec.Identity, client)
			if err != nil {
				level := slog.LevelWarn
				if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) {
					level = slog.LevelDebug // the client went away mid-handshake
				}
				log.Log(ctx, level, "encrypted stream rejected", "client", client, "err", err)
				return
			}
			conn = tc
		}
		p := Peer{Session: binary.BigEndian.Uint64(sess[:]), ClientID: client}
		ServeStream(WithPeer(ctx, p), conn, h, log)
	case StreamEvent:
		defer st.Close()
		if AcceptStream(st) != nil {
			return
		}
		_ = st.SetReadDeadline(time.Now().Add(setupTimeout))
		if _, m, err := NewConn(st).ReadMsg(); err == nil && onEvent != nil {
			onEvent(m)
		}
	default:
		log.Debug("dropping stream of unknown kind", "kind", kind)
		st.Close()
	}
}
