// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package direct connects clients straight to a storage on the same
// network, bypassing the relay server, and falls back to the relay when
// that is not possible.
//
// A storage listens on a TCP port (7444 by default) and announces its
// addresses to the server, which passes them to the clients it shares
// with. Every direct connection is mutual TLS 1.3 with the machines' ID
// keys: the storage learns the client's ID from its key and only serves
// clients it shares with; the client only talks to the storage whose ID
// it expects. Each worker stream is its own TCP connection.
package direct

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"storage-tunnel/internal/e2e"
	"storage-tunnel/internal/identity"
	"storage-tunnel/internal/protocol"
)

// DefaultPort is the storage's direct listening port.
const DefaultPort = "7444"

// magic starts a direct stream after the TLS handshake, followed by the
// client's relay session (u64), so handles opened on either path match.
var magic = [4]byte{'S', 'T', 'D', '1'}

const (
	statusOK byte = 0
	// statusOKPlain accepts a client of a storage with encryption off: the
	// direct link is TLS all the same, but the folders are not encrypted
	// ones (copies of them may go to unencrypted replicas). Older clients
	// treat it as a refusal and use the relay.
	statusOKPlain byte = 1
	statusDenied  byte = 2
)

const (
	setupTimeout  = 10 * time.Second
	maxHandshakes = 64
)

// Serve answers direct client connections on ln until ctx ends. allowed
// says whether a client ID may connect at all; each request is still
// checked against the share's grants by h.
// encrypts reports the storage's encryption setting (nil: on).
func Serve(ctx context.Context, ln net.Listener, me *identity.Identity, allowed func(clientID string) bool, encrypts func() bool,
	h protocol.Handler, log *slog.Logger) error {
	stop := context.AfterFunc(ctx, func() { ln.Close() })
	defer stop()
	sem := make(chan struct{}, maxHandshakes)
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			log.Warn("direct: accept failed", "err", err)
			time.Sleep(100 * time.Millisecond)
			continue
		}
		select {
		case sem <- struct{}{}:
		default:
			conn.Close() // too many handshakes at once
			continue
		}
		go func() {
			st, peer, ok := accept(conn, me, allowed, encrypts, log)
			<-sem
			if !ok {
				return
			}
			protocol.ServeStream(protocol.WithPeer(ctx, peer), st, h, log)
		}()
	}
}

func accept(conn net.Conn, me *identity.Identity, allowed func(string) bool, encrypts func() bool, log *slog.Logger) (net.Conn, protocol.Peer, bool) {
	if tc, ok := conn.(*net.TCPConn); ok {
		tc.SetKeepAlive(true)
		tc.SetKeepAlivePeriod(15 * time.Second)
	}
	_ = conn.SetDeadline(time.Now().Add(setupTimeout))
	st, client, err := e2e.ServerAny(conn, me)
	if err != nil {
		log.Debug("direct: handshake failed", "remote", conn.RemoteAddr().String(), "err", err)
		conn.Close()
		return nil, protocol.Peer{}, false
	}
	_ = st.SetDeadline(time.Now().Add(setupTimeout))
	var pre [12]byte
	if _, err := io.ReadFull(st, pre[:]); err != nil || [4]byte(pre[:4]) != magic {
		st.Close()
		return nil, protocol.Peer{}, false
	}
	if !allowed(client) {
		log.Info("direct: refusing a client this storage does not share with", "client", client, "remote", conn.RemoteAddr().String())
		st.Write([]byte{statusDenied})
		st.Close()
		return nil, protocol.Peer{}, false
	}
	status := statusOK
	if encrypts != nil && !encrypts() {
		status = statusOKPlain
	}
	if _, err := st.Write([]byte{status}); err != nil {
		st.Close()
		return nil, protocol.Peer{}, false
	}
	_ = st.SetDeadline(time.Time{})
	return st, protocol.Peer{Session: binary.BigEndian.Uint64(pre[4:]), ClientID: client}, true
}

// LocalAddrs lists this machine's addresses with port, for announcing:
// every up, non-loopback interface except container and VM bridges.
func LocalAddrs(port string) []string {
	ifaces, err := net.Interfaces()
	if err != nil {
		return nil
	}
	var out []string
	for _, ifc := range ifaces {
		if ifc.Flags&net.FlagUp == 0 || ifc.Flags&net.FlagLoopback != 0 || virtual(ifc.Name) {
			continue
		}
		addrs, _ := ifc.Addrs()
		for _, a := range addrs {
			ipn, ok := a.(*net.IPNet)
			if !ok || ipn.IP.IsLoopback() || ipn.IP.IsLinkLocalUnicast() || ipn.IP.IsMulticast() {
				continue
			}
			out = append(out, net.JoinHostPort(ipn.IP.String(), port))
		}
	}
	return out
}

func virtual(name string) bool {
	for _, p := range []string{"docker", "br-", "veth", "virbr", "vmnet", "vboxnet", "cni", "flannel", "kube", "tailscale", "zt", "lxc", "lxd"} {
		if strings.HasPrefix(strings.ToLower(name), p) {
			return true
		}
	}
	return false
}

// Route holds a storage's direct addresses and whether they work, for one
// client. It is shared by every stream to that storage.
type Route struct {
	mu        sync.Mutex
	addrs     []string
	working   string    // address of the last direct stream that worked
	retryAt   time.Time // no direct attempts before this after a failure
	failures  int
	announced atomic.Pointer[string] // last logged state
}

// SetAddrs replaces the storage's announced addresses.
func (r *Route) SetAddrs(addrs []string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if strings.Join(addrs, ",") != strings.Join(r.addrs, ",") {
		r.addrs = append([]string(nil), addrs...)
		r.retryAt, r.failures = time.Time{}, 0
		if !slices.Contains(addrs, r.working) {
			r.working = ""
		}
	}
}

// String is "direct <address>", or "relay" when not connected directly.
func (r *Route) String() string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.working != "" {
		return "direct " + r.working
	}
	return "relay"
}

// Direct reports whether the latest stream went directly to the storage.
func (r *Route) Direct() bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.working != ""
}

// candidates returns the addresses to try now, the working one first.
func (r *Route) candidates() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.addrs) == 0 || time.Now().Before(r.retryAt) {
		return nil
	}
	out := make([]string, 0, len(r.addrs))
	if r.working != "" {
		out = append(out, r.working)
	}
	for _, a := range r.addrs {
		if a != r.working {
			out = append(out, a)
		}
	}
	return out
}

func (r *Route) succeeded(addr string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.working, r.failures = addr, 0
}

// failed backs off direct attempts: 30 s, then doubling up to 10 minutes.
func (r *Route) failed(denied bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.working = ""
	r.failures++
	wait := 30 * time.Second << min(r.failures-1, 5)
	if denied || wait > 10*time.Minute {
		wait = 10 * time.Minute
	}
	r.retryAt = time.Now().Add(wait)
}

// dialTimeout bounds one direct connection attempt; addresses of another
// network fail fast instead of delaying the relay fallback.
var dialTimeout = 1500 * time.Millisecond

// Opener opens streams to one storage directly when possible and through
// Relay otherwise.
type Opener struct {
	Relay     protocol.Opener
	Route     *Route
	StorageID string
	Identity  *identity.Identity
	Session   uint64 // the client's relay session
	Security  *protocol.Security
	Log       *slog.Logger
}

// Direct reports whether streams currently bypass the relay.
func (o Opener) Direct() bool { return o.Route.Direct() }

func (o Opener) Open() (net.Conn, error) {
	if o.Route == nil || o.Identity == nil {
		return o.Relay.Open()
	}
	if cands := o.Route.candidates(); len(cands) > 0 {
		for _, addr := range cands {
			st, err := o.dial(addr)
			if err == nil {
				o.Route.succeeded(addr)
				o.logState("direct " + addr)
				return st, nil
			}
			var denied *deniedError
			if errors.As(err, &denied) {
				o.Route.failed(true)
				o.logState("relay (direct connection refused by the storage)")
				return o.Relay.Open()
			}
		}
		o.Route.failed(false)
		o.logState("relay (storage not reachable directly)")
	}
	return o.Relay.Open()
}

func (o Opener) logState(state string) {
	if o.Log == nil || o.Route == nil {
		return
	}
	if prev := o.Route.announced.Swap(&state); prev == nil || *prev != state {
		if strings.HasPrefix(state, "direct") {
			o.Log.Info("using a direct connection to the storage", "storage", o.StorageID, "route", state)
		} else if prev != nil {
			o.Log.Info("direct connection to the storage unavailable; using the relay", "storage", o.StorageID, "route", state)
		}
	}
}

type deniedError struct{}

func (*deniedError) Error() string { return "direct connection refused by the storage" }

func (o Opener) dial(addr string) (net.Conn, error) {
	conn, err := net.DialTimeout("tcp", addr, dialTimeout)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		tc.SetKeepAlive(true)
		tc.SetKeepAlivePeriod(15 * time.Second)
	}
	_ = conn.SetDeadline(time.Now().Add(setupTimeout))
	tc, err := e2e.Client(conn, o.Identity, o.StorageID)
	if err != nil {
		conn.Close()
		return nil, err
	}
	_ = tc.SetDeadline(time.Now().Add(setupTimeout))
	pre := binary.BigEndian.AppendUint64(magic[:], o.Session)
	if _, err := tc.Write(pre); err != nil {
		tc.Close()
		return nil, err
	}
	var b [1]byte
	if _, err := io.ReadFull(tc, b[:]); err != nil {
		tc.Close()
		return nil, fmt.Errorf("direct stream setup: %w", err)
	}
	if b[0] != statusOK && b[0] != statusOKPlain {
		tc.Close()
		return nil, &deniedError{}
	}
	_ = tc.SetDeadline(time.Time{})
	if o.Security != nil {
		o.Security.SetDirect(e2e.Describe(tc), b[0] == statusOK)
	}
	return tc, nil
}
