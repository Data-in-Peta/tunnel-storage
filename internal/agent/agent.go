// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package agent maintains the outbound connection from the storage and
// client binaries to the public server, reconnecting with backoff.
package agent

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/crypto"
	"storage-tunnel/internal/direct"
	"storage-tunnel/internal/identity"
	"storage-tunnel/internal/mux"
	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/transport"
	"storage-tunnel/internal/version"
)

type Options struct {
	Role     protocol.Role
	Name     string
	Identity *identity.Identity
	Upstream config.Upstream
	Features []string
	Log      *slog.Logger
	// NoDirect keeps all storage traffic on the relay, even when a
	// storage accepts direct connections on the same network.
	NoDirect bool
	// FailbackEvery is how often an agent on a backup relay checks whether
	// the main server is back (default 1 minute).
	FailbackEvery time.Duration
	// OnServerPin is called when the server certificate was trusted for the
	// first time, so the caller can save the pin.
	OnServerPin func(pin string)
	// OnConnect runs for the lifetime of each session and must return once
	// ctx is cancelled. When nil the agent only keeps the session alive.
	OnConnect func(ctx context.Context, s *Session) error
}

// Session is one login to the server. Mux is the first connection and
// carries control traffic (heartbeats, discovery, announcements); file
// streams use the extra data lanes when there are any.
type Session struct {
	Mux     *mux.Session
	Welcome *protocol.Welcome
	rtt     atomic.Int64

	identity *identity.Identity
	secMu    sync.Mutex
	security map[string]*protocol.Security
	routes   map[string]*direct.Route // by storage ID; guarded by secMu
	noDirect bool
	log      *slog.Logger

	// ctx ends when Mux closes; data lanes follow it.
	ctx      context.Context
	activity *transport.Activity // on Mux's connection
	laneMu   sync.Mutex
	lanes    []*mux.Session
	accepted chan net.Conn
}

func newSession(m *mux.Session, act *transport.Activity, w *protocol.Welcome, o Options) *Session {
	ctx, cancel := context.WithCancel(context.Background())
	log := o.Log
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	s := &Session{Mux: m, Welcome: w, identity: o.Identity, security: map[string]*protocol.Security{},
		routes: map[string]*direct.Route{}, noDirect: o.NoDirect, log: log,
		ctx: ctx, activity: act, accepted: make(chan net.Conn, 64)}
	go func() {
		<-m.CloseChan()
		cancel()
	}()
	go s.acceptFrom(m)
	return s
}

// acceptFrom passes streams the server opens on m to Accept.
func (s *Session) acceptFrom(m *mux.Session) {
	for {
		st, err := m.Accept()
		if err != nil {
			return
		}
		select {
		case s.accepted <- st:
		case <-s.ctx.Done():
			st.Close()
			return
		}
	}
}

// Accept returns the next stream the server opened on any of the
// session's connections.
func (s *Session) Accept() (net.Conn, error) {
	select {
	case st := <-s.accepted:
		return st, nil
	case <-s.ctx.Done():
		return nil, errSessionClosed
	}
}

// Lanes is the number of connections to the server in use.
func (s *Session) Lanes() int {
	s.laneMu.Lock()
	defer s.laneMu.Unlock()
	return 1 + len(s.lanes)
}

// data opens file streams on the least busy data lane.
type data struct{ s *Session }

// Open picks a lane and opens the stream under one lock, so streams opened
// at the same moment by several workers spread over the lanes.
func (d data) Open() (net.Conn, error) {
	s := d.s
	s.laneMu.Lock()
	best, bestN := s.Mux, -1
	for _, l := range s.lanes {
		if l.IsClosed() {
			continue
		}
		if n := l.NumStreams(); bestN < 0 || n < bestN {
			best, bestN = l, n
		}
	}
	st, err := best.Open()
	s.laneMu.Unlock()
	if err != nil && best != s.Mux {
		return s.Mux.Open()
	}
	return st, err
}

func (s *Session) setLane(m *mux.Session, add bool) {
	s.laneMu.Lock()
	defer s.laneMu.Unlock()
	for i, l := range s.lanes {
		if l == m {
			s.lanes = append(s.lanes[:i], s.lanes[i+1:]...)
			break
		}
	}
	if add {
		s.lanes = append(s.lanes, m)
	}
}

// startLanes opens the extra connections and keeps them up for the life of
// the session. It waits up to wait for the first attempts, so streams
// opened right after it spread over all lanes.
func (s *Session) startLanes(o Options, tlsConf *tls.Config, wait time.Duration) {
	n := o.Upstream.Connections - 1
	if n <= 0 {
		return
	}
	tlsConf, err := s.laneTLS(o, tlsConf)
	if err != nil {
		o.Log.Warn("cannot open extra connections", "err", err)
		return
	}
	var wg sync.WaitGroup
	wg.Add(n)
	for range n {
		go s.keepLane(o, tlsConf, sync.OnceFunc(wg.Done))
	}
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(wait):
	}
}

// laneTLS makes lanes trust exactly the certificate the first connection
// verified (also right after trust on first use, without re-learning it).
func (s *Session) laneTLS(o Options, tlsConf *tls.Config) (*tls.Config, error) {
	tc, ok := s.activity.Conn.(*tls.Conn)
	if !ok || tlsConf == nil {
		return tlsConf, nil
	}
	certs := tc.ConnectionState().PeerCertificates
	if len(certs) == 0 {
		return nil, errors.New("server sent no certificate")
	}
	c := o.Upstream.TLS
	c.PinSHA256 = crypto.Pin(certs[0])
	return crypto.ClientTLSConfig(c, o.Upstream.Address, nil)
}

// keepLane keeps one data lane joined to the session, reconnecting it when
// it drops, until the session ends. tried is called after the first attempt.
func (s *Session) keepLane(o Options, tlsConf *tls.Config, tried func()) {
	bo := backoff{min: time.Second, max: o.Upstream.MaxReconnect}
	for {
		m, _, _, err := dial(s.ctx, o, tlsConf, s.Welcome.SessionID)
		tried()
		if err == nil {
			start := time.Now()
			s.setLane(m, true)
			go s.acceptFrom(m)
			select {
			case <-m.CloseChan():
			case <-s.ctx.Done():
			}
			m.Close()
			s.setLane(m, false)
			if time.Since(start) > stableAfter {
				bo.reset()
			}
		}
		if s.ctx.Err() != nil {
			return
		}
		if re := (*protocol.RemoteError)(nil); errors.As(err, &re) && re.Code == protocol.CodeUnavailable {
			return // the server no longer knows this session
		}
		o.Log.Debug("data lane down; reconnecting", "err", err)
		select {
		case <-s.ctx.Done():
			return
		case <-time.After(bo.next()):
		}
	}
}

// Security reports how streams to a storage are protected end to end:
// "" before the first stream, "none", or the cipher in use.
func (s *Session) Security(storageID string) string { return s.securityOf(storageID).String() }

func (s *Session) securityOf(storageID string) *protocol.Security {
	s.secMu.Lock()
	defer s.secMu.Unlock()
	sec := s.security[storageID]
	if sec == nil {
		sec = &protocol.Security{}
		s.security[storageID] = sec
	}
	return sec
}

// StorageEncrypts reports whether a storage requires end-to-end encryption
// (its setting, not just how the latest stream travelled).
func (s *Session) StorageEncrypts(storageID string) bool {
	return s.securityOf(storageID).StorageEncrypts()
}

// RTT is the latest application-level round trip to the server.
func (s *Session) RTT() time.Duration { return time.Duration(s.rtt.Load()) }

// Relay opens streams answered by the server itself.
func (s *Session) Relay() protocol.Opener {
	return protocol.KindOpener{O: s.Mux, Kind: protocol.StreamRelay}
}

// Peer opens streams to one storage: directly when it is reachable on the
// same network, through the server otherwise.
func (s *Session) Peer(storageID string) protocol.Opener { return s.PeerFor(storageID, nil) }

// PeerFor is Peer, refusing unencrypted streams while requireEncryption
// returns true (e.g. copies of an encrypted folder to a replica).
func (s *Session) PeerFor(storageID string, requireEncryption func() bool) protocol.Opener {
	relay := protocol.PeerOpener{O: data{s}, StorageID: storageID, Identity: s.identity, Security: s.securityOf(storageID),
		RequireEncryption: requireEncryption}
	if s.noDirect {
		return relay
	}
	session, err := strconv.ParseUint(s.Welcome.SessionID, 10, 64)
	if err != nil {
		return relay
	}
	return direct.Opener{Relay: relay, Route: s.route(storageID), StorageID: storageID, Identity: s.identity,
		Session: session, Security: s.securityOf(storageID), Log: s.log}
}

func (s *Session) route(storageID string) *direct.Route {
	s.secMu.Lock()
	defer s.secMu.Unlock()
	r := s.routes[storageID]
	if r == nil {
		r = &direct.Route{}
		s.routes[storageID] = r
	}
	return r
}

// Route describes how streams to a storage travel: "direct <address>" or
// "relay".
func (s *Session) Route(storageID string) string {
	if s.noDirect {
		return "relay"
	}
	return s.route(storageID).String()
}

// Announce tells the server this agent's current configuration.
func (s *Session) Announce(ctx context.Context, a *protocol.Announce) error {
	_, err := protocol.Call(ctx, s.Relay(), a)
	return err
}

// Replicas asks the server's directory for the healthy replicas of the
// folders with the given replica tags.
func (s *Session) Replicas(ctx context.Context, tags []string) ([]protocol.ReplicaInfo, error) {
	resp, err := protocol.Call(ctx, s.Relay(), &protocol.ListReplicas{Tags: tags})
	if err != nil {
		return nil, err
	}
	list, ok := resp.(*protocol.ReplicaList)
	if !ok {
		return nil, fmt.Errorf("unexpected reply %T", resp)
	}
	return list.Replicas, nil
}

// Storages lists the online storages that share with this client.
func (s *Session) Storages(ctx context.Context) ([]protocol.StorageInfo, error) {
	resp, err := protocol.Call(ctx, s.Relay(), &protocol.ListStorages{})
	if err != nil {
		return nil, err
	}
	list, ok := resp.(*protocol.StorageList)
	if !ok {
		return nil, fmt.Errorf("unexpected reply %T", resp)
	}
	addrs := map[string][]string{}
	for _, r := range list.Direct {
		addrs[r.StorageID] = r.Addrs
	}
	for _, st := range list.Storages {
		s.route(st.ID).SetAddrs(addrs[st.ID])
	}
	return list.Storages, nil
}

var errSessionClosed = errors.New("session closed")

// stableAfter is how long a session must last before backoff resets.
const stableAfter = 30 * time.Second

func tlsFor(o *Options) (*tls.Config, error) {
	if o.Upstream.Transport != config.TransportTLS {
		return nil, nil
	}
	var onPin func(string)
	if o.OnServerPin != nil {
		onPin = func(pin string) {
			// Pin from now on, also for reconnects within this process.
			o.Upstream.TLS.PinSHA256 = pin
			o.OnServerPin(pin)
		}
	}
	return crypto.ClientTLSConfig(o.Upstream.TLS, o.Upstream.Address, onPin)
}

// Dial makes a single connection without reconnecting, for one-shot
// commands. Close the returned session's Mux when done.
func Dial(ctx context.Context, o Options) (*Session, error) {
	var last error
	for _, addr := range o.Upstream.Addresses() {
		o.Upstream.Address = addr
		tlsConf, err := tlsFor(&o)
		if err != nil {
			return nil, err
		}
		m, act, welcome, err := dial(ctx, o, tlsConf, "")
		if err != nil {
			if !errors.As(err, new(unreachable)) || ctx.Err() != nil {
				return nil, err
			}
			last = err
			continue
		}
		s := newSession(m, act, welcome, o)
		s.startLanes(o, tlsConf, o.Upstream.DialTimeout)
		return s, nil
	}
	return nil, last
}

// unreachable is a failure to reach or log in to a server, after which a
// backup server is tried.
type unreachable struct{ error }

func (u unreachable) Unwrap() error { return u.error }

// errFailback ends a session on a backup server when the main one is back.
var errFailback = errors.New("main server is back")

// Run connects and reconnects until ctx is cancelled.
func Run(ctx context.Context, o Options) error {
	if o.Upstream.Transport != config.TransportTLS {
		o.Log.Warn("transport is 'none': traffic is sent unencrypted")
	}
	bo := backoff{min: time.Second, max: o.Upstream.MaxReconnect}
	addrs := o.Upstream.Addresses()
	at := 0 // index of the server in use
	for {
		o.Upstream.Address = addrs[at]
		// Rebuilt each time so a pin learned on first use is enforced.
		tlsConf, err := tlsFor(&o)
		if err != nil {
			return err
		}
		main := ""
		if at > 0 {
			main = addrs[0]
		}
		start := time.Now()
		err = runOnce(ctx, o, tlsConf, main)
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, errFailback) {
			o.Log.Info("main server is back; moving to it", "server", addrs[0])
			at = 0
			bo.reset()
			continue
		}
		if time.Since(start) > stableAfter {
			bo.reset()
		}
		if errors.As(err, new(unreachable)) && len(addrs) > 1 {
			// Try the next server right away; wait only after all failed.
			if at = (at + 1) % len(addrs); at != 0 {
				o.Log.Warn("server unreachable; trying backup server", "err", err, "backup", addrs[at])
				continue
			}
		}
		delay := bo.next()
		var re *protocol.RemoteError
		if errors.As(err, &re) && re.Code == protocol.CodeUnauthorized {
			o.Log.Error("server rejected this machine", "err", err, "retry_in", delay)
		} else {
			o.Log.Warn("disconnected from server", "err", err, "retry_in", delay)
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(delay):
		}
	}
}

// dial connects and logs in; join is the session ID for a data lane, or ""
// for a new session.
func dial(ctx context.Context, o Options, tlsConf *tls.Config, join string) (*mux.Session, *transport.Activity, *protocol.Welcome, error) {
	conn, err := transport.Dial(ctx, o.Upstream.Address, tlsConf, o.Upstream.DialTimeout)
	if err != nil {
		return nil, nil, nil, unreachable{fmt.Errorf("cannot reach server %s: %w", o.Upstream.Address, err)}
	}
	act := transport.Track(conn)
	m, err := mux.Client(act, o.Log)
	if err != nil {
		conn.Close()
		return nil, nil, nil, err
	}
	welcome, err := hello(m, o, join)
	if err != nil {
		m.Close()
		if !errors.As(err, new(*protocol.RemoteError)) {
			err = unreachable{err}
		}
		return nil, nil, nil, err
	}
	return m, act, welcome, nil
}

// runOnce runs one session. On a backup server, main is the main server's
// address: the session ends with errFailback once that answers again.
func runOnce(ctx context.Context, o Options, tlsConf *tls.Config, main string) error {
	m, act, welcome, err := dial(ctx, o, tlsConf, "")
	if err != nil {
		return err
	}
	defer m.Close()

	sctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-m.CloseChan():
			cancel()
		case <-sctx.Done():
			m.Close() // unblocks Accept in OnConnect
		}
	}()

	s := newSession(m, act, welcome, o)
	s.startLanes(o, tlsConf, o.Upstream.DialTimeout)
	o.Log.Info("connected to server", "server", o.Upstream.Address, "backup", main != "", "id", welcome.AgentID,
		"session", welcome.SessionID, "connections", s.Lanes(), "server_version", welcome.ServerVersion)
	go heartbeat(sctx, s, o.Upstream.Heartbeat, o.Log)
	var back atomic.Bool
	if main != "" {
		go func() {
			if s.waitForMain(sctx, o, tlsConf, main) {
				back.Store(true)
				cancel()
			}
		}()
	}

	if o.OnConnect != nil {
		if err := o.OnConnect(sctx, s); err != nil && ctx.Err() == nil && !back.Load() {
			return err
		}
	} else {
		<-sctx.Done()
	}
	if back.Load() {
		return errFailback
	}
	return errSessionClosed
}

// waitForMain reports true once the main server accepts connections again
// (with the certificate this session trusts), false when ctx ends first.
func (s *Session) waitForMain(ctx context.Context, o Options, tlsConf *tls.Config, main string) bool {
	every := o.FailbackEvery
	if every <= 0 {
		every = time.Minute
	}
	o.Upstream.Address = main
	probeTLS, err := s.laneTLS(o, tlsConf)
	if err != nil {
		return false
	}
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return false
		case <-t.C:
		}
		conn, err := transport.Dial(ctx, main, probeTLS, o.Upstream.DialTimeout)
		if err == nil {
			conn.Close()
			return true
		}
		o.Log.Debug("main server still unreachable", "server", main, "err", err)
	}
}

// hello runs the identity handshake: Hello, sign the Challenge, Welcome.
func hello(m *mux.Session, o Options, join string) (*protocol.Welcome, error) {
	ctrl, err := m.Open()
	if err != nil {
		return nil, err
	}
	defer ctrl.Close()
	_ = ctrl.SetDeadline(time.Now().Add(o.Upstream.DialTimeout))

	c := protocol.NewConn(ctrl)
	err = c.WriteMsg(1, &protocol.Hello{
		ProtoVersion: protocol.Version,
		Role:         o.Role,
		PublicKey:    o.Identity.PublicKey(),
		AgentName:    o.Name,
		AgentVersion: version.Version,
		OS:           runtime.GOOS + "/" + runtime.GOARCH,
		Features:     o.Features,
		Join:         join,
	})
	if err != nil {
		return nil, fmt.Errorf("send hello: %w", err)
	}
	for {
		_, msg, err := c.ReadMsg()
		if err != nil {
			return nil, fmt.Errorf("handshake: %w", err)
		}
		switch r := msg.(type) {
		case *protocol.Challenge:
			sig := o.Identity.Sign(identity.ChallengeMessage(r.Nonce, uint8(o.Role)))
			if err := c.WriteMsg(2, &protocol.Proof{Signature: sig}); err != nil {
				return nil, fmt.Errorf("send proof: %w", err)
			}
		case *protocol.Welcome:
			return r, nil
		case *protocol.Error:
			return nil, r.Err()
		default:
			return nil, fmt.Errorf("unexpected %T during handshake", msg)
		}
	}
}

// heartbeat pings the server; repeated failures on a connection that also
// receives nothing else close the session so Run reconnects instead of
// hanging on a dead link. A late reply while data keeps arriving only means
// the link is busy.
func heartbeat(ctx context.Context, s *Session, every time.Duration, log *slog.Logger) {
	t := time.NewTicker(every)
	defer t.Stop()
	failures := 0
	for nonce := uint64(1); ; nonce++ {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		pctx, cancel := context.WithTimeout(ctx, every)
		start := time.Now()
		_, err := protocol.Call(pctx, s.Relay(), &protocol.Ping{Nonce: nonce, UnixNano: start.UnixNano()})
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			if s.activity != nil && s.activity.Idle() < every {
				log.Debug("heartbeat reply late on a busy link", "err", err)
				continue
			}
			failures++
			log.Warn("heartbeat failed", "err", err, "failures", failures)
			if failures >= 2 {
				s.Mux.Close()
				return
			}
			continue
		}
		failures = 0
		s.rtt.Store(int64(time.Since(start)))
		log.Debug("heartbeat", "rtt", s.RTT())
	}
}

type backoff struct {
	min, max, cur time.Duration
}

func (b *backoff) reset() { b.cur = 0 }

// next returns an exponentially growing delay with +/-20% jitter.
func (b *backoff) next() time.Duration {
	if b.cur == 0 {
		b.cur = b.min
	} else {
		b.cur = min(b.cur*2, b.max)
	}
	jitter := 0.8 + 0.4*rand.Float64()
	return time.Duration(float64(b.cur) * jitter)
}
