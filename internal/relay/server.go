// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package relay is the public server. Storage and client agents dial it and
// prove their ID by signing a challenge. Each storage announces which client
// IDs it shares with; the relay routes a client's streams only to storages
// that granted it, so one server connects many storages to many clients.
//
// The relay keeps a directory of every connected agent: its health, its
// announced configuration and the replicas of each shared folder. The
// directory is sharded, so agents never wait on one global lock.
package relay

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/identity"
	"storage-tunnel/internal/mux"
	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/transport"
	"storage-tunnel/internal/update"
	"storage-tunnel/internal/version"
)

// agentConfig is what an agent last announced. It is replaced as a whole,
// never modified, so readers need no lock.
type agentConfig struct {
	Name     string
	Encrypt  bool
	Clients  set // clients granted at least one folder
	Shares   []protocol.AnnouncedShare
	Replicas set // verified replica tags this storage keeps copies for
	Settings []string
	Problems []string
	// Skew is how far the agent's clock is ahead of the server's (negative
	// when behind) when it last announced; 0 when unknown.
	Skew time.Duration
	// Direct are a storage's addresses for direct client connections.
	Direct []string
}

var emptyConfig = &agentConfig{Clients: set{}, Replicas: set{}}

// Session is one connected agent. Exported fields form the snapshot
// returned by Sessions.
type Session struct {
	ID        uint64
	AgentID   string
	Role      protocol.Role
	AgentName string
	OS        string
	Version   string
	Remote    string
	Since     time.Time
	// BytesIn/BytesOut count forwarded payload as seen from this agent.
	BytesIn  uint64
	BytesOut uint64
	// Grants lists the client IDs a storage shares with.
	Grants []string
	// Lanes counts the connections of this session, including the first.
	Lanes int
	// Healthy is false once the agent's connection has been silent too long.
	Healthy bool
	Idle    time.Duration
	// Announced configuration and modes.
	Encrypt  bool
	Shares   []protocol.AnnouncedShare
	Replicas []string
	Settings []string
	Problems []string
	Skew     time.Duration

	mux      *mux.Session
	act      *transport.Activity
	bytesIn  *atomic.Uint64
	bytesOut *atomic.Uint64
	cfg      *atomic.Pointer[agentConfig]
	lanesMu  *sync.Mutex
	lanes    []*mux.Session // extra data connections; guarded by lanesMu
	openMu   *sync.Mutex
	peers    *sync.Map // client only: storage IDs it opened streams to
	reqs     *bucket   // request rate limit
}

func (sess *Session) config() *agentConfig { return sess.cfg.Load() }

func (sess *Session) closeAll() {
	sess.mux.Close()
	sess.lanesMu.Lock()
	for _, l := range sess.lanes {
		l.Close()
	}
	sess.lanes = nil
	sess.lanesMu.Unlock()
}

// healthyIdle is how long an agent may send nothing and still count as
// healthy. Agents answer keepalives every mux.KeepAliveInterval.
const healthyIdle = 2 * mux.KeepAliveInterval

func (sess *Session) healthy() bool {
	return !sess.mux.IsClosed() && sess.act.Idle() < healthyIdle
}

// replicaGrant is what the owner of a folder announced for its replica tag.
// It is kept after the owner disconnects, so copies keep flowing to the
// replicas while clients finish writing.
type replicaGrant struct {
	Owner    string
	Share    string
	ReadOnly bool
	Clients  set
	Allowed  set // storage IDs that may keep copies; empty = any proven
}

func (g *replicaGrant) admits(storageID string) bool {
	return len(g.Allowed) == 0 || g.Allowed.has(storageID)
}

type Server struct {
	cfg    *config.Server
	log    *slog.Logger
	nextID atomic.Uint64
	idle   atomic.Int64 // idle limit in nanoseconds
	allow  atomic.Pointer[set]
	limits atomic.Pointer[Limits]
	conns  *ipLimiter
	hsSem  atomic.Pointer[chan struct{}]

	storages *shardMap[string, *Session] // by agent ID
	clients  *shardMap[uint64, *Session] // by session ID
	// byClient indexes client ID -> storages granting it. Entries may be
	// stale; lookups confirm them against the storage's configuration.
	byClient *shardMap[string, set]
	// replicaGrants holds replica tag -> folder owner and its clients.
	replicaGrants *shardMap[string, *replicaGrant]
	// holders indexes replica tag -> storages keeping copies (may be stale).
	holders *shardMap[string, set]
	offline offlineList
	alerter atomic.Pointer[Alerter]
}

// SetStandby makes this a backup relay, which does not report agents that
// leave (they go back to the main server) as offline.
func (s *Server) SetStandby(on bool) {
	d := time.Duration(0)
	if on {
		d = -1
	}
	s.SetOfflineAfter(d)
}

// SetOfflineAfter changes how long an agent must be gone before it is
// listed as offline (tests).
func (s *Server) SetOfflineAfter(d time.Duration) {
	s.offline.mu.Lock()
	s.offline.after = d
	s.offline.mu.Unlock()
}

// SetAlerter makes the alerter's counters part of the metrics.
func (s *Server) SetAlerter(a *Alerter) { s.alerter.Store(a) }

func New(cfg *config.Server, log *slog.Logger) *Server {
	s := &Server{
		cfg: cfg, log: log,
		storages:      newShardMap[string, *Session](),
		clients:       newShardMap[uint64, *Session](),
		byClient:      newShardMap[string, set](),
		replicaGrants: newShardMap[string, *replicaGrant](),
		holders:       newShardMap[string, set](),
		conns:         newIPLimiter(),
	}
	s.SetAllow(cfg.Allow)
	s.SetIdleLimit(defaultIdleLimit)
	s.SetLimits(DefaultLimits())
	return s
}

// SetLimits replaces the flood and abuse limits (for new connections).
func (s *Server) SetLimits(l Limits) {
	s.limits.Store(&l)
	sem := make(chan struct{}, l.MaxHandshakes)
	s.hsSem.Store(&sem)
}

// SetIdleLimit changes how long an agent connection may receive nothing
// before it is considered dead and closed.
func (s *Server) SetIdleLimit(d time.Duration) { s.idle.Store(int64(d)) }

// SetAllow replaces the allow-list and disconnects agents no longer on it.
func (s *Server) SetAllow(ids []string) {
	allow := newSet(ids)
	s.allow.Store(&allow)
	s.forEach(func(sess *Session) {
		if !s.allowed(sess.AgentID) {
			s.log.Info("agent no longer allowed; disconnecting", "agent_id", sess.AgentID, "role", sess.Role)
			sess.closeAll()
		}
	})
}

func (s *Server) allowed(id string) bool {
	a := *s.allow.Load()
	return len(a) == 0 || a.has(id)
}

func (s *Server) forEach(fn func(*Session)) {
	s.storages.Range(func(_ string, sess *Session) bool { fn(sess); return true })
	s.clients.Range(func(_ uint64, sess *Session) bool { fn(sess); return true })
}

// Serve accepts connections on ln until ctx is cancelled.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	stop := context.AfterFunc(ctx, func() { ln.Close() })
	defer stop()
	go func() {
		t := time.NewTicker(time.Minute)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				s.conns.sweep(10 * time.Minute)
			}
		}
	}()
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return nil
			}
			s.log.Warn("accept failed", "err", err)
			time.Sleep(100 * time.Millisecond)
			continue
		}
		l := s.limits.Load()
		if !s.conns.get(hostOf(conn.RemoteAddr())).take(1, l.ConnRate, l.ConnBurst, time.Now()) {
			// Too many connections from this address: drop without a word.
			s.log.Debug("connection rate limit", "remote", conn.RemoteAddr().String())
			conn.Close()
			continue
		}
		go s.handleConn(ctx, conn)
	}
}

// snapshot copies sess with its current counters and configuration.
func (sess *Session) snapshot() Session {
	sess.lanesMu.Lock()
	c := *sess
	c.Lanes = 1 + len(sess.lanes)
	sess.lanesMu.Unlock()
	c.BytesIn, c.BytesOut = sess.bytesIn.Load(), sess.bytesOut.Load()
	cfg := sess.config()
	if cfg.Name != "" {
		c.AgentName = cfg.Name
	}
	for id := range cfg.Clients {
		c.Grants = append(c.Grants, id)
	}
	sort.Strings(c.Grants)
	for id := range cfg.Replicas {
		c.Replicas = append(c.Replicas, id)
	}
	sort.Strings(c.Replicas)
	c.Encrypt, c.Shares, c.Settings, c.Problems, c.Skew = cfg.Encrypt, cfg.Shares, cfg.Settings, cfg.Problems, cfg.Skew
	c.Healthy, c.Idle = sess.healthy(), sess.act.Idle()
	c.mux, c.act, c.bytesIn, c.bytesOut, c.cfg, c.lanesMu, c.lanes, c.openMu, c.peers = nil, nil, nil, nil, nil, nil, nil, nil, nil
	return c
}

// Sessions returns a snapshot of connected agents.
func (s *Server) Sessions() []Session {
	var out []Session
	s.forEach(func(sess *Session) { out = append(out, sess.snapshot()) })
	sort.Slice(out, func(i, j int) bool {
		if out[i].Role != out[j].Role {
			return out[i].Role < out[j].Role
		}
		return out[i].ID < out[j].ID
	})
	return out
}

func (s *Server) handleConn(ctx context.Context, conn net.Conn) {
	defer conn.Close()
	remote := conn.RemoteAddr().String()
	log := s.log.With("remote", remote)

	sem := *s.hsSem.Load()
	select {
	case sem <- struct{}{}:
	default:
		log.Debug("too many handshakes in progress; dropping connection")
		return
	}
	l := s.limits.Load()
	penalize := func() { s.conns.get(hostOf(conn.RemoteAddr())).charge(l.FailCost, l.ConnRate, l.ConnBurst, time.Now()) }
	if err := transport.Handshake(conn, s.cfg.HandshakeLimit); err != nil {
		<-sem
		penalize()
		log.Debug("tls handshake failed", "err", err)
		return
	}
	act := transport.Track(conn)
	m, err := mux.Server(act, log)
	if err != nil {
		log.Debug("mux setup failed", "err", err)
		return
	}
	defer m.Close()
	stop := context.AfterFunc(ctx, func() { m.Close() })
	defer stop()
	go watchIdle(m, act, time.Duration(s.idle.Load()), log)

	sess, lane, err := s.handshake(m, act, remote)
	<-sem
	if err != nil {
		penalize()
		log.Debug("agent rejected", "err", err)
		return
	}
	log = log.With("role", sess.Role, "agent_id", sess.AgentID, "agent", sess.AgentName, "session", sess.ID)
	if lane {
		log.Debug("data lane connected")
		defer s.leave(sess, m)
		s.acceptStreams(ctx, sess, m, log)
		return
	}
	log.Info("agent connected", "os", sess.OS, "version", sess.Version)
	defer func() {
		s.unregister(sess)
		log.Info("agent disconnected", "duration", time.Since(sess.Since).Round(time.Second),
			"bytes_in", sess.bytesIn.Load(), "bytes_out", sess.bytesOut.Load())
	}()

	s.acceptStreams(ctx, sess, m, log)
}

// defaultIdleLimit closes agent connections that received nothing for this long.
// Agents answer the keepalive pings sent every mux.KeepAliveInterval, so
// only a dead path (e.g. a network that drops packets silently) gets here;
// noticing it early marks a storage offline instead of letting client
// requests hang on it.
const defaultIdleLimit = 3 * mux.KeepAliveInterval

func watchIdle(m *mux.Session, act *transport.Activity, idleLimit time.Duration, log *slog.Logger) {
	t := time.NewTicker(idleLimit / 6)
	defer t.Stop()
	for {
		select {
		case <-m.CloseChan():
			return
		case <-t.C:
			if idle := act.Idle(); idle > idleLimit {
				log.Warn("agent connection silent; closing it", "idle", idle.Round(time.Second))
				m.Close()
				return
			}
		}
	}
}

func (s *Server) acceptStreams(ctx context.Context, sess *Session, m *mux.Session, log *slog.Logger) {
	for {
		st, err := m.Accept()
		if err != nil {
			return
		}
		go s.handleStream(ctx, sess, st, log)
	}
}

// storageLanes opens streams to a storage on its least busy data lane, or
// on its first connection when it has no extra lanes.
type storageLanes struct{ sess *Session }

// Open picks and opens under one lock so concurrent streams spread out.
func (o storageLanes) Open() (net.Conn, error) {
	o.sess.openMu.Lock()
	defer o.sess.openMu.Unlock()
	o.sess.lanesMu.Lock()
	best, bestN := o.sess.mux, -1
	for _, l := range o.sess.lanes {
		if l.IsClosed() {
			continue
		}
		if n := l.NumStreams(); bestN < 0 || n < bestN {
			best, bestN = l, n
		}
	}
	o.sess.lanesMu.Unlock()
	st, err := best.Open()
	if err != nil && best != o.sess.mux {
		return o.sess.mux.Open()
	}
	return st, err
}

func (s *Server) handleStream(ctx context.Context, sess *Session, st net.Conn, log *slog.Logger) {
	defer st.Close()
	kind, err := protocol.ReadKind(st, s.cfg.HandshakeLimit)
	if err != nil {
		return
	}
	switch kind {
	case protocol.StreamRelay:
		if protocol.AcceptStream(st) == nil {
			protocol.ServeStream(ctx, st, s.handler(sess, log), log)
		}
	case protocol.StreamPeer:
		target, err := protocol.ReadID(st)
		if err != nil {
			return
		}
		// Only clients reach into storages.
		if sess.Role != protocol.RoleClient {
			_ = protocol.RejectDenied(st)
			return
		}
		peer := s.storageFor(target, sess.AgentID)
		if peer == nil {
			_ = protocol.RejectUnavailable(st)
			return
		}
		sess.peers.Store(target, struct{}{})
		ps, status, err := protocol.OpenForClient(storageLanes{peer}, sess.ID, sess.AgentID)
		if err != nil {
			log.Debug("cannot open stream to storage", "storage", target, "err", err)
			_ = protocol.RejectUnavailable(st)
			return
		}
		defer ps.Close()
		if protocol.ForwardStatus(st, status) != nil {
			return
		}
		splice(st, ps, sess, peer)
	default:
		log.Debug("unknown stream kind", "kind", kind)
	}
}

var copyBufs = sync.Pool{New: func() any { b := make([]byte, 64<<10); return &b }}

type countingWriter struct {
	w net.Conn
	n []*atomic.Uint64
}

func (c countingWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	for _, ctr := range c.n {
		ctr.Add(uint64(n))
	}
	return n, err
}

// splice copies both directions between a client stream and a storage
// stream. A clean EOF half-closes the other side; an error tears down both.
func splice(cs, ss net.Conn, client, storage *Session) {
	var wg sync.WaitGroup
	pipe := func(dst, src net.Conn, ctrs ...*atomic.Uint64) {
		defer wg.Done()
		bp := copyBufs.Get().(*[]byte)
		defer copyBufs.Put(bp)
		_, err := io.CopyBuffer(countingWriter{dst, ctrs}, src, *bp)
		if err != nil {
			src.Close()
		}
		dst.Close()
	}
	wg.Add(2)
	go pipe(ss, cs, client.bytesOut, storage.bytesIn)
	go pipe(cs, ss, storage.bytesOut, client.bytesIn)
	wg.Wait()
}

// handshake runs Hello -> Challenge -> Proof -> Welcome on the first stream.
// lane is true when the connection joined an existing session.
func (s *Server) handshake(m *mux.Session, act *transport.Activity, remote string) (sess *Session, lane bool, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), s.cfg.HandshakeLimit)
	defer cancel()
	ctrl, err := m.AcceptStreamWithContext(ctx)
	if err != nil {
		return nil, false, err
	}
	defer ctrl.Close()
	_ = ctrl.SetDeadline(time.Now().Add(s.cfg.HandshakeLimit))

	c := protocol.NewConn(ctrl)
	reqID, msg, err := c.ReadMsg()
	if err != nil {
		return nil, false, err
	}
	reject := func(code protocol.ErrCode, msg string) error {
		_ = c.WriteMsg(reqID, &protocol.Error{Code: code, Message: msg})
		return errors.New(msg)
	}
	hello, ok := msg.(*protocol.Hello)
	if !ok {
		return nil, false, reject(protocol.CodeProtocol, "expected hello")
	}
	if hello.ProtoVersion != protocol.Version {
		return nil, false, reject(protocol.CodeUnsupported, fmt.Sprintf(
			"protocol version %d is not supported by this server (version %d); install the same release on all machines",
			hello.ProtoVersion, protocol.Version))
	}
	if hello.Role != protocol.RoleStorage && hello.Role != protocol.RoleClient {
		return nil, false, reject(protocol.CodeProtocol, "unknown role")
	}

	nonce := make([]byte, 32)
	_, _ = rand.Read(nonce)
	if err := c.WriteMsg(reqID, &protocol.Challenge{Nonce: nonce}); err != nil {
		return nil, false, err
	}
	reqID, msg, err = c.ReadMsg()
	if err != nil {
		return nil, false, err
	}
	proof, ok := msg.(*protocol.Proof)
	if !ok {
		return nil, false, reject(protocol.CodeProtocol, "expected proof")
	}
	if !identity.Verify(hello.PublicKey, identity.ChallengeMessage(nonce, uint8(hello.Role)), proof.Signature) {
		return nil, false, reject(protocol.CodeUnauthorized, "identity proof failed")
	}
	agentID := identity.IDFromKey(hello.PublicKey)

	if hello.Join != "" {
		sess = s.join(hello.Join, agentID, hello.Role, m)
		if sess == nil {
			return nil, false, reject(protocol.CodeUnavailable, "session to join is gone")
		}
		welcome := &protocol.Welcome{ProtoVersion: protocol.Version, SessionID: hello.Join,
			ServerVersion: version.Version, AgentID: agentID}
		if err := c.WriteMsg(reqID, welcome); err != nil {
			s.leave(sess, m)
			return nil, false, err
		}
		return sess, true, nil
	}

	cfg := new(atomic.Pointer[agentConfig])
	cfg.Store(emptyConfig)
	sess = &Session{
		ID:        s.nextID.Add(1),
		AgentID:   agentID,
		Role:      hello.Role,
		AgentName: hello.AgentName,
		OS:        hello.OS,
		Version:   hello.AgentVersion,
		Remote:    remote,
		Since:     time.Now(),
		mux:       m,
		act:       act,
		bytesIn:   new(atomic.Uint64),
		bytesOut:  new(atomic.Uint64),
		cfg:       cfg,
		lanesMu:   new(sync.Mutex),
		openMu:    new(sync.Mutex),
		peers:     new(sync.Map),
		reqs:      &bucket{},
	}
	if err := s.register(sess); err != nil {
		return nil, false, reject(protocol.CodeUnauthorized, err.Error())
	}
	welcome := &protocol.Welcome{
		ProtoVersion:  protocol.Version,
		SessionID:     strconv.FormatUint(sess.ID, 10),
		ServerVersion: version.Version,
		AgentID:       agentID,
	}
	if err := c.WriteMsg(reqID, welcome); err != nil {
		s.unregister(sess)
		return nil, false, err
	}
	return sess, false, nil
}

// join adds m as a data lane to the agent's live session with ID sessionID.
func (s *Server) join(sessionID, agentID string, role protocol.Role, m *mux.Session) *Session {
	var sess *Session
	if role == protocol.RoleStorage {
		sess, _ = s.storages.Load(agentID)
	} else if id, err := strconv.ParseUint(sessionID, 10, 64); err == nil {
		sess, _ = s.clients.Load(id)
	}
	if sess == nil || sess.AgentID != agentID || strconv.FormatUint(sess.ID, 10) != sessionID || sess.mux.IsClosed() {
		return nil
	}
	sess.lanesMu.Lock()
	sess.lanes = append(sess.lanes, m)
	sess.lanesMu.Unlock()
	return sess
}

func (s *Server) leave(sess *Session, m *mux.Session) {
	sess.lanesMu.Lock()
	defer sess.lanesMu.Unlock()
	for i, l := range sess.lanes {
		if l == m {
			sess.lanes = append(sess.lanes[:i], sess.lanes[i+1:]...)
			break
		}
	}
}

// register stores sess. A new storage session replaces (and closes) a stale
// one with the same ID, e.g. after the storage machine's network dropped.
// Several client sessions per ID are allowed (service plus CLI commands).
func (s *Server) register(sess *Session) error {
	if !s.allowed(sess.AgentID) {
		return fmt.Errorf("ID %s is not allowed on this server", sess.AgentID)
	}
	s.offline.returned(sess.Role, sess.AgentID)
	if sess.Role == protocol.RoleStorage {
		if old, ok := s.storages.Swap(sess.AgentID, sess); ok {
			s.log.Info("replacing previous storage session", "agent_id", sess.AgentID, "old_session", old.ID, "old_remote", old.Remote)
			old.closeAll()
		}
		return nil
	}
	s.clients.Store(sess.ID, sess)
	return nil
}

func (s *Server) clientConnected(id string) bool {
	found := false
	s.clients.Range(func(_ uint64, c *Session) bool {
		found = c.AgentID == id
		return !found
	})
	return found
}

func (s *Server) unregister(sess *Session) {
	sess.closeAll()
	if sess.Role == protocol.RoleStorage {
		if s.storages.DeleteIf(sess.AgentID, func(cur *Session) bool { return cur == sess }) {
			s.dropIndexes(sess.AgentID, sess.config(), emptyConfig)
			s.offline.left(sess.Role, sess.AgentID, sess.snapshotName())
		}
		return
	}
	if !s.clients.DeleteIf(sess.ID, func(cur *Session) bool { return cur == sess }) {
		return
	}
	// Only clients that announced themselves (the background service, not
	// one-off commands) are missed when they go.
	if sess.config() != emptyConfig && !s.clientConnected(sess.AgentID) {
		s.offline.left(sess.Role, sess.AgentID, sess.snapshotName())
	}
	// Let the storages this session used close the files it left open.
	sess.peers.Range(func(k, _ any) bool {
		st, ok := s.storages.Load(k.(string))
		if !ok {
			return true
		}
		go func() {
			if err := protocol.SendEvent(st.mux, &protocol.ClientGone{ClientID: sess.ID}); err != nil {
				s.log.Debug("client-gone notification failed", "storage", st.AgentID, "err", err)
			}
		}()
		return true
	})
}

// dropIndexes removes index entries the storage had in old but not in next.
func (s *Server) dropIndexes(storageID string, old, next *agentConfig) {
	for c := range old.Clients {
		if !next.Clients.has(c) {
			removeMember(s.byClient, c, storageID)
		}
	}
	for r := range old.Replicas {
		if !next.Replicas.has(r) {
			removeMember(s.holders, r, storageID)
		}
	}
}

// capStrings returns at most n entries of list.
func capStrings(list []string, n int) []string {
	if len(list) > n {
		return list[:n]
	}
	return list
}

// announce applies a storage's new configuration to the directory. Replica
// claims whose proof does not verify are dropped silently: the storage gets
// the same answer either way, so wrong replica IDs cannot be guessed by
// trying.
func (s *Server) announce(sess *Session, m *protocol.Announce, log *slog.Logger) {
	l := s.limits.Load()
	next := &agentConfig{Name: m.Name, Encrypt: m.Encrypt, Clients: newSet(capStrings(m.Clients, l.MaxClients)),
		Replicas: set{}, Settings: capStrings(m.Settings, l.MaxSettings)}
	if next.Name == "" {
		next.Name = sess.config().Name
	}
	s.health(sess, next, m, log)
	next.Direct = validAddrs(m.Direct)
	shares := m.Shares
	if len(shares) > l.MaxShares {
		shares = shares[:l.MaxShares]
	}
	for _, sh := range shares {
		c := sh.Replica
		if c.Tag != "" && !identity.VerifyReplica(c.Key, c.Tag, identity.ReplicaOwnerRole, sess.AgentID, c.Proof) {
			log.Debug("ignoring unproven replica claim", "share", sh.Name)
			sh.Replica = protocol.ReplicaClaim{}
		}
		sh.Clients = capStrings(sh.Clients, l.MaxClients)
		sh.AllowedReplicas = capStrings(sh.AllowedReplicas, l.MaxHolders)
		sh.Replica.Key, sh.Replica.Proof = nil, nil
		next.Shares = append(next.Shares, sh)
	}
	claims := m.Replicas
	if len(claims) > l.MaxReplicas {
		claims = claims[:l.MaxReplicas]
	}
	for _, c := range claims {
		if !identity.VerifyReplica(c.Key, c.Tag, identity.ReplicaHolderRole, sess.AgentID, c.Proof) {
			log.Debug("ignoring unproven replica claim")
			continue
		}
		next.Replicas[c.Tag] = struct{}{}
	}

	old := sess.cfg.Swap(next)
	for c := range next.Clients {
		if !old.Clients.has(c) {
			addMember(s.byClient, c, sess.AgentID)
		}
	}
	for r := range next.Replicas {
		if old.Replicas.has(r) {
			continue
		}
		if h, _ := s.holders.Load(r); len(h) >= l.MaxHolders && !h.has(sess.AgentID) {
			delete(next.Replicas, r)
			continue
		}
		addMember(s.holders, r, sess.AgentID)
	}
	s.dropIndexes(sess.AgentID, old, next)

	kept := set{}
	for _, sh := range next.Shares {
		tag := sh.Replica.Tag
		if tag == "" {
			continue
		}
		kept[tag] = struct{}{}
		g := &replicaGrant{Owner: sess.AgentID, Share: sh.Name, ReadOnly: sh.ReadOnly,
			Clients: newSet(sh.Clients), Allowed: newSet(sh.AllowedReplicas)}
		s.replicaGrants.Update(tag, func(cur *replicaGrant, ok bool) (*replicaGrant, bool) {
			if ok && cur.Owner != sess.AgentID {
				// Two storages proved the same replica ID as owner; keep the
				// one that is online.
				if st, live := s.storages.Load(cur.Owner); live && st.healthy() {
					log.Warn("another storage claims to own this folder's replica ID; ignoring it", "share", sh.Name, "owner", cur.Owner)
					return cur, true
				}
			}
			return g, true
		})
	}
	for _, sh := range old.Shares {
		if tag := sh.Replica.Tag; tag != "" && !kept.has(tag) {
			s.replicaGrants.DeleteIf(tag, func(g *replicaGrant) bool { return g.Owner == sess.AgentID })
		}
	}
}

// health copies the problems and clock of an announcement into next and
// logs problems that appeared or cleared.
func (s *Server) health(sess *Session, next *agentConfig, m *protocol.Announce, log *slog.Logger) {
	l := s.limits.Load()
	next.Problems = capStrings(m.Problems, l.MaxSettings)
	for i, p := range next.Problems {
		if len(p) > 300 {
			next.Problems[i] = p[:300]
		}
	}
	if m.Clock != 0 {
		next.Skew = time.Duration(m.Clock - time.Now().UnixNano()).Round(time.Second)
	}
	old := newSet(sess.config().Problems)
	now := newSet(next.Problems)
	for p := range now {
		if !old.has(p) {
			log.Warn("agent reports a problem", "name", next.Name, "problem", p)
		}
	}
	for p := range old {
		if !now.has(p) {
			log.Info("agent problem cleared", "name", next.Name, "problem", p)
		}
	}
}

// storageFor returns the storage session if it is online and the client may
// use it: the storage shares a folder with the client, or keeps a replica of
// a folder the client may write to.
func (s *Server) storageFor(storageID, clientID string) *Session {
	st, ok := s.storages.Load(storageID)
	if !ok {
		return nil
	}
	cfg := st.config()
	if cfg.Clients.has(clientID) {
		return st
	}
	for r := range cfg.Replicas {
		if g, ok := s.replicaGrants.Load(r); ok && !g.ReadOnly && g.Clients.has(clientID) && g.admits(storageID) {
			return st
		}
	}
	return nil
}

func (s *Server) listStorages(clientID string) *protocol.StorageList {
	ids, _ := s.byClient.Load(clientID)
	out := &protocol.StorageList{}
	for id := range ids {
		st, ok := s.storages.Load(id)
		if !ok {
			continue
		}
		cfg := st.config()
		if !cfg.Clients.has(clientID) {
			continue
		}
		out.Storages = append(out.Storages, protocol.StorageInfo{ID: id, Name: st.snapshotName()})
		if len(cfg.Direct) > 0 {
			out.Direct = append(out.Direct, protocol.DirectRoute{StorageID: id, Addrs: cfg.Direct})
		}
	}
	sort.Slice(out.Storages, func(i, j int) bool { return out.Storages[i].ID < out.Storages[j].ID })
	sort.Slice(out.Direct, func(i, j int) bool { return out.Direct[i].StorageID < out.Direct[j].StorageID })
	return out
}

// validAddrs keeps up to 16 well-formed "host:port" direct addresses.
func validAddrs(list []string) []string {
	var out []string
	for _, a := range list {
		if len(out) == 16 {
			break
		}
		if host, port, err := net.SplitHostPort(a); err == nil && host != "" && port != "" && len(a) <= 100 {
			out = append(out, a)
		}
	}
	return out
}

func (sess *Session) snapshotName() string {
	if n := sess.config().Name; n != "" {
		return n
	}
	return sess.AgentName
}

// listReplicas returns the healthy replicas of the given replica tags that
// the client may write to.
func (s *Server) listReplicas(clientID string, tags []string) []protocol.ReplicaInfo {
	var out []protocol.ReplicaInfo
	for _, r := range capStrings(tags, s.limits.Load().MaxShares) {
		g, ok := s.replicaGrants.Load(r)
		if !ok || g.ReadOnly || !g.Clients.has(clientID) {
			continue
		}
		holders, _ := s.holders.Load(r)
		for id := range holders {
			st, ok := s.storages.Load(id)
			if ok && st.config().Replicas.has(r) && g.admits(id) && st.healthy() {
				out = append(out, protocol.ReplicaInfo{Tag: r, StorageID: id, Name: st.snapshotName()})
			}
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Tag != out[j].Tag {
			return out[i].Tag < out[j].Tag
		}
		return out[i].StorageID < out[j].StorageID
	})
	return out
}

func (s *Server) handler(sess *Session, log *slog.Logger) protocol.Handler {
	return func(ctx context.Context, req protocol.Message) (protocol.Message, error) {
		if _, ping := req.(*protocol.Ping); !ping {
			l := s.limits.Load()
			if !sess.reqs.take(1, l.ReqRate, l.ReqBurst, time.Now()) {
				return nil, protocol.Errorf(protocol.CodeUnavailable, "too many requests; slow down")
			}
		}
		switch m := req.(type) {
		case *protocol.Ping:
			return &protocol.Pong{Nonce: m.Nonce, UnixNano: time.Now().UnixNano()}, nil
		case *protocol.Announce:
			if sess.Role != protocol.RoleStorage {
				name := m.Name
				if name == "" {
					name = sess.config().Name
				}
				next := &agentConfig{Name: name, Clients: set{}, Replicas: set{}, Settings: capStrings(m.Settings, s.limits.Load().MaxSettings)}
				s.health(sess, next, m, log)
				sess.cfg.Store(next)
				return &protocol.OK{}, nil
			}
			s.announce(sess, m, log)
			log.Info("storage configuration updated", "clients", len(m.Clients), "shares", len(m.Shares), "encrypt", m.Encrypt)
			return &protocol.OK{}, nil
		case *protocol.ListStorages:
			if sess.Role != protocol.RoleClient {
				return nil, protocol.Errorf(protocol.CodePermission, "only clients list storages")
			}
			return s.listStorages(sess.AgentID), nil
		case *protocol.GetRelease:
			data, sig, err := update.Dir(s.cfg.UpdatesDir).Manifest(ctx)
			if err != nil {
				return nil, protocol.Errorf(protocol.CodeNotExist, "this server offers no release")
			}
			return &protocol.Release{Manifest: data, Signature: sig}, nil
		case *protocol.GetReleaseFile:
			if !update.ValidName(m.Name) || m.Name == update.ManifestName || m.Name == update.SignatureName {
				return nil, protocol.Errorf(protocol.CodeInvalid, "bad release file name")
			}
			b, err := update.Dir(s.cfg.UpdatesDir).ReadAt(ctx, m.Name, int64(m.Offset), int(min(m.Size, 1<<20)))
			if err != nil {
				return nil, protocol.Errorf(protocol.CodeNotExist, "release file not available")
			}
			return &protocol.ReleaseData{Data: b}, nil
		case *protocol.ListReplicas:
			if sess.Role != protocol.RoleClient {
				return nil, protocol.Errorf(protocol.CodePermission, "only clients list replicas")
			}
			return &protocol.ReplicaList{Replicas: s.listReplicas(sess.AgentID, m.Tags)}, nil
		}
		return nil, protocol.Errorf(protocol.CodeUnsupported, "message type %d", req.Type())
	}
}
