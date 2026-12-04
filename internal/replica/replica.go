// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package replica keeps a client's transfer pool copying writes to the
// healthy replicas of each folder, as reported by the server's directory.
package replica

import (
	"context"
	"log/slog"
	"sort"
	"strings"
	"sync"
	"time"

	"storage-tunnel/internal/agent"
	"storage-tunnel/internal/config"
	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/transfer"
)

// probeTimeout bounds the health check of one replica.
const probeTimeout = 5 * time.Second

// Tracker keeps the mirrors of one storage's pool in line with the healthy
// replicas the server's directory reports for that storage's folders.
// It is not safe for concurrent use.
type Tracker struct {
	conn    *agent.Session
	main    string // the main storage's ID
	cfg     config.Transfer
	log     *slog.Logger
	mirrors map[string]*transfer.Mirror // by replica tag + "/" + replica storage ID
	warnMu  sync.Mutex                  // probes run in parallel
	warned  map[string]bool

	backlog  *Backlog // nil = changes missed by replicas are not caught up
	ctx      context.Context
	cancel   context.CancelFunc
	catchMu  sync.Mutex
	catching map[string]bool // replicas being caught up
	catchWG  sync.WaitGroup
}

// New returns a tracker for the replicas of mainID's folders. With a
// backlog, changes the replicas miss are remembered and copied to them
// from the main storage when they are healthy again.
func New(conn *agent.Session, mainID string, cfg config.Transfer, backlog *Backlog, log *slog.Logger) *Tracker {
	ctx, cancel := context.WithCancel(context.Background())
	return &Tracker{conn: conn, main: mainID, cfg: cfg, log: log,
		mirrors: map[string]*transfer.Mirror{}, warned: map[string]bool{},
		backlog: backlog, ctx: ctx, cancel: cancel, catching: map[string]bool{}}
}

// ShareTags maps each writable mounted share of st to its replica tag.
func ShareTags(st *config.ClientStorage) map[string]string {
	out := map[string]string{}
	for _, m := range st.Mounts {
		if m.ReplicaTag != "" && !m.ReadOnly {
			out[m.Share] = m.ReplicaTag
		}
	}
	return out
}

// Refresh asks the directory for healthy replicas, checks each of them and
// installs the result on pool. Replicas that disappeared or stopped
// answering are dropped.
func (r *Tracker) Refresh(ctx context.Context, pool *transfer.Pool, shares map[string]string) {
	if r.backlog != nil {
		r.backlog.SetShares(shares)
		pool.SetBacklog(r.backlog)
	}
	if len(shares) == 0 {
		r.apply(pool, shares, nil)
		return
	}
	var ids []string
	for _, id := range shares {
		ids = append(ids, id)
	}
	sort.Strings(ids)
	qctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	list, err := r.conn.Replicas(qctx, ids)
	cancel()
	if err != nil {
		if ctx.Err() == nil {
			r.log.Warn("could not check replicas; keeping the current ones", "err", err)
		}
		return
	}

	keep := map[string]*transfer.Mirror{}
	var wg sync.WaitGroup
	var mu sync.Mutex
	for _, info := range list {
		key := info.Tag + "/" + info.StorageID
		cur := r.mirrors[key]
		if cur != nil && !cur.Healthy() {
			cur = nil
		}
		// Every replica is checked over a fresh stream, so one that turned
		// encryption off is dropped at once rather than when its open
		// streams happen to be replaced.
		wg.Go(func() {
			if !r.usable(ctx, info) {
				return
			}
			m := cur
			if m == nil {
				m = transfer.NewMirror(r.conn.PeerFor(info.StorageID, r.mainEncrypted), info.StorageID, info.Name, info.Tag, r.cfg, r.log)
			}
			mu.Lock()
			keep[key] = m
			mu.Unlock()
		})
	}
	wg.Wait()
	r.apply(pool, shares, keep)
}

// usable checks that a replica answers and is protected like the main
// storage: copies of an encrypted folder never travel unencrypted.
func (r *Tracker) usable(ctx context.Context, info protocol.ReplicaInfo) bool {
	pctx, cancel := context.WithTimeout(ctx, probeTimeout)
	defer cancel()
	_, err := protocol.Call(pctx, r.conn.PeerFor(info.StorageID, r.mainEncrypted), &protocol.StatFS{Export: info.Tag})
	if err != nil && !r.insecure(info.StorageID) {
		if ctx.Err() == nil {
			r.log.Warn("replica not healthy; skipping it", "replica", info.Name, "replica_storage", info.StorageID, "err", err)
		}
		return false
	}
	if r.insecure(info.StorageID) {
		key := info.Tag + "/" + info.StorageID
		r.warnMu.Lock()
		defer r.warnMu.Unlock()
		if !r.warned[key] {
			r.log.Warn("replica is not encrypted but its original folder is; not sending copies (run 'storage encrypt on' on the replica)",
				"replica", info.Name, "replica_storage", info.StorageID)
		}
		r.warned[key] = true
		return false
	}
	return true
}

// mainEncrypted reports whether the main storage encrypts its folders, so
// copies of them must be encrypted too. It follows the storage's setting:
// a direct link to a storage with encryption off is TLS all the same.
func (r *Tracker) mainEncrypted() bool { return r.conn.StorageEncrypts(r.main) }

// insecure reports whether a replica's link is plain while the main
// storage's is encrypted.
func (r *Tracker) insecure(replicaID string) bool {
	return r.mainEncrypted() && r.conn.Security(replicaID) == "none"
}

func (r *Tracker) apply(pool *transfer.Pool, shares map[string]string, keep map[string]*transfer.Mirror) {
	byReplica := map[string][]*transfer.Mirror{}
	for _, m := range keep {
		byReplica[m.Tag] = append(byReplica[m.Tag], m)
	}
	set := transfer.MirrorSet{}
	for share, id := range shares {
		if ms := byReplica[id]; len(ms) > 0 {
			set[share] = ms
		}
	}
	if r.backlog != nil {
		for _, m := range keep {
			r.backlog.Learn(m.Tag, m.StorageID, m.Name)
			m.SetBacklog(r.backlog)
		}
	}
	pool.SetMirrors(set)
	for key, m := range keep {
		if r.mirrors[key] == nil {
			r.log.Info("replica healthy; copying writes to it", "replica", m.Name, "replica_storage", m.StorageID, "replica_tag", m.Tag)
			r.warnMu.Lock()
			delete(r.warned, key)
			r.warnMu.Unlock()
		}
	}
	for key, m := range r.mirrors {
		if keep[key] != m {
			r.log.Info("replica no longer receives copies", "replica", m.Name, "replica_storage", m.StorageID,
				"copied", m.Copies(), "failed", m.Failures())
			m.Close()
		}
	}
	r.mirrors = keep
	r.catchUp(pool, shares)
}

// catchUp copies what healthy replicas missed from the main storage, one
// background run per replica at a time.
func (r *Tracker) catchUp(pool *transfer.Pool, shares map[string]string) {
	if r.backlog == nil {
		return
	}
	exportOf := map[string]string{}
	for share, tag := range shares {
		exportOf[tag] = share
	}
	for key, m := range r.mirrors {
		export := exportOf[m.Tag]
		if export == "" || !r.backlog.Has(m.Tag, m.StorageID) {
			continue
		}
		r.catchMu.Lock()
		busy := r.catching[key]
		r.catching[key] = true
		r.catchMu.Unlock()
		if busy {
			continue
		}
		r.catchWG.Go(func() {
			defer func() {
				r.catchMu.Lock()
				delete(r.catching, key)
				r.catchMu.Unlock()
			}()
			r.replay(pool, export, m)
		})
	}
}

func (r *Tracker) replay(pool *transfer.Pool, export string, m *transfer.Mirror) {
	log := r.log.With("replica", m.Name, "replica_storage", m.StorageID, "share", export)
	log.Info("catching up changes the replica missed")
	start := time.Now()
	var copied, bytes int64
	done, err := r.backlog.Replay(r.ctx, m.Tag, m.StorageID, func(ctx context.Context, p string) error {
		st, err := transfer.SyncTree(ctx, pool, export, m.Pool(), m.Tag, p, true)
		copied += st.Copied
		bytes += st.Bytes
		if st.Failed > 0 {
			log.Warn("replica refused some copies while catching up", "path", p, "failed", st.Failed, "err", st.LastErr)
		}
		return err
	})
	if err != nil {
		if r.ctx.Err() == nil {
			log.Warn("catching up the replica stopped; trying again at the next check", "caught_up", done, "files", copied, "err", err)
		}
		return
	}
	log.Info("replica caught up", "changes", done, "files", copied, "bytes", bytes, "took", time.Since(start).Round(time.Millisecond))
}

// Close stops all mirrors and catching up.
func (r *Tracker) Close(pool *transfer.Pool) {
	r.cancel()
	r.catchWG.Wait()
	if pool != nil {
		pool.SetMirrors(nil)
		pool.SetBacklog(nil)
	}
	for _, m := range r.mirrors {
		m.Close()
	}
	r.mirrors = map[string]*transfer.Mirror{}
}

// Names lists the replicas currently receiving copies, for display.
func (r *Tracker) Names() string {
	var out []string
	for _, m := range r.mirrors {
		out = append(out, m.Name)
	}
	sort.Strings(out)
	return strings.Join(out, ", ")
}
