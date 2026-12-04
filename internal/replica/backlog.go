// Organization: Data in Peta
// Author: Arpana Shrivastva

package replica

import (
	"bufio"
	"context"
	"encoding/json"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"time"
)

// Backlog remembers, per replica of a folder, the paths whose current state
// the replica missed: it was down, a copy broke off, or the change is never
// copied (a rename). When the replica is healthy again those paths are
// copied from the main storage. It is kept on disk, so it survives client
// restarts and reboots. Safe for concurrent use.
type Backlog struct {
	dir string
	log *slog.Logger

	mu     sync.Mutex
	shares map[string]string                   // export -> replica tag
	known  map[string]map[string]*knownReplica // tag -> replica storage ID
	queues map[string]*queue                   // by tag + "/" + replica ID
}

type knownReplica struct {
	Name string    `json:"name"`
	Seen time.Time `json:"seen"`
}

type queue struct {
	paths map[string]uint64 // path -> generation of its last change
	gen   uint64
	full  bool // too many paths: the whole folder is caught up instead
	f     *os.File
}

// Pending describes one replica's backlog.
type Pending struct {
	Tag, ReplicaID, Name string
	Paths                int
	Full                 bool
}

const (
	// maxPaths per replica; beyond it the whole folder is compared instead.
	maxPaths = 100_000
	// forgetAfter drops replicas the server has not listed for this long.
	forgetAfter = 30 * 24 * time.Hour
)

// OpenBacklog loads the backlog kept in dir (created when needed).
func OpenBacklog(dir string, log *slog.Logger) *Backlog {
	b := &Backlog{dir: dir, log: log, shares: map[string]string{},
		known: map[string]map[string]*knownReplica{}, queues: map[string]*queue{}}
	if data, err := os.ReadFile(filepath.Join(dir, "known.json")); err == nil {
		if err := json.Unmarshal(data, &b.known); err != nil {
			log.Warn("replica backlog: ignoring unreadable list of known replicas", "err", err)
			b.known = map[string]map[string]*knownReplica{}
		}
	}
	for tag, ids := range b.known {
		if !validName(tag) {
			delete(b.known, tag)
			continue
		}
		for id := range ids {
			if !validName(id) {
				delete(ids, id)
				continue
			}
			b.load(tag, id)
		}
	}
	return b
}

// validName keeps tags and IDs usable as file names.
func validName(s string) bool {
	return s != "" && len(s) <= 128 && !strings.ContainsAny(s, `/\.:`)
}

func (b *Backlog) file(tag, id, ext string) string {
	return filepath.Join(b.dir, tag, id+ext)
}

func (b *Backlog) load(tag, id string) *queue {
	q := &queue{paths: map[string]uint64{}}
	b.queues[tag+"/"+id] = q
	if _, err := os.Stat(b.file(tag, id, ".full")); err == nil {
		q.full = true
	}
	f, err := os.Open(b.file(tag, id, ".paths"))
	if err != nil {
		return q
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		if p := sc.Text(); strings.HasPrefix(p, "/") {
			q.gen++
			q.paths[p] = q.gen
		}
	}
	return q
}

func (b *Backlog) queue(tag, id string) *queue {
	if q := b.queues[tag+"/"+id]; q != nil {
		return q
	}
	return b.load(tag, id)
}

// SetShares tells which replica tag each folder (export) has.
func (b *Backlog) SetShares(shares map[string]string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.shares = make(map[string]string, len(shares))
	for k, v := range shares {
		b.shares[k] = v
	}
}

// Learn notes that replicaID keeps copies of tag's folder, so changes it
// misses from now on are remembered.
func (b *Backlog) Learn(tag, replicaID, name string) {
	if !validName(tag) || !validName(replicaID) {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	ids := b.known[tag]
	if ids == nil {
		ids = map[string]*knownReplica{}
		b.known[tag] = ids
	}
	k := ids[replicaID]
	now := time.Now()
	if k != nil && k.Name == name && now.Sub(k.Seen) < time.Hour {
		return
	}
	ids[replicaID] = &knownReplica{Name: name, Seen: now}
	b.forgetStale(now)
	b.saveKnown()
}

func (b *Backlog) forgetStale(now time.Time) {
	for tag, ids := range b.known {
		for id, k := range ids {
			if now.Sub(k.Seen) > forgetAfter {
				b.log.Info("replica not seen for a long time; forgetting what it missed", "replica", k.Name, "replica_storage", id)
				delete(ids, id)
				if q := b.queues[tag+"/"+id]; q != nil && q.f != nil {
					q.f.Close()
				}
				delete(b.queues, tag+"/"+id)
				os.Remove(b.file(tag, id, ".paths"))
				os.Remove(b.file(tag, id, ".full"))
			}
		}
		if len(ids) == 0 {
			delete(b.known, tag)
		}
	}
}

func (b *Backlog) saveKnown() {
	data, err := json.MarshalIndent(b.known, "", "  ")
	if err != nil {
		return
	}
	if err := writeFileAtomic(filepath.Join(b.dir, "known.json"), data); err != nil {
		b.log.Warn("replica backlog: cannot save known replicas", "err", err)
	}
}

// Replicas implements transfer.Backlog.
func (b *Backlog) Replicas(export string) (string, []string) {
	b.mu.Lock()
	defer b.mu.Unlock()
	tag := b.shares[export]
	if tag == "" {
		return "", nil
	}
	ids := make([]string, 0, len(b.known[tag]))
	for id := range b.known[tag] {
		ids = append(ids, id)
	}
	return tag, ids
}

// Record implements transfer.Backlog.
func (b *Backlog) Record(tag, replicaID, p string) {
	if !validName(tag) || !validName(replicaID) || !strings.HasPrefix(p, "/") || strings.ContainsAny(p, "\n\r") {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.queue(tag, replicaID)
	if q.full {
		return
	}
	q.gen++
	if _, ok := q.paths[p]; ok {
		q.paths[p] = q.gen
		return
	}
	if len(q.paths) >= maxPaths {
		b.log.Warn("replica missed too many changes; the whole folder will be compared when it is back", "replica_storage", replicaID)
		q.full = true
		q.paths = map[string]uint64{}
		if q.f != nil {
			q.f.Close()
			q.f = nil
		}
		os.Remove(b.file(tag, replicaID, ".paths"))
		os.MkdirAll(filepath.Join(b.dir, tag), 0o700)
		os.WriteFile(b.file(tag, replicaID, ".full"), nil, 0o600)
		return
	}
	q.paths[p] = q.gen
	if q.f == nil {
		if err := os.MkdirAll(filepath.Join(b.dir, tag), 0o700); err != nil {
			return
		}
		f, err := os.OpenFile(b.file(tag, replicaID, ".paths"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
		if err != nil {
			b.log.Warn("replica backlog: cannot record a missed change", "err", err)
			return
		}
		q.f = f
	}
	q.f.WriteString(p + "\n")
}

// Pending lists replicas with a backlog.
func (b *Backlog) Pending() []Pending {
	b.mu.Lock()
	defer b.mu.Unlock()
	var out []Pending
	for key, q := range b.queues {
		if len(q.paths) == 0 && !q.full {
			continue
		}
		tag, id, _ := strings.Cut(key, "/")
		name := id
		if k := b.known[tag][id]; k != nil && k.Name != "" {
			name = k.Name
		}
		out = append(out, Pending{Tag: tag, ReplicaID: id, Name: name, Paths: len(q.paths), Full: q.full})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Tag+out[i].ReplicaID < out[j].Tag+out[j].ReplicaID })
	return out
}

// Has reports whether the replica has a backlog.
func (b *Backlog) Has(tag, replicaID string) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	q := b.queues[tag+"/"+replicaID]
	return q != nil && (q.full || len(q.paths) > 0)
}

// Replay calls catchUp for every path the replica missed (only "/" when it
// missed too many), skipping paths inside another listed folder: catchUp
// copies whole trees. Paths are removed when caught up, unless they changed
// again meanwhile. It stops at the first error catchUp returns.
func (b *Backlog) Replay(ctx context.Context, tag, replicaID string, catchUp func(ctx context.Context, p string) error) (int, error) {
	b.mu.Lock()
	q := b.queue(tag, replicaID)
	full := q.full
	snap := map[string]uint64{}
	if full {
		snap["/"] = q.gen
	} else {
		for p, g := range q.paths {
			snap[p] = g
		}
	}
	b.mu.Unlock()

	list := make([]string, 0, len(snap))
	for p := range snap {
		list = append(list, p)
	}
	sort.Strings(list)
	var roots []string
	covered := map[string][]string{} // root -> paths inside it
	for _, p := range list {
		if n := len(roots); n > 0 && inside(p, roots[n-1]) {
			covered[roots[n-1]] = append(covered[roots[n-1]], p)
			continue
		}
		roots = append(roots, p)
	}

	done := 0
	var firstErr error
	for _, root := range roots {
		if err := ctx.Err(); err != nil {
			firstErr = err
			break
		}
		if err := catchUp(ctx, root); err != nil {
			firstErr = err
			break
		}
		b.mu.Lock()
		for _, p := range append([]string{root}, covered[root]...) {
			if g, ok := q.paths[p]; ok && g == snap[p] {
				delete(q.paths, p)
				done++
			}
		}
		if full && root == "/" && q.full {
			q.full = false
			os.Remove(b.file(tag, replicaID, ".full"))
			done++
		}
		b.mu.Unlock()
	}

	b.mu.Lock()
	defer b.mu.Unlock()
	b.rewrite(tag, replicaID, q)
	return done, firstErr
}

// rewrite replaces the paths file with what is still pending.
func (b *Backlog) rewrite(tag, id string, q *queue) {
	if q.f != nil {
		q.f.Close()
		q.f = nil
	}
	name := b.file(tag, id, ".paths")
	if len(q.paths) == 0 {
		os.Remove(name)
		return
	}
	list := make([]string, 0, len(q.paths))
	for p := range q.paths {
		list = append(list, p)
	}
	sort.Strings(list)
	if err := writeFileAtomic(name, []byte(strings.Join(list, "\n")+"\n")); err != nil {
		b.log.Warn("replica backlog: cannot save", "err", err)
	}
}

// Close releases open files.
func (b *Backlog) Close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, q := range b.queues {
		if q.f != nil {
			q.f.Close()
			q.f = nil
		}
	}
}

func inside(p, dir string) bool {
	return dir == "/" || strings.HasPrefix(p, dir+"/")
}

func writeFileAtomic(name string, data []byte) error {
	if err := os.MkdirAll(filepath.Dir(name), 0o700); err != nil {
		return err
	}
	tmp := name + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmp, name); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}
