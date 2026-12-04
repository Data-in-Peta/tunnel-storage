// Organization: Data in Peta
// Author: Arpana Shrivastva

// Command client runs on the PC that uses remote folders. One client can use
// several storage machines through one server, and keeps working while a
// storage is offline by queueing changes (store-and-forward).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"path"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"text/tabwriter"
	"time"

	"storage-tunnel/internal/agent"
	"storage-tunnel/internal/cli"
	"storage-tunnel/internal/config"
	"storage-tunnel/internal/identity"
	"storage-tunnel/internal/logging"
	"storage-tunnel/internal/mount"
	"storage-tunnel/internal/outbox"
	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/replica"
	"storage-tunnel/internal/transfer"
	"storage-tunnel/internal/update"
	"storage-tunnel/internal/version"
)

const prog = "client"

func main() {
	cli.Main(prog, "use folders shared by storage machines through a storage-tunnel server", []cli.Command{
		{Name: "init", Usage: "first-time setup: init -server <ip>  (prints this PC's ID)", Run: initCmd},
		{Name: "id", Usage: "print this PC's client ID", Run: idCmd},
		{Name: "gui", Usage: "open the settings window (ID, storages, drive letters, settings)", Run: guiCmd},
		{Name: "run", Usage: "run the client agent in the foreground", Run: run},
		{Name: "storages", Usage: "list storages that share with this PC", Run: storages},
		{Name: "df", Usage: "show size, used and free space of every share", Run: df},
		{Name: "ls", Usage: "list a remote folder: ls [path]", Run: ls},
		{Name: "put", Usage: "upload a file or folder: put <local> [remote-folder]", Run: put},
		{Name: "get", Usage: "download a file or folder: get <remote> [local-folder]", Run: get},
		{Name: "mkdir", Usage: "create a remote folder and its parents: mkdir <path>", Run: mkdir},
		{Name: "rm", Usage: "delete a remote file or empty folder: rm <path>", Run: rm},
		{Name: "queue", Usage: "show changes waiting for an offline storage", Run: queue},
		{Name: "sync", Usage: "deliver queued changes now", Run: syncCmd},
		{Name: "verify-replicas", Usage: "compare a folder with its replicas; -fix copies what they miss: verify-replicas [path] [-fix]", Run: verifyReplicas},
		{Name: "bench", Usage: "measure upload/download speed to a share: bench [-size MiB] [-files N]", Run: bench},
		{Name: "validate", Usage: "check the config file and exit", Run: validate},
		{Name: "update", Usage: "install the newest version the server offers [-check] [-force]", Run: updateCmd},
		{Name: "notify-drive", Run: notifyDrive},
	})
}

// notifyDrive is started by the service in each user's session to tell
// Explorer that a drive appeared or went away: notify-drive R: added|removed.
func notifyDrive(args []string) error {
	if len(args) != 2 {
		return errors.New("usage: client notify-drive <drive> added|removed")
	}
	mount.NotifyDrive(args[0], args[1] == "added")
	return nil
}

// ---- setup -------------------------------------------------------------

func initCmd(args []string) error {
	flags, path := cli.Flags(prog, "init", "client")
	server := flags.String("server", "", "server IP or name (required)")
	cli.Parse(flags, args)
	if *server == "" {
		return errors.New("usage: client init -server <server-ip>")
	}
	if _, err := config.EnsureClient(*path); err != nil {
		return err
	}
	cfg, err := config.ReadClient(*path)
	if err != nil {
		return err
	}
	if config.WithPort(*server) != cfg.Server.Address {
		cfg.Server = config.Upstream{Address: *server}
	}
	// Running init again re-learns the server certificate (e.g. after it
	// was regenerated).
	cfg.Server.TLS.PinSHA256 = ""
	cfg.SetDefaults()
	me, _, err := identity.LoadOrCreate(cfg.KeyFile)
	if err != nil {
		return err
	}

	fmt.Printf("Checking connection to %s ... ", cfg.Server.Address)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	s, err := dial(ctx, cfg, me, func(pin string) { cfg.Server.TLS.PinSHA256 = pin })
	if err != nil {
		fmt.Println("FAILED")
		return err
	}
	s.Mux.Close()
	fmt.Println("OK")
	if err := config.Save(*path, cfg); err != nil {
		return err
	}

	host := strings.TrimSuffix(cfg.Server.Address, ":"+config.DefaultPort)
	fmt.Printf(`
This PC's client ID:

    %s

Give this ID to the owner of each storage machine. They run:

    storage share <folder> -client %s -server %s

Then start the client here:  %s run
Shared folders appear automatically; check with: %s storages
`, me.ID(), me.ID(), host, prog, prog)
	return nil
}

func idCmd(args []string) error {
	flags, path := cli.Flags(prog, "id", "client")
	flags.Parse(args)
	keyFile := filepath.Join(filepath.Dir(*path), "client.key")
	if _, err := config.EnsureClient(*path); err != nil {
		return err
	}
	if cfg, err := config.ReadClient(*path); err == nil {
		keyFile = cfg.KeyFile
	}
	me, _, err := identity.LoadOrCreate(keyFile)
	if err != nil {
		return err
	}
	fmt.Println(me.ID())
	return nil
}

func loadClient(path string) (*config.Client, *identity.Identity, error) {
	if _, err := config.EnsureClient(path); err != nil {
		return nil, nil, err
	}
	cfg, err := config.LoadClient(path)
	if err != nil {
		return nil, nil, fmt.Errorf("%w (run '%s init -server <ip>' first)", err, prog)
	}
	me, _, err := identity.LoadOrCreate(cfg.KeyFile)
	return cfg, me, err
}

func dial(ctx context.Context, cfg *config.Client, me *identity.Identity, onPin func(string)) (*agent.Session, error) {
	return agent.Dial(ctx, agent.Options{Role: protocol.RoleClient, Name: cfg.Name, Identity: me,
		Upstream: cfg.Server, Log: logging.Discard(), OnServerPin: onPin, NoDirect: !cfg.DirectEnabled()})
}

var (
	queueOnce sync.Once
	queueDir  string
)

func updateCmd(args []string) error {
	flags, path := cli.Flags(prog, "update", "client")
	check, force := cli.UpdateFlags(flags)
	flags.Parse(args)
	cfg, err := config.LoadClient(*path)
	if err != nil {
		return err
	}
	me, _, err := identity.LoadOrCreate(cfg.KeyFile)
	if err != nil {
		return err
	}
	ctx, stop := cli.SignalContext()
	defer stop()
	dctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	s, err := dial(dctx, cfg, me, nil)
	if err != nil {
		return err
	}
	defer s.Mux.Close()
	return cli.Update(ctx, prog, update.Relay{O: s.Relay()}, *check, *force)
}

// resumeDir keeps the progress of large uploads and downloads.
func resumeDir(cfg *config.Client) string { return filepath.Join(queueRoot(cfg), "resume") }

// queueRoot is cfg.DataDir, or a per-user folder when the default system
// folder cannot be written (e.g. the agent runs without root).
func queueRoot(cfg *config.Client) string {
	queueOnce.Do(func() {
		queueDir = cfg.DataDir
		if err := os.MkdirAll(queueDir, 0o700); err == nil {
			if f, err := os.CreateTemp(queueDir, ".write-test-*"); err == nil {
				f.Close()
				os.Remove(f.Name())
				return
			}
		}
		if cfg.DataDir == config.DefaultQueueDir() {
			queueDir = config.UserQueueDir()
			fmt.Fprintf(os.Stderr, "note: cannot write to %s; queueing in %s\n", cfg.DataDir, queueDir)
		}
	})
	return queueDir
}

func outboxFor(cfg *config.Client, storageID string) (*outbox.Outbox, error) {
	return outbox.Open(filepath.Join(queueRoot(cfg), strings.ReplaceAll(storageID, "-", "")))
}

// backlogs holds the replica backlog of every storage for the lifetime of
// the agent; only the running agent writes them.
type backlogs struct {
	root string
	log  *slog.Logger
	mu   sync.Mutex
	m    map[string]*replica.Backlog
}

func newBacklogs(root string, log *slog.Logger) *backlogs {
	return &backlogs{root: root, log: log, m: map[string]*replica.Backlog{}}
}

func (b *backlogs) get(storageID string) *replica.Backlog {
	b.mu.Lock()
	defer b.mu.Unlock()
	if bl := b.m[storageID]; bl != nil {
		return bl
	}
	bl := replica.OpenBacklog(filepath.Join(b.root, strings.ReplaceAll(storageID, "-", "")), b.log.With("storage", storageID))
	b.m[storageID] = bl
	return bl
}

func (b *backlogs) close() {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, bl := range b.m {
		bl.Close()
	}
}

// clientProblems lists what the server should know about this client:
// shares that could not be mounted, changes waiting for an offline
// storage, and changes replicas still have to catch up.
func clientProblems(cfg *config.Client, backlogs *backlogs, mnts *mounts) []string {
	out := mnts.problems()
	for _, st := range cfg.Storages {
		if ob, err := outboxFor(cfg, st.ID); err == nil {
			if pending, _ := ob.Pending(); len(pending) > 0 {
				out = append(out, fmt.Sprintf("%d change(s) queued for storage %s", len(pending), st.Name))
			}
		}
		shareOf := map[string]string{}
		for _, m := range st.Mounts {
			if m.ReplicaTag != "" {
				shareOf[m.ReplicaTag] = m.Share
			}
		}
		for _, p := range backlogs.get(st.ID).Pending() {
			share := shareOf[p.Tag]
			if share == "" {
				share = p.Tag
			}
			if p.Full {
				out = append(out, fmt.Sprintf("replica %s of %s/%s missed too many changes; it will be compared in full", p.Name, st.Name, share))
			} else {
				out = append(out, fmt.Sprintf("replica %s of %s/%s has %d change(s) to catch up", p.Name, st.Name, share, p.Paths))
			}
		}
	}
	sort.Strings(out)
	return out
}

// ---- discovery ---------------------------------------------------------

// discover asks the server which storages share with this client and adds
// new storages and shares to cfg. It returns the online storage IDs and
// whether cfg changed.
func discover(ctx context.Context, s *agent.Session, cfg *config.Client, log *slog.Logger) (map[string]bool, bool, error) {
	list, err := s.Storages(ctx)
	if err != nil {
		return nil, false, err
	}
	online := map[string]bool{}
	changed := false
	for _, info := range list {
		online[info.ID] = true
		st := cfg.Storage(info.ID)
		if st == nil {
			if !cfg.AutoAcceptEnabled() {
				log.Info("storage offers shares; add it to the config to use them", "storage", info.Name, "id", info.ID)
				continue
			}
			name := info.Name
			if name == "" || cfg.Storage(name) != nil {
				name = info.ID
			}
			cfg.Storages = append(cfg.Storages, config.ClientStorage{ID: info.ID, Name: name})
			st = &cfg.Storages[len(cfg.Storages)-1]
			changed = true
			log.Info("new storage shares with this PC", "storage", name, "id", info.ID)
		}
		resp, err := protocol.Call(ctx, s.Peer(info.ID), &protocol.ListExports{})
		if err != nil {
			log.Warn("could not list shares", "storage", st.Name, "err", err)
			continue
		}
		used := usedTargets(cfg)
		for _, e := range resp.(*protocol.ListExportsResp).Exports {
			drive := e.Drive
			if drive == "" {
				drive = e.Name
			}
			if m := mountOf(st, e.Name); m != nil {
				// The storage owns the drive name, access level and replica ID.
				if m.VolumeName != drive || m.ReadOnly != e.ReadOnly || m.ReplicaTag != e.ReplicaTag {
					log.Info("share settings changed by the storage", "storage", st.Name, "share", e.Name,
						"drive", drive, "read_only", e.ReadOnly, "replica_tag", e.ReplicaTag)
					m.VolumeName, m.ReadOnly, m.ReplicaTag, changed = drive, e.ReadOnly, e.ReplicaTag, true
				}
				continue
			}
			t := defaultTarget(st.Name, drive, used)
			used[config.TargetKey(t)] = true
			st.Mounts = append(st.Mounts, config.Mount{Share: e.Name, Target: t, VolumeName: drive, ReadOnly: e.ReadOnly, ReplicaTag: e.ReplicaTag})
			changed = true
			log.Info("new share available", "storage", st.Name, "share", e.Name, "drive", drive, "mount", t)
		}
	}
	return online, changed, nil
}

func hasMount(st *config.ClientStorage, share string) bool { return mountOf(st, share) != nil }

func mountOf(st *config.ClientStorage, share string) *config.Mount {
	for i := range st.Mounts {
		if st.Mounts[i].Share == share {
			return &st.Mounts[i]
		}
	}
	return nil
}

func usedTargets(cfg *config.Client) map[string]bool {
	used := map[string]bool{}
	for _, st := range cfg.Storages {
		for _, m := range st.Mounts {
			used[config.TargetKey(m.Target)] = true
		}
	}
	return used
}

// defaultTarget picks the first free drive letter on Windows (R: onwards) or a
// folder named after the drive on Linux, avoiding targets already used.
func defaultTarget(storage, drive string, used map[string]bool) string {
	if runtime.GOOS == "windows" {
		for _, l := range "RSTUVWXYZQPONMLKJIHGFED" {
			d := string(l) + ":"
			if used[config.TargetKey(d)] {
				continue
			}
			if _, err := os.Stat(d + `\`); err != nil {
				return d
			}
		}
		return "R:"
	}
	base := "/mnt"
	if os.Geteuid() != 0 {
		home, _ := os.UserHomeDir()
		base = filepath.Join(home, "StorageTunnel")
	}
	t := filepath.Join(base, drive)
	if used[config.TargetKey(t)] {
		t = filepath.Join(base, storage+"-"+drive)
	}
	return t
}

// ---- background agent ---------------------------------------------------

// discoverEvery is how often the agent refreshes the storage list; while a
// known storage is offline it checks more often, so queued changes go out
// soon after it is back.
const (
	discoverEvery        = 10 * time.Second
	discoverWhileOffline = 3 * time.Second
)

func run(args []string) error {
	flags, path := cli.Flags(prog, "run", "client")
	flags.Parse(args)
	created, err := config.EnsureClient(*path)
	if err != nil {
		return err
	}
	logCfg := config.DefaultLog()
	if raw, err := config.ReadClient(*path); err == nil {
		logCfg = raw.Log
	}
	log, closer, err := logging.New("client", logCfg)
	if err != nil {
		return err
	}
	defer closer.Close()
	if created {
		log.Info("created default config; connect it with: client init -server <ip>", "config", *path)
	}
	ctx, stop := cli.SignalContext()
	defer stop()
	for {
		err := runAgent(ctx, stop, *path, log)
		if errors.Is(err, errSettingsChanged) && ctx.Err() == nil {
			log.Info("settings changed in the config file; reconnecting with them")
			continue
		}
		return err
	}
}

// errSettingsChanged ends runAgent when the config file changed settings
// that need a new connection.
var errSettingsChanged = errors.New("settings changed")

// runAgent runs the client with the current config until ctx ends or the
// config file changes settings beyond the storages and drives, which are
// applied while running.
func runAgent(ctx context.Context, stop context.CancelFunc, path string, log *slog.Logger) error {
	cfg, err := cli.WaitValid(ctx, path, config.LoadClient, log)
	if err != nil {
		return nil // stopped while waiting
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	me, _, err := identity.LoadOrCreate(cfg.KeyFile)
	if err != nil {
		return err
	}
	log.Info("client agent starting", "id", me.ID(), "name", cfg.Name, "server", cfg.Server.Address,
		"storages", len(cfg.Storages), "workers_per_storage", cfg.Transfer.Workers, "version", version.Version)
	var cfgMu sync.Mutex
	registry := newPools()
	backlogs := newBacklogs(filepath.Join(queueRoot(cfg), "replica-backlog"), log)
	defer backlogs.close()
	mnts := newMounts(registry, log)
	mnts.sync(cfg)
	defer mnts.close()
	var reconnect atomic.Bool
	go cli.WatchFile(ctx, path, func() {
		next, err := config.LoadClient(path)
		if err != nil {
			log.Warn("config file has errors; keeping the running settings", "err", err)
			return
		}
		cfgMu.Lock()
		defer cfgMu.Unlock()
		if needsReconnect(cfg, next) {
			reconnect.Store(true)
			cancel()
			return
		}
		if !reflect.DeepEqual(cfg.Storages, next.Storages) || cfg.AutoAcceptEnabled() != next.AutoAcceptEnabled() {
			cfg.Storages, cfg.AutoAccept = next.Storages, next.AutoAccept
			mnts.sync(cfg)
			log.Info("config file changed; drives updated")
		}
	})
	var current atomic.Pointer[agent.Session]
	restart := cli.WatchUpdates(ctx, stop, prog, config.UpdatesMode(cfg.Updates), func() protocol.Opener {
		if s := current.Load(); s != nil {
			return s.Relay()
		}
		return nil
	}, log)
	err = agent.Run(ctx, agent.Options{
		Role:     protocol.RoleClient,
		Name:     cfg.Name,
		Identity: me,
		Upstream: cfg.Server,
		Log:      log,
		NoDirect: !cfg.DirectEnabled(),
		OnServerPin: func(pin string) {
			cfgMu.Lock()
			defer cfgMu.Unlock()
			cfg.Server.TLS.PinSHA256 = pin
			if err := config.Save(path, cfg); err == nil {
				log.Info("trusted server certificate on first connect", "fingerprint", pin)
			}
		},
		OnConnect: func(ctx context.Context, s *agent.Session) error {
			current.Store(s)
			defer current.CompareAndSwap(s, nil)
			return serveSession(ctx, s, cfg, &cfgMu, path, registry, backlogs, mnts, log)
		},
	})
	if restart() {
		return cli.ErrRestart
	}
	if reconnect.Load() {
		return errSettingsChanged
	}
	return err
}

// needsReconnect reports whether next changes more than the storages, their
// drives and auto_accept, which apply without reconnecting.
func needsReconnect(cur, next *config.Client) bool {
	a, b := *cur, *next
	a.Storages, b.Storages, a.AutoAccept, b.AutoAccept = nil, nil, nil, nil
	return !reflect.DeepEqual(a, b)
}

// clientSettings are shown in the server's directory.
func clientSettings(cfg *config.Client) []string {
	n := 0
	for _, st := range cfg.Storages {
		n += len(st.Mounts)
	}
	return []string{
		fmt.Sprintf("workers=%d", cfg.Transfer.Workers),
		fmt.Sprintf("connections=%d", cfg.Server.Connections),
		fmt.Sprintf("replica_check=%s", cfg.ReplicaCheck),
		fmt.Sprintf("auto_accept=%t", cfg.AutoAcceptEnabled()),
		"compression=" + cfg.Transfer.Compression,
		fmt.Sprintf("mounts=%d", n),
		"os=" + runtime.GOOS,
	}
}

// serveSession runs while connected to the server: it discovers storages,
// keeps a transfer pool per online storage, checks their folders' replicas
// every replica_check_interval and delivers queued changes.
func serveSession(ctx context.Context, s *agent.Session, cfg *config.Client, cfgMu *sync.Mutex, path string,
	registry *pools, backlogs *backlogs, mnts *mounts, log *slog.Logger) error {
	type storageState struct {
		pool *transfer.Pool
		reps *replica.Tracker
	}
	online := map[string]*storageState{}
	lastSec := map[string]string{}
	defer func() {
		for id, st := range online {
			registry.set(id, nil)
			st.reps.Close(st.pool)
			st.pool.Close()
		}
	}()
	var problems []string
	announce := func() {
		cfgMu.Lock()
		a := &protocol.Announce{Name: cfg.Name, Settings: clientSettings(cfg), Problems: problems, Clock: time.Now().UnixNano()}
		cfgMu.Unlock()
		actx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		if err := s.Announce(actx, a); err != nil && ctx.Err() == nil {
			log.Debug("could not send settings to the server", "err", err)
		}
	}
	checkProblems := func() {
		cfgMu.Lock()
		next := clientProblems(cfg, backlogs, mnts)
		cfgMu.Unlock()
		if !slices.Equal(next, problems) {
			problems = next
			announce()
		}
	}
	problems = func() []string { cfgMu.Lock(); defer cfgMu.Unlock(); return clientProblems(cfg, backlogs, mnts) }()
	announce()

	checkReplicas := func() {
		var wg sync.WaitGroup
		for id, st := range online {
			cfgMu.Lock()
			var tags map[string]string
			if cs := cfg.Storage(id); cs != nil {
				tags = replica.ShareTags(cs)
			}
			cfgMu.Unlock()
			wg.Go(func() { st.reps.Refresh(ctx, st.pool, tags) })
		}
		wg.Wait()
	}

	discoverT := time.NewTimer(0)
	defer discoverT.Stop()
	replicaT := time.NewTicker(cfg.ReplicaCheck)
	defer replicaT.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-replicaT.C:
			checkReplicas()
			if len(mnts.problems()) > 0 {
				cfgMu.Lock()
				mnts.sync(cfg) // try failed mounts again
				cfgMu.Unlock()
			}
			checkProblems()
			continue
		case <-discoverT.C:
		}
		cfgMu.Lock()
		up, changed, err := discover(ctx, s, cfg, log)
		if changed {
			if serr := config.Save(path, cfg); serr != nil {
				log.Warn("could not save discovered storages", "err", serr)
			}
		}
		cfgMu.Unlock()
		if changed {
			mnts.sync(cfg)
			announce()
		}
		if err != nil && ctx.Err() == nil {
			log.Warn("storage discovery failed", "err", err)
		}
		added := false
		for id := range up {
			if sec := s.Security(id); sec != "" && sec != lastSec[id] {
				log.Info("storage link security", "storage", id, "end_to_end_encryption", sec)
				lastSec[id] = sec
			}
			if online[id] == nil {
				st := &storageState{pool: transfer.NewPool(s.Peer(id), cfg.Transfer, log.With("storage", id))}
				st.pool.SetResumeDir(resumeDir(cfg))
				st.reps = replica.New(s, id, cfg.Transfer, backlogs.get(id), log.With("storage", id))
				online[id] = st
				registry.set(id, st.pool)
				added = true
			}
		}
		for id, st := range online {
			if !up[id] {
				registry.set(id, nil)
				st.reps.Close(st.pool)
				st.pool.Close()
				delete(online, id)
			}
		}
		if added || changed {
			checkReplicas()
		}
		for id, st := range online {
			deliver(ctx, cfg, id, st.pool, log)
		}
		wait := discoverEvery
		cfgMu.Lock()
		for _, st := range cfg.Storages {
			if !up[st.ID] {
				wait = discoverWhileOffline
			}
		}
		cfgMu.Unlock()
		discoverT.Reset(wait)
	}
}

// deliver flushes the outbox of one online storage.
func deliver(ctx context.Context, cfg *config.Client, storageID string, pool *transfer.Pool, log *slog.Logger) {
	ob, err := outboxFor(cfg, storageID)
	if err != nil {
		log.Warn("outbox unavailable", "storage", storageID, "err", err)
		return
	}
	pending, _ := ob.Pending()
	if len(pending) == 0 {
		return
	}
	log.Info("storage is online; delivering queued changes", "storage", storageID, "count", len(pending))
	res, err := ob.Deliver(ctx, pool, log.With("storage", storageID))
	switch {
	case errors.Is(err, outbox.ErrBusy):
	case err != nil && ctx.Err() == nil:
		log.Warn("delivery paused; will retry", "storage", storageID, "delivered", res.Delivered, "err", err)
	case res.Delivered > 0 || res.Failed > 0:
		log.Info("queued changes delivered", "storage", storageID, "delivered", res.Delivered, "failed", res.Failed, "bytes", res.Bytes)
	}
}

// ---- one-shot commands ----------------------------------------------------

// session is a one-shot connection for the file commands. pool is nil when
// the storage is offline; write commands then queue in ob.
type session struct {
	storage *config.ClientStorage
	share   string
	pool    *transfer.Pool
	ob      *outbox.Outbox
	conn    *agent.Session // nil when offline
	cfg     config.Transfer
}

func (s *session) online() bool { return s.pool != nil }

func (s *session) requireOnline() error {
	if s.online() {
		return nil
	}
	return fmt.Errorf("storage %q is offline; reading needs it online (changes can still be queued)", s.storage.Name)
}

func (s *session) queued(what string) {
	fmt.Printf("Storage %q is offline: %s queued.\nIt is delivered automatically when the storage is back (while '%s run' is running), or run '%s sync'.\n",
		s.storage.Name, what, prog, prog)
}

func oneShot(name string, args []string, fn func(ctx context.Context, s *session, pos []string) error) error {
	return oneShotWith(name, args, nil, fn)
}

// oneShotWith is oneShot with extra command flags registered by addFlags.
func oneShotWith(name string, args []string, addFlags func(*flag.FlagSet), fn func(ctx context.Context, s *session, pos []string) error) error {
	flags, path := cli.Flags(prog, name, "client")
	storageSel := flags.String("storage", "", "storage name or ID (default: the first one)")
	shareSel := flags.String("share", "", "share or drive name (default: the storage's first share)")
	if addFlags != nil {
		addFlags(flags)
	}
	pos := cli.Parse(flags, args)
	cfg, me, err := loadClient(*path)
	if err != nil {
		return err
	}
	ctx, stop := cli.SignalContext()
	defer stop()

	dctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	conn, dialErr := dial(dctx, cfg, me, nil)
	online := map[string]bool{}
	if dialErr == nil {
		defer conn.Mux.Close()
		var changed bool
		online, changed, err = discover(dctx, conn, cfg, logging.Discard())
		if err == nil && changed {
			_ = config.Save(*path, cfg)
		}
	} else {
		fmt.Fprintf(os.Stderr, "server unreachable: %v\n", dialErr)
	}

	if len(cfg.Storages) == 0 {
		if dialErr != nil {
			return dialErr
		}
		return fmt.Errorf("no storage shares with this PC yet; give your ID %s to the storage owner", me.ID())
	}
	st := &cfg.Storages[0]
	if *storageSel != "" {
		if st = cfg.Storage(*storageSel); st == nil {
			return fmt.Errorf("unknown storage %q (see '%s storages')", *storageSel, prog)
		}
	}
	if *shareSel == "" {
		if len(st.Mounts) == 0 {
			return fmt.Errorf("storage %q shares no folders with this PC", st.Name)
		}
		*shareSel = st.Mounts[0].Share
	} else if !hasMount(st, *shareSel) {
		found := false
		for _, m := range st.Mounts {
			if strings.EqualFold(m.VolumeName, *shareSel) {
				*shareSel, found = m.Share, true
				break
			}
		}
		if !found {
			return fmt.Errorf("storage %q has no share or drive %q for this PC", st.Name, *shareSel)
		}
	}

	ob, err := outboxFor(cfg, st.ID)
	if err != nil {
		return err
	}
	s := &session{storage: st, share: *shareSel, ob: ob, cfg: cfg.Transfer}
	if online[st.ID] {
		s.conn = conn
		s.pool = transfer.NewPool(conn.Peer(st.ID), cfg.Transfer, logging.Discard())
		s.pool.SetResumeDir(resumeDir(cfg))
		defer s.pool.Close()
		pending, _ := ob.Pending()
		if name == "put" || name == "mkdir" || len(pending) > 0 {
			// Copies of what is written go to the folder's healthy replicas.
			reps := replica.New(conn, st.ID, cfg.Transfer, nil, logging.Discard())
			reps.Refresh(ctx, s.pool, replica.ShareTags(st))
			defer reps.Close(s.pool)
		}
		// Older queued changes must land before new ones.
		if len(pending) > 0 {
			if _, err := ob.Deliver(ctx, s.pool, logging.Discard()); err != nil && !errors.Is(err, outbox.ErrBusy) {
				fmt.Fprintf(os.Stderr, "note: queued changes not delivered yet: %v\n", err)
			}
		}
	}
	return fn(ctx, s, pos)
}

func storages(args []string) error {
	flags, path := cli.Flags(prog, "storages", "client")
	flags.Parse(args)
	cfg, me, err := loadClient(*path)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	online := map[string]bool{}
	s, err := dial(ctx, cfg, me, nil)
	if err != nil {
		fmt.Fprintf(os.Stderr, "server unreachable (%v); showing saved storages\n\n", err)
	} else {
		defer s.Mux.Close()
		var changed bool
		if online, changed, err = discover(ctx, s, cfg, logging.Discard()); err == nil && changed {
			_ = config.Save(*path, cfg)
		}
	}
	fmt.Printf("This PC's ID: %s\n\n", me.ID())
	if len(cfg.Storages) == 0 {
		fmt.Println("No storage shares with this PC yet. Give your ID to the storage owner.")
		return nil
	}
	replicaNames := map[string][]string{}
	if s != nil {
		var tags []string
		for _, st := range cfg.Storages {
			for _, t := range replica.ShareTags(&st) {
				tags = append(tags, t)
			}
		}
		if len(tags) > 0 {
			if list, err := s.Replicas(ctx, tags); err == nil {
				for _, r := range list {
					replicaNames[r.Tag] = append(replicaNames[r.Tag], r.Name)
				}
			}
		}
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "STORAGE\tID\tSTATUS\tROUTE\tENCRYPTION\tSHARE\tDRIVE\tMOUNT\tREPLICAS\tQUEUED")
	for _, st := range cfg.Storages {
		status, route, enc := "offline", "-", "-"
		if online[st.ID] {
			status, route = "online", s.Route(st.ID)
			if enc = s.Security(st.ID); enc == "" {
				enc = "?"
			}
		}
		q := "-"
		if ob, err := outboxFor(cfg, st.ID); err == nil {
			if p, _ := ob.Pending(); len(p) > 0 {
				q = fmt.Sprint(len(p))
			}
		}
		if len(st.Mounts) == 0 {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t-\t-\t-\t-\t%s\n", st.Name, st.ID, status, route, enc, q)
		}
		for _, m := range st.Mounts {
			ro := ""
			if m.ReadOnly {
				ro = " (read-only)"
			}
			reps := "-"
			if names := replicaNames[m.ReplicaTag]; len(names) > 0 {
				reps = strings.Join(names, ",")
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\t%s\t%s%s\t%s\t%s\t%s\n", st.Name, st.ID, status, route, enc, m.Share, m.VolumeName, ro, m.Target, reps, q)
		}
	}
	return tw.Flush()
}

func df(args []string) error {
	flags, path := cli.Flags(prog, "df", "client")
	flags.Parse(args)
	cfg, me, err := loadClient(*path)
	if err != nil {
		return err
	}
	ctx, stop := cli.SignalContext()
	defer stop()
	dctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	s, err := dial(dctx, cfg, me, nil)
	if err != nil {
		return err
	}
	defer s.Mux.Close()
	online, changed, err := discover(dctx, s, cfg, logging.Discard())
	if err != nil {
		return err
	}
	if changed {
		_ = config.Save(*path, cfg)
	}

	rows := make([][]string, len(cfg.Storages))
	var wg sync.WaitGroup
	for i := range cfg.Storages {
		st := &cfg.Storages[i]
		wg.Go(func() {
			if !online[st.ID] {
				rows[i] = []string{st.Name + "\t-\t-\t-\t-\t-\toffline"}
				return
			}
			rows[i] = dfStorage(ctx, s, cfg, st)
		})
	}
	wg.Wait()
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "STORAGE\tDRIVE\tSIZE\tUSED\tFREE\tUSE%\tMOUNT")
	for _, r := range rows {
		for _, line := range r {
			fmt.Fprintln(tw, line)
		}
	}
	return tw.Flush()
}

func dfStorage(ctx context.Context, s *agent.Session, cfg *config.Client, st *config.ClientStorage) []string {
	pool := transfer.NewPool(s.Peer(st.ID), cfg.Transfer, logging.Discard())
	defer pool.Close()
	var out []string
	for _, m := range st.Mounts {
		r, err := pool.Do(ctx, &protocol.StatFS{Export: m.Share})
		if err != nil {
			out = append(out, fmt.Sprintf("%s\t%s\t-\t-\t-\t-\t%v", st.Name, m.VolumeName, err))
			continue
		}
		f := r.(*protocol.StatFSResp)
		used := f.TotalBytes - f.FreeBytes
		pct := 0.0
		if f.TotalBytes > 0 {
			pct = 100 * float64(used) / float64(f.TotalBytes)
		}
		out = append(out, fmt.Sprintf("%s\t%s\t%s\t%s\t%s\t%.0f%%\t%s",
			st.Name, m.VolumeName, human(f.TotalBytes), human(used), human(f.AvailBytes), pct, m.Target))
	}
	return out
}

func ls(args []string) error {
	return oneShot("ls", args, func(ctx context.Context, s *session, pos []string) error {
		if err := s.requireOnline(); err != nil {
			return err
		}
		dir := "/"
		if len(pos) > 0 {
			dir = pos[0]
		}
		entries, err := s.pool.ListDir(ctx, s.share, dir)
		if err != nil {
			return err
		}
		tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
		for _, e := range entries {
			mode := fs.FileMode(e.Attr.Mode)
			size, name := human(e.Attr.Size), e.Name
			if mode.IsDir() {
				size, name = "-", name+"/"
			}
			fmt.Fprintf(tw, "%s\t%8s\t%s\t%s\n", mode, size, time.Unix(0, e.Attr.MTime).Format("2006-01-02 15:04"), name)
		}
		return tw.Flush()
	})
}

func put(args []string) error {
	return oneShot("put", args, func(ctx context.Context, s *session, pos []string) error {
		if len(pos) < 1 || len(pos) > 2 {
			return errors.New("usage: client put <local-file-or-folder> [remote-folder]")
		}
		local, remoteDir := pos[0], "/"
		if len(pos) == 2 {
			remoteDir = pos[1]
		}
		st, err := os.Stat(local)
		if err != nil {
			return err
		}
		remote := path.Join("/", remoteDir, filepath.Base(filepath.Clean(local)))

		if s.online() {
			start := time.Now()
			var files, n int64
			if st.IsDir() {
				var ts transfer.TreeStats
				ts, err = s.pool.UploadTree(ctx, s.share, local, remote)
				files, n = ts.Files, ts.Bytes
			} else if err = s.pool.MkdirAll(ctx, s.share, path.Dir(remote)); err == nil {
				n, err = s.pool.Upload(ctx, s.share, local, remote)
				files = 1
			}
			if err == nil || !storageWentAway(err) {
				if err == nil {
					report("uploaded", files, n, start, s.pool.Workers())
				}
				return err
			}
			fmt.Fprintf(os.Stderr, "storage went offline during upload (%v); queueing instead\n", err)
		}
		if st.IsDir() {
			files, bytes, err := s.ob.EnqueueTree(s.share, local, remote)
			if err != nil {
				return err
			}
			s.queued(fmt.Sprintf("%d file(s), %s", files, human(uint64(bytes))))
			return nil
		}
		e, err := s.ob.EnqueuePut(s.share, local, remote)
		if err != nil {
			return err
		}
		s.queued(fmt.Sprintf("upload of %s (%s)", remote, human(uint64(e.Size))))
		return nil
	})
}

// storageWentAway reports errors that mean the storage is unreachable,
// as opposed to the storage refusing the operation.
func storageWentAway(err error) bool {
	if errors.Is(err, context.Canceled) {
		return false
	}
	var re *protocol.RemoteError
	if errors.As(err, &re) {
		return re.Code == protocol.CodeUnavailable
	}
	var pe *fs.PathError
	return !errors.As(err, &pe) // local file errors are not the storage's fault
}

func get(args []string) error {
	return oneShot("get", args, func(ctx context.Context, s *session, pos []string) error {
		if err := s.requireOnline(); err != nil {
			return err
		}
		if len(pos) < 1 || len(pos) > 2 {
			return errors.New("usage: client get <remote-file-or-folder> [local-folder]")
		}
		remote, localDir := pos[0], "."
		if len(pos) == 2 {
			localDir = pos[1]
		}
		resp, err := s.pool.Do(ctx, &protocol.Stat{Export: s.share, Path: remote})
		if err != nil {
			return err
		}
		name := path.Base(path.Clean("/" + remote))
		if name == "/" {
			name = s.share
		}
		local := filepath.Join(localDir, name)
		start := time.Now()
		if fs.FileMode(resp.(*protocol.StatResp).Attr.Mode).IsDir() {
			ts, err := s.pool.DownloadTree(ctx, s.share, remote, local)
			report("downloaded", ts.Files, ts.Bytes, start, s.pool.Workers())
			return err
		}
		n, err := s.pool.Download(ctx, s.share, remote, local)
		report("downloaded", 1, n, start, s.pool.Workers())
		return err
	})
}

func mkdir(args []string) error {
	return oneShot("mkdir", args, func(ctx context.Context, s *session, pos []string) error {
		if len(pos) != 1 {
			return errors.New("usage: client mkdir <remote-path>")
		}
		if s.online() {
			err := s.pool.MkdirAll(ctx, s.share, pos[0])
			if err == nil || !storageWentAway(err) {
				return err
			}
		}
		if _, err := s.ob.Enqueue(outbox.OpMkdir, s.share, pos[0], ""); err != nil {
			return err
		}
		s.queued("mkdir " + pos[0])
		return nil
	})
}

func verifyReplicas(args []string) error {
	var fix *bool
	return oneShotWith("verify-replicas", args, func(fs *flag.FlagSet) {
		fix = fs.Bool("fix", false, "copy missing and different files and folders to the replicas")
	}, func(ctx context.Context, s *session, pos []string) error {
		if err := s.requireOnline(); err != nil {
			return err
		}
		root := "/"
		if len(pos) > 0 {
			root = pos[0]
		}
		tag := replica.ShareTags(s.storage)[s.share]
		if tag == "" {
			return fmt.Errorf("%s/%s has no replicas (or is read-only for this PC)", s.storage.Name, s.share)
		}
		list, err := s.conn.Replicas(ctx, []string{tag})
		if err != nil {
			return err
		}
		if len(list) == 0 {
			return fmt.Errorf("no healthy replica of %s/%s is online", s.storage.Name, s.share)
		}
		cfg := s.cfg
		failed := false
		for _, info := range list {
			rp := transfer.NewPool(s.conn.Peer(info.StorageID), cfg, logging.Discard())
			start := time.Now()
			st, err := transfer.SyncTree(ctx, s.pool, s.share, rp, tag, root, *fix)
			rp.Close()
			fmt.Printf("replica %s (%s): %d folder(s), %d file(s) checked in %s\n", info.Name, info.StorageID,
				st.Dirs, st.Files, time.Since(start).Round(time.Millisecond))
			fmt.Printf("  missing folders: %d, missing files: %d, different files: %d\n", st.MissingDirs, st.Missing, st.Differ)
			if *fix {
				fmt.Printf("  copied: %d file(s), %s\n", st.Copied, human(uint64(st.Bytes)))
			}
			if st.Failed > 0 {
				failed = true
				fmt.Printf("  refused: %d (last: %v)\n", st.Failed, st.LastErr)
			}
			if err != nil {
				failed = true
				fmt.Printf("  stopped: %v\n", err)
			}
			if !*fix && st.MissingDirs+st.Missing+st.Differ > 0 {
				fmt.Printf("  copy them with: %s verify-replicas %s -fix\n", prog, root)
			}
		}
		if failed {
			return errors.New("some replicas could not be verified completely")
		}
		return nil
	})
}

func rm(args []string) error {
	return oneShot("rm", args, func(ctx context.Context, s *session, pos []string) error {
		if len(pos) != 1 {
			return errors.New("usage: client rm <remote-path>")
		}
		if s.online() {
			resp, err := s.pool.Do(ctx, &protocol.Stat{Export: s.share, Path: pos[0]})
			if err != nil {
				return err
			}
			var req protocol.Message = &protocol.Remove{Export: s.share, Path: pos[0]}
			if fs.FileMode(resp.(*protocol.StatResp).Attr.Mode).IsDir() {
				req = &protocol.Rmdir{Export: s.share, Path: pos[0]}
			}
			_, err = s.pool.Do(ctx, req)
			return err
		}
		if _, err := s.ob.Enqueue(outbox.OpRemove, s.share, pos[0], ""); err != nil {
			return err
		}
		s.queued("delete " + pos[0])
		return nil
	})
}

func queue(args []string) error {
	flags, path := cli.Flags(prog, "queue", "client")
	flags.Parse(args)
	cfg, _, err := loadClient(*path)
	if err != nil {
		return err
	}
	total := 0
	for _, st := range cfg.Storages {
		ob, err := outboxFor(cfg, st.ID)
		if err != nil {
			return err
		}
		pending, _ := ob.Pending()
		failed, _ := ob.Failed()
		if len(pending)+len(failed) == 0 {
			continue
		}
		fmt.Printf("Storage %q (%s):\n", st.Name, st.ID)
		for _, e := range pending {
			fmt.Printf("  waiting  %s  (queued %s)\n", e, e.Queued.Format("2006-01-02 15:04"))
		}
		for _, e := range failed {
			fmt.Printf("  FAILED   %s: %s\n", e, e.LastError)
		}
		if len(failed) > 0 {
			fmt.Printf("  failed items are kept in %s\n", filepath.Join(ob.Dir(), "failed"))
		}
		total += len(pending)
	}
	if total == 0 {
		fmt.Println("Nothing waiting; all changes have been delivered.")
	}
	return nil
}

func syncCmd(args []string) error {
	flags, path := cli.Flags(prog, "sync", "client")
	flags.Parse(args)
	cfg, me, err := loadClient(*path)
	if err != nil {
		return err
	}
	ctx, stop := cli.SignalContext()
	defer stop()
	dctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	s, err := dial(dctx, cfg, me, nil)
	if err != nil {
		return err
	}
	defer s.Mux.Close()
	online, _, err := discover(dctx, s, cfg, logging.Discard())
	if err != nil {
		return err
	}
	nothing := true
	for _, st := range cfg.Storages {
		ob, err := outboxFor(cfg, st.ID)
		if err != nil {
			return err
		}
		pending, _ := ob.Pending()
		if len(pending) == 0 {
			continue
		}
		nothing = false
		if !online[st.ID] {
			fmt.Printf("%s: offline, %d change(s) still waiting\n", st.Name, len(pending))
			continue
		}
		pool := transfer.NewPool(s.Peer(st.ID), cfg.Transfer, logging.Discard())
		pool.SetResumeDir(resumeDir(cfg))
		reps := replica.New(s, st.ID, cfg.Transfer, nil, logging.Discard())
		reps.Refresh(ctx, pool, replica.ShareTags(&st))
		res, err := ob.Deliver(ctx, pool, logging.Discard())
		reps.Close(pool)
		pool.Close()
		fmt.Printf("%s: delivered %d change(s), %s", st.Name, res.Delivered, human(uint64(res.Bytes)))
		if res.Failed > 0 {
			fmt.Printf(", %d refused (see '%s queue')", res.Failed, prog)
		}
		if err != nil {
			fmt.Printf(", stopped: %v", err)
		}
		fmt.Println()
	}
	if nothing {
		fmt.Println("Nothing waiting.")
	}
	return nil
}

func report(verb string, files, bytes int64, start time.Time, workers int) {
	d := time.Since(start)
	rate := float64(bytes) / max(d.Seconds(), 0.001)
	fmt.Printf("%s %d file(s), %s in %s (%s/s, %d parallel workers)\n",
		verb, files, human(uint64(bytes)), d.Round(time.Millisecond), human(uint64(rate)), workers)
}

func human(b uint64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%dB", b)
	}
	div, exp := uint64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f%c", float64(b)/float64(div), "KMGTPE"[exp])
}

func validate(args []string) error {
	flags, path := cli.Flags(prog, "validate", "client")
	flags.Parse(args)
	if _, err := config.EnsureClient(*path); err != nil {
		return err
	}
	cfg, err := config.LoadClient(*path)
	if err != nil {
		return err
	}
	fmt.Printf("%s: OK (%d storages, %d workers per storage, server %s)\n",
		*path, len(cfg.Storages), cfg.Transfer.Workers, cfg.Server.Address)
	return nil
}
