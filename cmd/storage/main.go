// Organization: Data in Peta
// Author: Arpana Shrivastva

// Command storage runs on the machine that owns the shared folders.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"os/user"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"text/tabwriter"
	"time"

	"storage-tunnel/internal/agent"
	"storage-tunnel/internal/cli"
	"storage-tunnel/internal/config"
	"storage-tunnel/internal/direct"
	"storage-tunnel/internal/diskstats"
	"storage-tunnel/internal/identity"
	"storage-tunnel/internal/logging"
	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/storage"
	"storage-tunnel/internal/update"
	"storage-tunnel/internal/version"
)

const prog = "storage"

// healthInterval is how often folders are checked (and retried) and
// changed problems are reported to the server.
const healthInterval = 10 * time.Second

func main() {
	cli.Main(prog, "share local folders with client PCs through a storage-tunnel server", []cli.Command{
		{Name: "share", Usage: "share a folder: share <folder> -client <ID>[=<drive name>] [-server <ip>]", Run: share},
		{Name: "replicate", Usage: "keep a copy of another storage's folder: replicate <folder> -replica-id <ID> [-server <ip>]", Run: replicate},
		{Name: "unshare", Usage: "stop sharing or replicating: unshare <share> [-client <ID>]", Run: unshare},
		{Name: "list", Usage: "show shares and which clients may use them", Run: list},
		{Name: "encrypt", Usage: "end-to-end encryption for all clients: encrypt on|off", Run: encrypt},
		{Name: "id", Usage: "print this storage's ID", Run: idCmd},
		{Name: "gui", Usage: "open the settings window (folders, clients, replica IDs, settings)", Run: guiCmd},
		{Name: "run", Usage: "run the storage agent in the foreground", Run: run},
		{Name: "validate", Usage: "check the config file and exit", Run: validate},
		{Name: "update", Usage: "install the newest version the server offers [-check] [-force]", Run: updateCmd},
		{Name: "prepare", Run: prepare},
	})
}

// prepare runs as root before the service starts (ExecStartPre): it creates
// missing shared folders, e.g. on a disk that was not mounted before a
// reboot, and gives them to the account the service runs as. It never
// fails, so a folder that cannot be created does not block the service.
func prepare(args []string) error {
	fs, path := cli.Flags(prog, "prepare", "storage")
	account := fs.String("user", "", "account the service runs as")
	fs.Parse(args)
	cfg, err := config.ReadStorage(*path)
	if err != nil {
		fmt.Fprintln(os.Stderr, "prepare:", err)
		return nil
	}
	uid, gid := -1, -1
	if *account != "" {
		if u, err := user.Lookup(*account); err == nil {
			uid, _ = strconv.Atoi(u.Uid)
			gid, _ = strconv.Atoi(u.Gid)
		}
	}
	for _, sh := range cfg.Shares {
		if sh.Path == "" || !filepath.IsAbs(sh.Path) {
			continue
		}
		// Remember which levels are new so only those change owner.
		var created []string
		for d := filepath.Clean(sh.Path); ; d = filepath.Dir(d) {
			if _, err := os.Lstat(d); err == nil || d == filepath.Dir(d) {
				break
			}
			created = append(created, d)
		}
		if len(created) == 0 {
			continue
		}
		if sh.Filesystem != "" {
			if now, err := diskstats.Filesystem(sh.Path); err == nil && now != "" && now != sh.Filesystem {
				fmt.Fprintf(os.Stderr, "prepare: not creating %s: its disk (%s) is not mounted; now %s\n", sh.Path, sh.Filesystem, now)
				continue
			}
		}
		if err := os.MkdirAll(sh.Path, 0o755); err != nil {
			fmt.Fprintf(os.Stderr, "prepare: cannot create shared folder %s: %v\n", sh.Path, err)
			continue
		}
		for _, d := range created {
			if uid >= 0 {
				os.Lchown(d, uid, gid)
			}
		}
		fmt.Fprintf(os.Stderr, "prepare: created missing shared folder %s\n", sh.Path)
	}
	return nil
}

// loadOrNew reads the config (creating the default one if missing) and
// applies server when given.
func loadOrNew(path, server string) (*config.Storage, error) {
	if _, err := config.EnsureStorage(path); err != nil {
		return nil, err
	}
	cfg, err := config.ReadStorage(path)
	if err != nil {
		return nil, err
	}
	if server != "" {
		// An explicit -server re-learns the certificate (e.g. after it
		// was regenerated on the server).
		cfg.Server.Address = config.WithPort(server)
		cfg.Server.TLS.PinSHA256 = ""
	}
	if cfg.Server.Address == "" {
		return nil, errors.New("first time on this machine: add -server <server-ip>")
	}
	return cfg, nil
}

func share(args []string) error {
	fs, path := cli.Flags(prog, "share", "storage")
	var clients cli.StringList
	fs.Var(&clients, "client", "client ID allowed to use the share, optionally with its drive name: ID=Name (repeatable)")
	drive := fs.String("drive", "", "drive name shown on the clients (default: share name)")
	name := fs.String("name", "", "share name (default: folder name)")
	readOnly := fs.Bool("read-only", false, "the listed clients may read but not change files")
	server := fs.String("server", "", "server IP or name (needed the first time)")
	anyDisk := fs.Bool("any-disk", false, "serve the folder from whatever disk is mounted there (default: only the disk it is on now)")
	pos := cli.Parse(fs, args)
	if len(pos) != 1 {
		return errors.New(`usage: storage share <folder> -client <ID>[="Drive Name"] [-client ...] [-drive "Drive Name"] [-name <share>] [-read-only] [-server <ip>]`)
	}
	abs, err := filepath.Abs(pos[0])
	if err != nil {
		return err
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return fmt.Errorf("cannot create %s: %w (create it with sudo, or run this with sudo)", abs, err)
	}
	if *drive != "" {
		if err := config.ValidDriveName(*drive); err != nil {
			return err
		}
	}
	ids := make([]string, 0, len(clients))
	drives := map[string]string{}
	for _, c := range clients {
		raw, dn, _ := strings.Cut(c, "=")
		id, err := identity.NormalizeID(raw)
		if err != nil {
			return err
		}
		if dn = strings.TrimSpace(dn); dn == "" {
			dn = *drive
		}
		if dn != "" {
			if err := config.ValidDriveName(dn); err != nil {
				return err
			}
			drives[id] = dn
		}
		ids = append(ids, id)
	}

	cfg, err := loadOrNew(*path, *server)
	if err != nil {
		return err
	}
	me, _, err := identity.LoadOrCreate(cfg.KeyFile)
	if err != nil {
		return err
	}

	// Find the share by name, or by folder when no name was given.
	var sh *config.Share
	if *name != "" {
		sh = cfg.Share(*name)
	} else {
		for i := range cfg.Shares {
			if cfg.Shares[i].Path == abs {
				sh = &cfg.Shares[i]
			}
		}
		*name = filepath.Base(abs)
		if sh == nil && cfg.Share(*name) != nil {
			return fmt.Errorf("a different folder is already shared as %q; pick another name with -name", *name)
		}
	}
	if sh == nil {
		if err := config.ValidShareName(*name); err != nil {
			return err
		}
		cfg.Shares = append(cfg.Shares, config.Share{Name: *name, Path: abs})
		sh = &cfg.Shares[len(cfg.Shares)-1]
	} else if sh.Path != abs {
		return fmt.Errorf("share %q already points to %s", sh.Name, sh.Path)
	}
	sh.Filesystem = diskOf(abs, *anyDisk)
	for _, id := range ids {
		g := sh.Grant(id)
		if g == nil {
			sh.Clients = append(sh.Clients, config.Grant{ID: id})
			g = &sh.Clients[len(sh.Clients)-1]
		}
		g.ReadOnly = *readOnly
		if d, ok := drives[id]; ok {
			g.Drive = d
		}
	}
	cfg.EnsureReplicaIDs(me.ID())
	if err := cfg.Validate(); err != nil {
		return err
	}

	if cfg.Server.TLS.PinSHA256 == "" {
		fmt.Printf("Checking connection to %s ... ", cfg.Server.Address)
		if err := checkConnection(cfg, me); err != nil {
			fmt.Println("FAILED")
			return err
		}
		fmt.Println("OK")
	}
	if err := config.Save(*path, cfg); err != nil {
		return err
	}

	access := "read-write"
	if *readOnly {
		access = "read-only"
	}
	fmt.Printf("\nShared %s as %q.\n", abs, sh.Name)
	for _, id := range ids {
		fmt.Printf("  client %s: %s, shown as drive %q\n", id, access, driveName(sh, sh.Grant(id)))
	}
	if len(sh.Clients) == 0 {
		fmt.Printf("  no clients yet; add one with: %s share %s -client <ID>\n", prog, abs)
	}
	fmt.Printf("  encryption: %s (change with: %s encrypt on|off)\n", onOff(cfg.Encrypt), prog)
	printDisk(sh.Filesystem)
	fmt.Printf("  replica ID: %s  (secret: give it only to storages that should keep copies)\n", sh.ReplicaID)
	fmt.Printf("  keep copies on another storage with:\n      %s replicate <folder> -replica-id %s -server <ip>\n", prog, sh.ReplicaID)
	fmt.Printf("\nThis storage's ID: %s\nConfig: %s\n\n", me.ID(), *path)
	fmt.Printf("Start sharing (if not already running):  %s run\n", prog)
	fmt.Println("A running storage agent picks up changes automatically.")
	return nil
}

func updateCmd(args []string) error {
	fs, path := cli.Flags(prog, "update", "storage")
	check, force := cli.UpdateFlags(fs)
	fs.Parse(args)
	cfg, err := config.LoadStorage(*path)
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
	// A second storage session would replace the running agent's at the
	// server; asking for the release needs no storage role.
	s, err := agent.Dial(dctx, agent.Options{Role: protocol.RoleClient, Name: cfg.Name, Identity: me,
		Upstream: cfg.Server, Log: logging.Discard()})
	if err != nil {
		return err
	}
	defer s.Mux.Close()
	return cli.Update(ctx, prog, update.Relay{O: s.Relay()}, *check, *force)
}

// checkConnection verifies the server is reachable and pins its certificate.
func checkConnection(cfg *config.Storage, me *identity.Identity) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	s, err := agent.Dial(ctx, agent.Options{
		Role: protocol.RoleStorage, Name: cfg.Name, Identity: me, Upstream: cfg.Server,
		Log:         logging.Discard(),
		OnServerPin: func(pin string) { cfg.Server.TLS.PinSHA256 = pin },
	})
	if err != nil {
		return err
	}
	// Announce right away so a running agent elsewhere is not replaced
	// with an empty share list; the real agent re-announces on connect.
	actx, acancel := context.WithTimeout(ctx, 5*time.Second)
	defer acancel()
	_ = s.Announce(actx, storage.Announcement(cfg, me.ID()))
	return s.Mux.Close()
}

func replicate(args []string) error {
	fs, path := cli.Flags(prog, "replicate", "storage")
	rid := fs.String("replica-id", "", "replica ID of the original folder (from 'storage list' on its storage)")
	name := fs.String("name", "", "local share name (default: folder name)")
	server := fs.String("server", "", "server IP or name (needed the first time)")
	encrypt := fs.Bool("encrypt", true, "end-to-end encryption for clients sending copies")
	anyDisk := fs.Bool("any-disk", false, "keep copies on whatever disk is mounted there (default: only the disk it is on now)")
	pos := cli.Parse(fs, args)
	if len(pos) != 1 || *rid == "" {
		return errors.New("usage: storage replicate <folder> -replica-id <ID> [-name <share>] [-server <ip>] [-encrypt=false]")
	}
	id, err := identity.NormalizeReplicaID(*rid)
	if err != nil {
		return err
	}
	abs, err := filepath.Abs(pos[0])
	if err != nil {
		return err
	}
	if err := os.MkdirAll(abs, 0o755); err != nil {
		return fmt.Errorf("cannot create %s: %w", abs, err)
	}
	cfg, err := loadOrNew(*path, *server)
	if err != nil {
		return err
	}
	me, _, err := identity.LoadOrCreate(cfg.KeyFile)
	if err != nil {
		return err
	}
	if identity.ReplicaOwner(id) == me.ID() {
		return errors.New("this replica ID belongs to a folder of this storage; run replicate on another storage machine")
	}
	var sh *config.Share
	for i := range cfg.Shares {
		if cfg.Shares[i].ReplicaOf == id {
			sh = &cfg.Shares[i]
		}
	}
	if sh == nil {
		if *name == "" {
			*name = filepath.Base(abs)
			if cfg.Share(*name) != nil {
				*name += "-replica"
			}
		}
		if err := config.ValidShareName(*name); err != nil {
			return err
		}
		if cfg.Share(*name) != nil {
			return fmt.Errorf("a share named %q exists; pick another with -name", *name)
		}
		cfg.Shares = append(cfg.Shares, config.Share{Name: *name})
		sh = &cfg.Shares[len(cfg.Shares)-1]
	}
	explicit := false
	fs.Visit(func(f *flag.Flag) { explicit = explicit || f.Name == "encrypt" })
	if explicit || len(cfg.Shares) == 1 {
		// Only change a storage-wide setting when asked, or for the first folder.
		cfg.Encrypt = *encrypt
	}
	sh.Path, sh.ReplicaOf, sh.Filesystem = abs, id, diskOf(abs, *anyDisk)
	if err := cfg.Validate(); err != nil {
		return err
	}
	if cfg.Server.TLS.PinSHA256 == "" {
		fmt.Printf("Checking connection to %s ... ", cfg.Server.Address)
		if err := checkConnection(cfg, me); err != nil {
			fmt.Println("FAILED")
			return err
		}
		fmt.Println("OK")
	}
	if err := config.Save(*path, cfg); err != nil {
		return err
	}
	fmt.Printf("\n%s keeps copies of folder %s as %q.\n", abs, id, sh.Name)
	fmt.Println("Clients of the original folder send every file and folder they create or write here")
	fmt.Println("while this storage is healthy. Deletes, renames and reads are refused.")
	printDisk(sh.Filesystem)
	fmt.Printf("  encryption: %s\n\nThis storage's ID: %s\nConfig: %s\n\n", onOff(cfg.Encrypt), me.ID(), *path)
	fmt.Printf("Start (if not already running):  %s run\n", prog)
	return nil
}

func unshare(args []string) error {
	fs, path := cli.Flags(prog, "unshare", "storage")
	var clients cli.StringList
	fs.Var(&clients, "client", "remove only this client (repeatable); default removes the whole share")
	pos := cli.Parse(fs, args)
	if len(pos) != 1 {
		return errors.New("usage: storage unshare <share> [-client <ID>]")
	}
	if _, err := config.EnsureStorage(*path); err != nil {
		return err
	}
	cfg, err := config.ReadStorage(*path)
	if err != nil {
		return err
	}
	sh := cfg.Share(pos[0])
	if sh == nil {
		return fmt.Errorf("no share named %q", pos[0])
	}
	if len(clients) == 0 {
		kept := cfg.Shares[:0]
		for _, s := range cfg.Shares {
			if s.Name != pos[0] {
				kept = append(kept, s)
			}
		}
		cfg.Shares = kept
		fmt.Printf("Stopped sharing %q (the folder itself is untouched).\n", pos[0])
	} else {
		for _, c := range clients {
			id, err := identity.NormalizeID(c)
			if err != nil {
				return err
			}
			kept := sh.Clients[:0]
			for _, g := range sh.Clients {
				if g.ID != id {
					kept = append(kept, g)
				}
			}
			sh.Clients = kept
			fmt.Printf("Client %s can no longer use %q.\n", id, sh.Name)
		}
	}
	return config.Save(*path, cfg)
}

func list(args []string) error {
	fs, path := cli.Flags(prog, "list", "storage")
	fs.Parse(args)
	if _, err := config.EnsureStorage(*path); err != nil {
		return err
	}
	cfg, err := config.ReadStorage(*path)
	if err != nil {
		return fmt.Errorf("%w (share a folder first: storage share <folder> -client <ID> -server <ip>)", err)
	}
	if me, err := identity.Load(cfg.KeyFile); err == nil {
		fmt.Printf("Storage ID: %s\n", me.ID())
	}
	fmt.Printf("Server:     %s\n", cfg.Server.Address)
	fmt.Printf("Encryption: %s\n\n", encryptionText(cfg.Encrypt))
	if len(cfg.Shares) == 0 {
		fmt.Println("No shares yet.")
		return nil
	}
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "SHARE\tFOLDER\tCLIENT\tDRIVE\tACCESS")
	for _, s := range cfg.Shares {
		if s.IsReplica() {
			continue
		}
		if len(s.Clients) == 0 {
			fmt.Fprintf(tw, "%s\t%s\t(none)\t\t\n", s.Name, s.Path)
		}
		for _, g := range s.Clients {
			access := "read-write"
			if s.ReadOnly || g.ReadOnly {
				access = "read-only"
			}
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", s.Name, s.Path, g.ID, driveName(&s, &g), access)
		}
	}
	tw.Flush()
	fmt.Println()
	tw = tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "SHARE\tREPLICA ID (secret; give only to replica storages)\tROLE")
	for _, s := range cfg.Shares {
		if s.IsReplica() {
			fmt.Fprintf(tw, "%s\t%s\tcopy of another storage's folder (%s)\n", s.Name, s.ReplicaOf, s.Path)
		} else {
			id := s.ReplicaID
			if id == "" {
				id = "(created when the agent starts)"
			}
			fmt.Fprintf(tw, "%s\t%s\toriginal\n", s.Name, id)
		}
	}
	tw.Flush()
	fmt.Println()
	tw = tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "SHARE\tDISK (folder is only served from it)\tNOW")
	for _, s := range cfg.Shares {
		want := s.Filesystem
		now, err := diskstats.Filesystem(s.Path)
		state := "ok"
		switch {
		case want == "":
			want, state = "any", ""
		case err != nil:
			state = err.Error()
		case now != want:
			state = "WAITING: now " + now
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\n", s.Name, want, state)
	}
	return tw.Flush()
}

// diskOf records the filesystem a folder is on, so it is only ever served
// from that disk ("" with -any-disk, or where this cannot be checked).
func diskOf(folder string, anyDisk bool) string {
	if anyDisk {
		return ""
	}
	d, err := diskstats.Filesystem(folder)
	if err != nil {
		fmt.Fprintf(os.Stderr, "warning: cannot tell which disk %s is on (%v); it will be served from any disk\n", folder, err)
		return ""
	}
	return d
}

func printDisk(fs string) {
	if fs == "" {
		fmt.Println("  disk: any (served from whatever is mounted there)")
		return
	}
	fmt.Printf("  disk: %s\n        (only served from this disk; if it is missing after a reboot the folder waits for it)\n", fs)
}

func driveName(s *config.Share, g *config.Grant) string {
	if g != nil && g.Drive != "" {
		return g.Drive
	}
	return s.Name
}

func onOff(b bool) string {
	if b {
		return "on"
	}
	return "off"
}

func encryptionText(on bool) string {
	if on {
		return "on (end-to-end TLS 1.3; hardware AES when both CPUs support it)"
	}
	return "off (only the server link's own TLS, if enabled on the server)"
}

func encrypt(args []string) error {
	fs, path := cli.Flags(prog, "encrypt", "storage")
	pos := cli.Parse(fs, args)
	if _, err := config.EnsureStorage(*path); err != nil {
		return err
	}
	cfg, err := config.ReadStorage(*path)
	if err != nil {
		return fmt.Errorf("%w (share a folder first: storage share <folder> -client <ID> -server <ip>)", err)
	}
	if len(pos) == 0 {
		fmt.Println("Encryption:", encryptionText(cfg.Encrypt))
		return nil
	}
	switch strings.ToLower(pos[0]) {
	case "on", "yes", "true", "1":
		cfg.Encrypt = true
	case "off", "no", "false", "0":
		cfg.Encrypt = false
	default:
		return errors.New("usage: storage encrypt on|off")
	}
	if err := config.Save(*path, cfg); err != nil {
		return err
	}
	fmt.Println("Encryption:", encryptionText(cfg.Encrypt))
	fmt.Println("Clients follow automatically; a running storage agent applies it to new connections.")
	return nil
}

func idCmd(args []string) error {
	fs, path := cli.Flags(prog, "id", "storage")
	fs.Parse(args)
	keyFile := filepath.Join(filepath.Dir(*path), "storage.key")
	if _, err := config.EnsureStorage(*path); err != nil {
		return err
	}
	if cfg, err := config.ReadStorage(*path); err == nil {
		keyFile = cfg.KeyFile
	}
	me, _, err := identity.LoadOrCreate(keyFile)
	if err != nil {
		return err
	}
	fmt.Println(me.ID())
	return nil
}

func run(args []string) error {
	fs, path := cli.Flags(prog, "run", "storage")
	fs.Parse(args)
	created, err := config.EnsureStorage(*path)
	if err != nil {
		return err
	}
	logCfg := config.DefaultLog()
	if raw, err := config.ReadStorage(*path); err == nil {
		logCfg = raw.Log
	}
	log, closer, err := logging.New("storage", logCfg)
	if err != nil {
		return err
	}
	defer closer.Close()
	if created {
		log.Info("created default config; share a folder with: storage share <folder> -client <ID> -server <ip>", "config", *path)
	}
	ctx, stop := cli.SignalContext()
	defer stop()
	cfg, err := cli.WaitValid(ctx, *path, config.LoadStorage, log)
	if err != nil {
		return nil // stopped while waiting
	}
	me, _, err := identity.LoadOrCreate(cfg.KeyFile)
	if err != nil {
		return err
	}
	ensureReplicaIDs(*path, me.ID(), cfg, log)

	svc := storage.New(cfg.Shares, log)
	svc.SetCompression(cfg.CompressionEnabled())
	defer svc.Close()
	logShares(log, cfg)
	log.Info("storage agent starting", "id", me.ID(), "name", cfg.Name, "server", cfg.Server.Address, "version", version.Version)

	var current atomic.Pointer[agent.Session]
	var shared atomic.Pointer[config.Storage]
	shared.Store(cfg)
	sec := protocol.PeerSecurity{Identity: me, Encrypt: func() bool { return shared.Load().Encrypt }}
	directAddrs := startDirect(ctx, cfg, me, svc.Handle, func(id string) bool {
		return slices.Contains(shared.Load().ClientIDs(), id)
	}, sec.Encrypt, log)

	var problems atomic.Pointer[[]string]
	problems.Store(&[]string{})
	announce := func(ctx context.Context, s *agent.Session) {
		c := shared.Load()
		actx, cancel := context.WithTimeout(ctx, 15*time.Second)
		defer cancel()
		a := storage.Announcement(c, me.ID())
		a.Problems, a.Clock, a.Direct = *problems.Load(), time.Now().UnixNano(), directAddrs()
		if err := s.Announce(actx, a); err != nil {
			log.Warn("could not announce shares to the server", "err", err)
		}
	}
	checkHealth := func() bool {
		next := svc.Problems()
		if slices.Equal(next, *problems.Load()) {
			return false
		}
		problems.Store(&next)
		return true
	}
	checkHealth()
	go func() {
		t := time.NewTicker(healthInterval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if checkHealth() {
					if s := current.Load(); s != nil {
						announce(ctx, s)
					}
				}
			}
		}
	}()

	restart := cli.WatchUpdates(ctx, stop, prog, config.UpdatesMode(cfg.Updates), func() protocol.Opener {
		if s := current.Load(); s != nil {
			return s.Relay()
		}
		return nil
	}, log)

	go cli.WatchFile(ctx, *path, func() {
		next, err := config.LoadStorage(*path)
		if err != nil {
			log.Error("config reload failed; keeping previous shares", "err", err)
			return
		}
		ensureReplicaIDs(*path, me.ID(), next, log)
		shared.Store(next)
		svc.Update(next.Shares)
		svc.SetCompression(next.CompressionEnabled())
		logShares(log, next)
		checkHealth()
		if s := current.Load(); s != nil {
			announce(ctx, s)
		}
	})

	err = agent.Run(ctx, agent.Options{
		Role:     protocol.RoleStorage,
		Name:     cfg.Name,
		Identity: me,
		Upstream: cfg.Server,
		Log:      log,
		OnServerPin: func(pin string) {
			savePin(*path, pin, log)
		},
		OnConnect: func(ctx context.Context, s *agent.Session) error {
			current.Store(s)
			defer current.CompareAndSwap(s, nil)
			defer func() {
				if n := svc.CloseHandles(); n > 0 {
					log.Info("closed files left open by the previous session", "count", n)
				}
			}()
			announce(ctx, s)
			_ = protocol.ServePeer(ctx, s, svc.Handle, svc.OnEvent, sec, log)
			return nil
		},
	})
	if restart() {
		return cli.ErrRestart
	}
	return err
}

// startDirect accepts direct connections from clients on the same network
// and returns the addresses to announce for them (none when disabled or
// when the port cannot be opened).
func startDirect(ctx context.Context, cfg *config.Storage, me *identity.Identity, h protocol.Handler,
	allowed func(string) bool, encrypts func() bool, log *slog.Logger) func() []string {
	none := func() []string { return nil }
	if !cfg.Direct.Enabled() {
		return none
	}
	ln, err := net.Listen("tcp", cfg.Direct.Listen)
	if err != nil {
		log.Warn("direct connections disabled: cannot listen", "listen", cfg.Direct.Listen, "err", err)
		return none
	}
	_, port, _ := net.SplitHostPort(ln.Addr().String())
	log.Info("accepting direct connections from clients on the same network", "listen", ln.Addr().String())
	go direct.Serve(ctx, ln, me, allowed, encrypts, h, log.With("component", "direct"))
	if len(cfg.Direct.Addresses) > 0 {
		addrs := cfg.Direct.Addresses
		return func() []string { return addrs }
	}
	// Interface addresses can change (DHCP); read them at each announce.
	return func() []string { return direct.LocalAddrs(port) }
}

// ensureReplicaIDs gives new folders a replica ID and saves the config.
func ensureReplicaIDs(path, owner string, cfg *config.Storage, log *slog.Logger) {
	if !cfg.EnsureReplicaIDs(owner) {
		return
	}
	if err := config.Save(path, cfg); err != nil {
		log.Warn("could not save new replica IDs", "err", err)
	}
}

func logShares(log *slog.Logger, cfg *config.Storage) {
	log.Info("end-to-end encryption", "enabled", cfg.Encrypt)
	if len(cfg.Shares) == 0 {
		log.Warn("no folders shared yet; use: storage share <folder> -client <ID>, or storage replicate <folder> -replica-id <ID>")
	}
	for _, s := range cfg.Shares {
		if s.IsReplica() {
			log.Info("keeping copies of a folder", "share", s.Name, "path", s.Path, "replica_of", s.ReplicaOf)
			continue
		}
		log.Info("sharing folder", "share", s.Name, "path", s.Path, "clients", len(s.Clients), "read_only", s.ReadOnly)
	}
}

// savePin stores a server fingerprint learned on first connect.
func savePin(path, pin string, log *slog.Logger) {
	cfg, err := config.ReadStorage(path)
	if err != nil {
		log.Warn("could not save server fingerprint", "err", err)
		return
	}
	cfg.Server.TLS.PinSHA256 = pin
	if err := config.Save(path, cfg); err != nil {
		log.Warn("could not save server fingerprint", "err", err)
		return
	}
	log.Info("trusted server certificate on first connect", "fingerprint", pin)
}

func validate(args []string) error {
	fs, path := cli.Flags(prog, "validate", "storage")
	fs.Parse(args)
	if _, err := config.EnsureStorage(*path); err != nil {
		return err
	}
	cfg, err := config.LoadStorage(*path)
	if err != nil {
		return err
	}
	fmt.Printf("%s: OK (%d shares, %d clients, server %s)\n", *path, len(cfg.Shares), len(cfg.ClientIDs()), cfg.Server.Address)
	return nil
}
