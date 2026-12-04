// Organization: Data in Peta
// Author: Arpana Shrivastva

package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"strings"

	"storage-tunnel/internal/cli"
	"storage-tunnel/internal/config"
	"storage-tunnel/internal/diskstats"
	"storage-tunnel/internal/gui"
	"storage-tunnel/internal/identity"
	"storage-tunnel/internal/service"
	"storage-tunnel/internal/version"
)

func guiCmd(args []string) error {
	fs, path := cli.Flags(prog, "gui", "storage")
	fs.Parse(args)
	return cli.ServeGUI(prog, "storage-tunnel storage settings", &storageApp{path: *path, run: selfRun(*path)}, args)
}

// selfRun runs one of this program's commands with the config at path and
// returns what it printed.
func selfRun(path string) func(args ...string) (string, error) {
	return func(args ...string) (string, error) {
		exe, err := os.Executable()
		if err != nil {
			return "", err
		}
		out, err := exec.Command(exe, append(args, "-config", path)...).CombinedOutput()
		text := strings.TrimSpace(string(out))
		if err != nil {
			if text == "" {
				text = err.Error()
			}
			return "", errors.New(text)
		}
		return text, nil
	}
}

// storageApp is the settings window: shared folders with their clients and
// replica IDs, replica folders and the storage-wide settings.
type storageApp struct {
	path string
	run  func(args ...string) (string, error)
}

type guiGrant struct {
	ID       string `json:"id"`
	Drive    string `json:"drive"`
	ReadOnly bool   `json:"readOnly"`
}

type guiShare struct {
	Name      string     `json:"name"`
	Path      string     `json:"path"`
	ReadOnly  bool       `json:"readOnly"`
	ReplicaID string     `json:"replicaID,omitempty"`
	ReplicaOf string     `json:"replicaOf,omitempty"`
	Disk      string     `json:"disk"`
	DiskState string     `json:"diskState"`
	Clients   []guiGrant `json:"clients"`
}

func (a *storageApp) load() (*config.Storage, error) {
	if _, err := config.EnsureStorage(a.path); err != nil {
		return nil, err
	}
	return config.ReadStorage(a.path)
}

func (a *storageApp) State() (any, error) {
	cfg, err := a.load()
	if err != nil {
		return nil, err
	}
	id := ""
	if me, err := identity.Load(cfg.KeyFile); err == nil {
		id = me.ID()
	} else if me, _, err := identity.LoadOrCreate(cfg.KeyFile); err == nil {
		id = me.ID()
	}
	direct := cfg.Direct.Listen
	if direct == "" {
		direct = ":" + config.DefaultDirectPort
	}
	st := map[string]any{
		"role": "storage", "id": id, "name": cfg.Name, "server": cfg.Server.Address, "version": version.Version,
		"os": runtime.GOOS, "config": a.path, "service": service.Status(prog), "elevated": gui.Elevated(),
		"settings": map[string]string{
			"name": cfg.Name, "server": cfg.Server.Address, "encrypt": onOff(cfg.Encrypt),
			"compression": onOff(cfg.CompressionEnabled()), "direct": direct, "updates": config.UpdatesMode(cfg.Updates),
			"backups": strings.Join(cfg.Server.Backups, ", "),
		},
	}
	shares := []guiShare{}
	for _, s := range cfg.Shares {
		g := guiShare{Name: s.Name, Path: s.Path, ReadOnly: s.ReadOnly, ReplicaID: s.ReplicaID, ReplicaOf: s.ReplicaOf,
			Disk: s.Filesystem, Clients: []guiGrant{}}
		if s.Filesystem != "" {
			now, err := diskstats.Filesystem(s.Path)
			switch {
			case err != nil:
				g.DiskState = "folder missing"
			case now != s.Filesystem:
				g.DiskState = "waiting for disk " + s.Filesystem
			default:
				g.DiskState = "ok"
			}
		}
		for _, c := range s.Clients {
			g.Clients = append(g.Clients, guiGrant{ID: c.ID, Drive: driveName(&s, &c), ReadOnly: s.ReadOnly || c.ReadOnly})
		}
		shares = append(shares, g)
	}
	st["shares"] = shares
	if cfg.Server.Address == "" {
		st["notes"] = []string{"Enter the server under Settings (or share the first folder) to connect this storage."}
	}
	return st, nil
}

func (a *storageApp) Do(action string, args map[string]string) (string, error) {
	flag := func(name, value string) []string {
		if value == "" {
			return nil
		}
		return []string{"-" + name, value}
	}
	yes := func(k string) bool { return args[k] == "true" }
	switch action {
	case "status":
		return a.run("list")
	case "restart":
		if _, err := service.Restart(prog); err != nil {
			return "", err
		}
		return "Service restarted.", nil
	case "install":
		return a.run("install")
	case "share":
		if args["path"] == "" {
			return "", errors.New("choose the folder to share")
		}
		cmd := []string{"share", args["path"]}
		cmd = append(cmd, flag("name", args["name"])...)
		if args["client"] != "" {
			c := args["client"]
			if args["drive"] != "" {
				c += "=" + args["drive"]
			}
			cmd = append(cmd, "-client", c)
		} else {
			cmd = append(cmd, flag("drive", args["drive"])...)
		}
		if yes("readonly") {
			cmd = append(cmd, "-read-only")
		}
		if yes("anydisk") {
			cmd = append(cmd, "-any-disk")
		}
		return a.run(cmd...)
	case "grant":
		cfg, err := a.load()
		if err != nil {
			return "", err
		}
		sh := cfg.Share(args["share"])
		if sh == nil || sh.IsReplica() {
			return "", fmt.Errorf("no shared folder %q", args["share"])
		}
		if args["client"] == "" {
			return "", errors.New("enter the client's ID")
		}
		c := args["client"]
		if args["drive"] != "" {
			c += "=" + args["drive"]
		}
		cmd := []string{"share", sh.Path, "-name", sh.Name, "-client", c, "-read-only=" + fmt.Sprint(yes("readonly"))}
		if sh.Filesystem == "" {
			cmd = append(cmd, "-any-disk")
		}
		if _, err := a.run(cmd...); err != nil {
			return "", err
		}
		return fmt.Sprintf("Client %s may use %s.", args["client"], sh.Name), nil
	case "revoke":
		return a.run("unshare", args["share"], "-client", args["client"])
	case "unshare":
		return a.run("unshare", args["share"])
	case "replicate":
		if args["path"] == "" || args["replicaid"] == "" {
			return "", errors.New("enter the folder and the Folder-Replica-ID")
		}
		cmd := []string{"replicate", args["path"], "-replica-id", args["replicaid"]}
		return a.run(append(cmd, flag("name", args["name"])...)...)
	case "settings":
		return a.saveSettings(args)
	}
	return "", fmt.Errorf("unknown action %q", action)
}

func (a *storageApp) saveSettings(args map[string]string) (string, error) {
	cfg, err := a.load()
	if err != nil {
		return "", err
	}
	if v, ok := args["name"]; ok && v != "" {
		cfg.Name = v
	}
	if v := args["encrypt"]; v != "" {
		cfg.Encrypt = v == "on"
	}
	if v := args["compression"]; v != "" {
		cfg.Compression = v
		if v == "on" {
			cfg.Compression = ""
		}
	}
	if v, ok := args["direct"]; ok {
		if v == ":"+config.DefaultDirectPort {
			v = ""
		}
		cfg.Direct.Listen = v
	}
	if v := args["updates"]; v != "" {
		cfg.Updates = v
		if v == "notify" {
			cfg.Updates = ""
		}
	}
	if v, ok := args["backups"]; ok {
		cfg.Server.Backups = config.SplitList(v)
	}
	newServer := false
	if v := strings.TrimSpace(args["server"]); v != "" && config.WithPort(v) != cfg.Server.Address {
		cfg.Server.Address, cfg.Server.TLS.PinSHA256 = config.WithPort(v), ""
		newServer = true
	}
	if err := cfg.Validate(); err != nil {
		return "", err
	}
	if newServer {
		me, _, err := identity.LoadOrCreate(cfg.KeyFile)
		if err != nil {
			return "", err
		}
		if err := checkConnection(cfg, me); err != nil {
			return "", fmt.Errorf("cannot reach server %s: %w", cfg.Server.Address, err)
		}
	}
	if err := config.Save(a.path, cfg); err != nil {
		return "", err
	}
	msg := "Saved. The running service applies it automatically."
	if newServer {
		msg = "Saved and connected to the new server. Restart the service to switch it over."
	}
	return msg, nil
}
