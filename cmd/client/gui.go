// Organization: Data in Peta
// Author: Arpana Shrivastva

package main

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"strconv"
	"strings"

	"storage-tunnel/internal/cli"
	"storage-tunnel/internal/config"
	"storage-tunnel/internal/gui"
	"storage-tunnel/internal/identity"
	"storage-tunnel/internal/replica"
	"storage-tunnel/internal/service"
	"storage-tunnel/internal/version"
)

func guiCmd(args []string) error {
	flags, path := cli.Flags(prog, "gui", "client")
	flags.Parse(args)
	return cli.ServeGUI(prog, "storage-tunnel client settings", &clientApp{path: *path, run: selfRun(*path)}, args)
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

// clientApp is the settings window: this PC's ID, the storages that share
// with it and where their folders are mounted, and the client settings.
type clientApp struct {
	path string
	run  func(args ...string) (string, error)
}

type guiMount struct {
	Share    string `json:"share"`
	Volume   string `json:"volume"`
	Target   string `json:"target"`
	ReadOnly bool   `json:"readOnly"`
	Disabled bool   `json:"disabled"`
	Replicas bool   `json:"replicas"`
}

type guiStorage struct {
	ID     string     `json:"id"`
	Name   string     `json:"name"`
	Mounts []guiMount `json:"mounts"`
}

func (a *clientApp) load() (*config.Client, error) {
	if _, err := config.EnsureClient(a.path); err != nil {
		return nil, err
	}
	cfg, err := config.ReadClient(a.path)
	if err != nil {
		return nil, err
	}
	cfg.SetDefaults()
	return cfg, nil
}

func (a *clientApp) State() (any, error) {
	cfg, err := a.load()
	if err != nil {
		return nil, err
	}
	me, _, err := identity.LoadOrCreate(cfg.KeyFile)
	if err != nil {
		return nil, err
	}
	direct := "on"
	if !cfg.DirectEnabled() {
		direct = "off"
	}
	autoAccept := "on"
	if !cfg.AutoAcceptEnabled() {
		autoAccept = "off"
	}
	list := []guiStorage{}
	for _, st := range cfg.Storages {
		g := guiStorage{ID: st.ID, Name: st.Name, Mounts: []guiMount{}}
		tags := replica.ShareTags(&st)
		for _, m := range st.Mounts {
			g.Mounts = append(g.Mounts, guiMount{Share: m.Share, Volume: m.VolumeName, Target: m.Target,
				ReadOnly: m.ReadOnly, Disabled: m.Disabled, Replicas: tags[m.Share] != ""})
		}
		list = append(list, g)
	}
	st := map[string]any{
		"role": "client", "id": me.ID(), "name": cfg.Name, "server": cfg.Server.Address, "version": version.Version,
		"os": runtime.GOOS, "config": a.path, "service": service.Status(prog), "elevated": gui.Elevated(),
		"storages": list,
		"settings": map[string]string{
			"name": cfg.Name, "server": cfg.Server.Address, "autoAccept": autoAccept,
			"compression": cfg.Transfer.Compression, "direct": direct,
			"workers": strconv.Itoa(cfg.Transfer.Workers), "updates": config.UpdatesMode(cfg.Updates),
			"backups": strings.Join(cfg.Server.Backups, ", "),
		},
	}
	return st, nil
}

func (a *clientApp) Do(action string, args map[string]string) (string, error) {
	switch action {
	case "status":
		return a.run("storages")
	case "restart":
		if _, err := service.Restart(prog); err != nil {
			return "", err
		}
		return "Service restarted.", nil
	case "install":
		return a.run("install")
	case "init":
		if args["server"] == "" {
			return "", errors.New("enter the server's IP or name")
		}
		return a.run("init", "-server", args["server"])
	case "settings":
		return a.saveSettings(args)
	case "mount", "rename", "forget":
		return a.edit(action, args)
	}
	return "", fmt.Errorf("unknown action %q", action)
}

func (a *clientApp) edit(action string, args map[string]string) (string, error) {
	cfg, err := a.load()
	if err != nil {
		return "", err
	}
	st := cfg.Storage(args["storage"])
	if st == nil {
		return "", fmt.Errorf("unknown storage %q", args["storage"])
	}
	var msg string
	switch action {
	case "rename":
		name := strings.TrimSpace(args["name"])
		if name == "" {
			return "", errors.New("enter a name")
		}
		if other := cfg.Storage(name); other != nil && other.ID != st.ID {
			return "", fmt.Errorf("another storage is called %q", name)
		}
		st.Name, msg = name, "Renamed to "+name+"."
	case "forget":
		cfg.Storages = slices.DeleteFunc(cfg.Storages, func(s config.ClientStorage) bool { return s.ID == args["storage"] })
		msg = "Removed " + st.Name + "."
	case "mount":
		m := mountOf(st, args["share"])
		if m == nil {
			return "", fmt.Errorf("storage %s has no folder %q", st.Name, args["share"])
		}
		target := strings.TrimSpace(args["target"])
		if runtime.GOOS == "windows" && len(target) == 1 {
			target += ":"
		}
		if runtime.GOOS == "windows" {
			target = strings.ToUpper(target)
		}
		m.Target, m.Disabled = target, args["disabled"] == "true"
		msg = fmt.Sprintf("%s is mounted on %s.", m.VolumeName, m.Target)
		if m.Disabled {
			msg = m.VolumeName + " is not mounted."
		}
	}
	if err := cfg.Validate(); err != nil {
		return "", err
	}
	if err := config.Save(a.path, cfg); err != nil {
		return "", err
	}
	return msg + " The running service applies it automatically.", nil
}

func (a *clientApp) saveSettings(args map[string]string) (string, error) {
	cfg, err := a.load()
	if err != nil {
		return "", err
	}
	if v := strings.TrimSpace(args["name"]); v != "" {
		cfg.Name = v
	}
	if v := args["autoAccept"]; v != "" {
		on := v == "on"
		cfg.AutoAccept = &on
	}
	if v := args["compression"]; v != "" {
		cfg.Transfer.Compression = v
	}
	if v := args["direct"]; v != "" {
		cfg.Direct = v
		if v == "on" {
			cfg.Direct = ""
		}
	}
	if v := args["workers"]; v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			return "", fmt.Errorf("parallel transfers: %q is not a number", v)
		}
		cfg.Transfer.Workers = n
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
	if err := cfg.Validate(); err != nil {
		return "", err
	}
	if err := config.Save(a.path, cfg); err != nil {
		return "", err
	}
	if v := strings.TrimSpace(args["server"]); v != "" && config.WithPort(v) != cfg.Server.Address {
		// init checks the new server and learns its certificate.
		if _, err := a.run("init", "-server", v); err != nil {
			return "", fmt.Errorf("settings saved, but the new server is not reachable: %w", err)
		}
	}
	return "Saved. The running service applies it automatically.", nil
}
