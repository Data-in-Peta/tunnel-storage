// Organization: Data in Peta
// Author: Arpana Shrivastva

package cli

import (
	"flag"
	"fmt"
	"os"
	"os/user"
	"path/filepath"
	"runtime"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/service"
)

func serviceCommands(prog string) []Command {
	return []Command{
		{Name: "install", Usage: "install as a system service (starts at boot, restarts automatically)", Run: func(args []string) error {
			return install(prog, args)
		}},
		{Name: "uninstall", Usage: "remove the system service (config and keys are kept)", Run: func(args []string) error {
			flag.NewFlagSet(prog+" uninstall", flag.ExitOnError).Parse(args)
			if err := service.Uninstall(prog); err != nil {
				return err
			}
			fmt.Printf("Service %s removed.\n", service.Name(prog))
			return nil
		}},
	}
}

func install(role string, args []string) error {
	defPath, defUser := serviceDefaults(role)
	fs := flag.NewFlagSet(role+" install", flag.ExitOnError)
	path := fs.String("config", defPath, "config file the service uses")
	account := defUser
	if runtime.GOOS == "linux" {
		fs.StringVar(&account, "user", defUser, "account the service runs as")
	}
	fs.Parse(args)
	abs, err := filepath.Abs(*path)
	if err != nil {
		return err
	}
	if _, err := ensureConfig(role, abs); err != nil {
		return err
	}
	dirs, files, err := serviceDirs(role, abs)
	if err != nil {
		return err
	}
	if err := service.Install(service.Options{Role: role, Config: abs, User: account, Dirs: dirs, Files: files, Prepare: role == "storage"}); err != nil {
		return err
	}
	who := ""
	if account != "" {
		who = " as " + account
	}
	fmt.Printf(`Installed service %s%s (config %s).
Status: %s
It starts at boot and is restarted automatically if it stops; it also
reconnects by itself when the server, a storage or the network comes back.
Logs: %s
`, service.Name(role), who, abs, service.Status(role), service.LogHint(role))
	return nil
}

// serviceDefaults keeps what the user already set up: under sudo, a user
// who has a config in their home folder (and none exists in the system
// folder) gets a service running as them with that config.
func serviceDefaults(role string) (path, account string) {
	path = config.DefaultPath(role)
	if runtime.GOOS != "linux" {
		return path, ""
	}
	if su := os.Getenv("SUDO_USER"); su != "" && su != "root" {
		if u, err := user.Lookup(su); err == nil {
			p := filepath.Join(u.HomeDir, ".config", "storage-tunnel", role+".yaml")
			_, errUser := os.Stat(p)
			_, errSys := os.Stat(path)
			if errUser == nil && errSys != nil {
				return p, su
			}
		}
	}
	return path, "root"
}

func ensureConfig(role, path string) (bool, error) {
	switch role {
	case "server":
		return config.EnsureServer(path)
	case "storage":
		return config.EnsureStorage(path)
	default:
		return config.EnsureClient(path)
	}
}

// serviceDirs lists folders and files the service account must be able to
// write: its config folder and file (learned fingerprints), key, logs and
// queues.
func serviceDirs(role, path string) (dirs, files []string, err error) {
	files = []string{path}
	add := func(d string) {
		if d != "" && d != "-" {
			dirs = append(dirs, d)
		}
	}
	if filepath.Base(filepath.Dir(path)) == "storage-tunnel" {
		add(filepath.Dir(path))
	}
	var logDir string
	switch role {
	case "server":
		c, err := config.ReadServer(path)
		if err != nil {
			return nil, nil, err
		}
		logDir = c.Log.Dir
		files = append(files, c.TLS.CertFile, c.TLS.KeyFile)
	case "storage":
		c, err := config.ReadStorage(path)
		if err != nil {
			return nil, nil, err
		}
		logDir = c.Log.Dir
		files = append(files, c.KeyFile)
	default:
		c, err := config.ReadClient(path)
		if err != nil {
			return nil, nil, err
		}
		logDir = c.Log.Dir
		files = append(files, c.KeyFile)
		add(c.DataDir)
	}
	add(logDir)
	return dirs, files, nil
}
