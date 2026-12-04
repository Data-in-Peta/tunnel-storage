// Organization: Data in Peta
// Author: Arpana Shrivastva

package service

import (
	"context"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"os/user"
	"path/filepath"
	"strconv"
	"strings"
)

func hook(ctx context.Context, cancel context.CancelFunc) (context.Context, context.CancelFunc) {
	return ctx, cancel
}

func unitPath(role string) string { return "/etc/systemd/system/" + Name(role) + ".service" }

// Restart=always with no start limit: the service comes back after crashes,
// after "kill", and keeps retrying however long a dependency is missing.
const unitTemplate = `# Created by "%[1]s install". Remove with "%[1]s uninstall".
[Unit]
Description=storage-tunnel %[1]s
Wants=network-online.target
After=network-online.target
StartLimitIntervalSec=0

[Service]
Type=simple
User=%[2]s
%[5]sExecStart=%[3]s run -config %[4]s
Restart=always
RestartSec=3
TimeoutStopSec=20
LimitNOFILE=65536

[Install]
WantedBy=multi-user.target
`

// quote escapes a path for systemd's ExecStart.
func quote(s string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`, "%", "%%", "$", "$$").Replace(s) + `"`
}

func Install(o Options) error {
	if os.Geteuid() != 0 {
		return errors.New("installing a service needs root; run it with sudo")
	}
	if _, err := exec.LookPath("systemctl"); err != nil {
		return errors.New("systemd (systemctl) not found; start '<binary> run' from your init system instead")
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	if exe, err = filepath.EvalSymlinks(exe); err != nil {
		return err
	}
	if strings.HasPrefix(exe, os.TempDir()+"/") {
		return fmt.Errorf("%s is in a temporary folder; copy the binary to a permanent place (e.g. /usr/local/bin) first", exe)
	}
	if o.Role == "client" && o.User != "" && o.User != "root" {
		// Lets root and other users see partitions mounted by the client.
		if err := allowOtherUsers(); err != nil {
			fmt.Fprintf(os.Stderr, "warning: partitions will be visible to %s only: %v\n", o.User, err)
		}
	}
	account := o.User
	if account == "" {
		account = "root"
	}
	u, err := user.Lookup(account)
	if err != nil {
		return err
	}
	uid, _ := strconv.Atoi(u.Uid)
	gid, _ := strconv.Atoi(u.Gid)
	for _, d := range o.Dirs {
		if err := os.MkdirAll(d, 0o750); err != nil {
			return err
		}
		if err := os.Chown(d, uid, gid); err != nil {
			return err
		}
	}
	for _, f := range o.Files {
		if err := os.Chown(f, uid, gid); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	pre := ""
	if o.Prepare && account != "root" {
		// "+" runs it as root: it creates folders the account itself may not.
		pre = fmt.Sprintf("ExecStartPre=+%s prepare -config %s -user %s\n", quote(exe), quote(o.Config), account)
	}
	unit := fmt.Sprintf(unitTemplate, o.Role, account, quote(exe), quote(o.Config), pre)
	if err := os.WriteFile(unitPath(o.Role), []byte(unit), 0o644); err != nil {
		return err
	}
	name := Name(o.Role)
	for _, args := range [][]string{{"daemon-reload"}, {"enable", name}, {"restart", name}} {
		if out, err := exec.Command("systemctl", args...).CombinedOutput(); err != nil {
			return fmt.Errorf("systemctl %s: %v: %s", strings.Join(args, " "), err, strings.TrimSpace(string(out)))
		}
	}
	return nil
}

func Uninstall(role string) error {
	if os.Geteuid() != 0 {
		return errors.New("removing a service needs root; run it with sudo")
	}
	name := Name(role)
	if _, err := os.Stat(unitPath(role)); errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("service %s is not installed", name)
	}
	_ = exec.Command("systemctl", "disable", "--now", name).Run()
	if err := os.Remove(unitPath(role)); err != nil {
		return err
	}
	return exec.Command("systemctl", "daemon-reload").Run()
}

// Restart restarts the service if it is installed and running. It reports
// whether it did.
func Restart(role string) (bool, error) {
	if _, err := os.Stat(unitPath(role)); err != nil {
		return false, nil
	}
	if exec.Command("systemctl", "is-active", "--quiet", Name(role)).Run() != nil {
		return false, nil
	}
	if out, err := exec.Command("systemctl", "restart", Name(role)).CombinedOutput(); err != nil {
		return false, fmt.Errorf("systemctl restart %s: %v: %s", Name(role), err, strings.TrimSpace(string(out)))
	}
	return true, nil
}

// Status is a one-line description of the installed service.
func Status(role string) string {
	if _, err := os.Stat(unitPath(role)); err != nil {
		return "not installed"
	}
	out, _ := exec.Command("systemctl", "is-active", Name(role)).Output()
	enabled, _ := exec.Command("systemctl", "is-enabled", Name(role)).Output()
	return fmt.Sprintf("%s, %s at boot", strings.TrimSpace(string(out)), strings.TrimSpace(string(enabled)))
}

// LogHint tells the user where the service output goes.
func LogHint(role string) string {
	return "journalctl -u " + Name(role) + " -f"
}

// allowOtherUsers enables user_allow_other in /etc/fuse.conf.
func allowOtherUsers() error {
	const conf = "/etc/fuse.conf"
	data, err := os.ReadFile(conf)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	lines := strings.Split(strings.TrimRight(string(data), "\n"), "\n")
	for i, l := range lines {
		switch strings.TrimSpace(l) {
		case "user_allow_other":
			return nil
		case "#user_allow_other", "# user_allow_other":
			lines[i] = "user_allow_other"
			return os.WriteFile(conf, []byte(strings.Join(lines, "\n")+"\n"), 0o644)
		}
	}
	return os.WriteFile(conf, []byte(strings.TrimLeft(strings.Join(append(lines, "user_allow_other"), "\n"), "\n")+"\n"), 0o644)
}
