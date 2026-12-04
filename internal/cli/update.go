// Organization: Data in Peta
// Author: Arpana Shrivastva

package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net"
	"os"
	"sync/atomic"
	"time"

	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/service"
	"storage-tunnel/internal/update"
	"storage-tunnel/internal/version"
)

// ErrRestart ends a service's run after an update was installed; Main
// exits with update.ExitCode so the service manager starts the new
// version.
var ErrRestart = errors.New("restarting to run the updated version")

// UpdateFlags adds the flags of the "update" command.
func UpdateFlags(fs *flag.FlagSet) (check, force *bool) {
	check = fs.Bool("check", false, "only show whether a newer version is offered")
	force = fs.Bool("force", false, "install the offered version even if it is not newer")
	return
}

// Update installs the release src offers for role over this program and
// restarts the service if it runs.
func Update(ctx context.Context, role string, src update.Source, check, force bool) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
	defer cancel()
	m, f, newer, err := update.Check(ctx, src, role, version.Version)
	if err != nil {
		return err
	}
	fmt.Printf("Running %s; offered %s (published %s)\n", version.Version, m.Version, m.Published.Local().Format("2006-01-02 15:04"))
	if m.Notes != "" {
		fmt.Printf("  %s\n", m.Notes)
	}
	if !newer && !force {
		fmt.Println("Up to date.")
		return nil
	}
	if check {
		fmt.Printf("Install it with: %s update\n", role)
		return nil
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	fmt.Printf("Downloading %s (%.1f MB)...\n", f.Name, float64(f.Size)/1e6)
	if err := update.Install(ctx, src, f, exe); err != nil {
		return err
	}
	fmt.Printf("Installed %s at %s.\n", m.Version, exe)
	restarted, err := service.Restart(role)
	switch {
	case err != nil:
		fmt.Printf("Could not restart the service (%v); restart it to use the new version.\n", err)
	case restarted:
		fmt.Printf("Service %s restarted.\n", service.Name(role))
	}
	return nil
}

// UpdateCheckEvery is how often services look for a new release.
const UpdateCheckEvery = 6 * time.Hour

// WatchUpdates looks for releases in the background while a service runs
// (see update.Watch). relay returns the current link to the server, or nil
// while disconnected. When a release was installed it calls stop, and the
// returned function reports true: the service should return ErrRestart.
func WatchUpdates(ctx context.Context, stop context.CancelFunc, role, mode string, relay func() protocol.Opener, log *slog.Logger) func() bool {
	var restart atomic.Bool
	src := update.Relay{O: update.OpenerFunc(func() (net.Conn, error) {
		o := relay()
		if o == nil {
			return nil, errors.New("not connected to the server")
		}
		return o.Open()
	})}
	go func() {
		if update.Watch(ctx, src, role, version.Version, mode, UpdateCheckEvery, log) {
			restart.Store(true)
			stop()
		}
	}()
	return restart.Load
}
