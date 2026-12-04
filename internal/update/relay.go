// Organization: Data in Peta
// Author: Arpana Shrivastva

package update

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"net"
	"os"
	"time"

	"storage-tunnel/internal/protocol"
)

// Relay fetches the release the relay server offers.
type Relay struct{ O protocol.Opener }

func (r Relay) Manifest(ctx context.Context) ([]byte, []byte, error) {
	resp, err := protocol.Call(ctx, r.O, &protocol.GetRelease{})
	if err != nil {
		return nil, nil, err
	}
	m, ok := resp.(*protocol.Release)
	if !ok {
		return nil, nil, fmt.Errorf("unexpected reply %T", resp)
	}
	return m.Manifest, m.Signature, nil
}

func (r Relay) ReadAt(ctx context.Context, name string, off int64, n int) ([]byte, error) {
	resp, err := protocol.Call(ctx, r.O, &protocol.GetReleaseFile{Name: name, Offset: uint64(off), Size: uint32(n)})
	if err != nil {
		return nil, err
	}
	d, ok := resp.(*protocol.ReleaseData)
	if !ok {
		return nil, fmt.Errorf("unexpected reply %T", resp)
	}
	return d.Data, nil
}

// Watch checks for releases now and then while ctx lasts. In mode "auto"
// it installs a newer one and returns true: the caller should exit with
// ExitCode so the service manager starts the new version. In mode
// "notify" it only logs.
func Watch(ctx context.Context, src Source, role, current, mode string, every time.Duration, log *slog.Logger) bool {
	if mode == "off" || PublicKey == "" {
		return false
	}
	exe, err := os.Executable()
	if err != nil {
		return false
	}
	Cleanup(exe)
	// Spread checks so all agents do not download at the same moment.
	wait := time.Minute + rand.N(time.Minute)
	announced := ""
	for {
		select {
		case <-ctx.Done():
			return false
		case <-time.After(wait):
		}
		wait = every + rand.N(every/4+1)
		cctx, cancel := context.WithTimeout(ctx, 10*time.Minute)
		m, f, newer, err := Check(cctx, src, role, current)
		if err != nil || !newer {
			cancel()
			if err != nil && protocol.CodeOf(err) != protocol.CodeNotExist && ctx.Err() == nil {
				log.Debug("update check failed", "err", err)
			}
			continue
		}
		if mode != "auto" {
			cancel()
			if announced != m.Version {
				log.Info("a new version is available; install it with the update command", "version", m.Version, "running", current)
				announced = m.Version
			}
			continue
		}
		log.Info("installing update", "version", m.Version, "running", current)
		err = Install(cctx, src, f, exe)
		cancel()
		if err != nil {
			log.Warn("update failed; will try again later", "version", m.Version, "err", err)
			continue
		}
		log.Info("update installed; restarting", "version", m.Version)
		return true
	}
}

// OpenerFunc adapts a function to protocol.Opener.
type OpenerFunc func() (net.Conn, error)

func (f OpenerFunc) Open() (net.Conn, error) { return f() }
