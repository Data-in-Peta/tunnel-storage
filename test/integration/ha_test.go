// Organization: Data in Peta
// Author: Arpana Shrivastva

package integration

import (
	"context"
	"testing"
	"time"

	"storage-tunnel/internal/agent"
	"storage-tunnel/internal/config"
	"storage-tunnel/internal/protocol"
)

// roles counts the agents registered at a relay by role.
func roles(e *env) (storages, clients int) {
	for _, s := range e.srv.Sessions() {
		switch s.Role {
		case protocol.RoleStorage:
			storages++
		case protocol.RoleClient:
			clients++
		}
	}
	return
}

func waitRoles(t *testing.T, what string, e *env, storages, clients int) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for {
		s, c := roles(e)
		if s == storages && c == clients {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s: %d storages and %d clients, want %d and %d", what, s, c, storages, clients)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A backup relay with the main server's certificate takes over while the
// main server is down; agents go back to the main server once it returns.
func TestFailoverToBackupRelayAndBack(t *testing.T) {
	main := startRelay(t)
	backup := &env{cfg: main.cfg, tlsConf: main.tlsConf, pin: main.pin}
	backup.start(t)
	backup.srv.SetStandby(true)
	withBackup := func(o agent.Options) agent.Options {
		o.Upstream.Backups = []string{backup.addr}
		o.FailbackEvery = 200 * time.Millisecond
		return o
	}
	me, nas := newIdentity(t), newIdentity(t)
	shares := []config.Share{{Name: "data", Path: t.TempDir(), Clients: []config.Grant{{ID: me.ID()}}}}
	runAgent(t, withBackup(storageOptions(t, main, nas, shares, true)))
	cli := runAgent(t, withBackup(main.options(t, protocol.RoleClient, "pc", me)))
	eventuallyWorks(t, "main server", cli, nas.ID(), 5*time.Second)
	waitRoles(t, "backup while the main server is up", backup, 0, 0)

	old := cli.cur.Load()
	main.stop()
	waitGone(t, "main server stop", old.Mux.CloseChan())
	eventuallyWorks(t, "main server down, backup in use", cli, nas.ID(), 10*time.Second)
	waitRoles(t, "backup", backup, 1, 1)

	// One-shot commands find the backup too.
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	s, err := agent.Dial(ctx, withBackup(main.options(t, protocol.RoleClient, "pc-cmd", newIdentity(t))))
	if err != nil {
		t.Fatalf("one-shot dial with the main server down: %v", err)
	}
	s.Mux.Close()

	main.start(t)
	waitRoles(t, "main server after it came back", main, 1, 1)
	waitRoles(t, "backup after the main server came back", backup, 0, 0)
	eventuallyWorks(t, "main server back", cli, nas.ID(), 10*time.Second)

	// The standby relay does not report the agents that moved back.
	time.Sleep(100 * time.Millisecond)
	if off := backup.srv.Directory().Offline; len(off) != 0 {
		t.Fatalf("standby relay reports agents offline: %+v", off)
	}
}

// Without a reachable backup the agent keeps retrying the main server.
func TestBackupDownDoesNotBlockMain(t *testing.T) {
	main := startRelay(t)
	o := main.options(t, protocol.RoleClient, "pc", newIdentity(t))
	o.Upstream.Backups = []string{"127.0.0.1:1"} // nothing listens there
	cli := runAgent(t, o)
	deadline := time.Now().Add(5 * time.Second)
	for cli.cur.Load() == nil {
		if time.Now().After(deadline) {
			t.Fatal("not connected to the main server")
		}
		time.Sleep(20 * time.Millisecond)
	}
	old := cli.cur.Load()
	main.stop()
	waitGone(t, "main server stop", old.Mux.CloseChan())
	time.Sleep(500 * time.Millisecond) // both unreachable for a while
	main.start(t)
	waitRoles(t, "main server restarted", main, 0, 1)
}
