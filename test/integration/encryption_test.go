// Organization: Data in Peta
// Author: Arpana Shrivastva

package integration

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/protocol"
)

// Streams that must be encrypted (copies of an encrypted folder) are refused
// by a storage that does not encrypt, before any request reaches it.
func TestRequireEncryptionRefusesPlainStreams(t *testing.T) {
	e := startRelay(t)
	me, plain := newIdentity(t), newIdentity(t)
	dir := t.TempDir()
	storageAgent(t, e, "plain", plain, []config.Share{{Name: "data", Path: dir, Clients: []config.Grant{{ID: me.ID()}}}}, false)
	cli := connect(t, e.options(t, protocol.RoleClient, "pc", me))
	if cli == nil {
		t.Fatal("client did not connect")
	}
	waitStorages(t, cli, plain.ID())
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	_, err := protocol.Call(ctx, cli.PeerFor(plain.ID(), func() bool { return true }), &protocol.Mkdir{Export: "data", Path: "secret"})
	if err == nil {
		t.Fatal("plain stream accepted although encryption is required")
	}
	if _, serr := os.Stat(filepath.Join(dir, "secret")); serr == nil {
		t.Fatal("the request reached the storage unencrypted")
	}
	if got := cli.Security(plain.ID()); got != "none" {
		t.Fatalf("security %q, want none", got)
	}
	if _, err := protocol.Call(ctx, cli.PeerFor(plain.ID(), func() bool { return false }), &protocol.Mkdir{Export: "data", Path: "open"}); err != nil {
		t.Fatalf("plain stream without the requirement: %v", err)
	}
	if _, err := os.Stat(filepath.Join(dir, "open")); err != nil {
		t.Fatal(err)
	}
}
