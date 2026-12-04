// Organization: Data in Peta
// Author: Arpana Shrivastva

package identity

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestLoadOrCreateIsStable(t *testing.T) {
	path := filepath.Join(t.TempDir(), "sub", "id.key")
	a, created, err := LoadOrCreate(path)
	if err != nil || !created {
		t.Fatalf("create: %v created=%v", err, created)
	}
	b, created, err := LoadOrCreate(path)
	if err != nil || created {
		t.Fatalf("reload: %v created=%v", err, created)
	}
	if a.ID() != b.ID() || a.ID() != IDFromKey(b.PublicKey()) {
		t.Fatalf("ID changed: %s vs %s", a.ID(), b.ID())
	}
	if len(a.ID()) != 24 || strings.Count(a.ID(), "-") != 4 {
		t.Fatalf("unexpected ID format %q", a.ID())
	}
}

func TestNormalizeID(t *testing.T) {
	id, _, _ := LoadOrCreate(filepath.Join(t.TempDir(), "id.key"))
	sloppy := strings.ToLower(strings.ReplaceAll(id.ID(), "-", " "))
	sloppy = strings.NewReplacer("o", "0", "i", "1", "b", "8").Replace(sloppy)
	got, err := NormalizeID(sloppy)
	if err != nil || got != id.ID() {
		t.Fatalf("NormalizeID(%q) = %q, %v; want %q", sloppy, got, err, id.ID())
	}
	for _, bad := range []string{"", "ABCD", strings.Repeat("A", 21), "AAAA-AAAA-AAAA-AAAA-AAA!"} {
		if _, err := NormalizeID(bad); err == nil {
			t.Errorf("NormalizeID(%q) accepted", bad)
		}
	}
}

func TestChallengeSignature(t *testing.T) {
	id, _, _ := LoadOrCreate(filepath.Join(t.TempDir(), "id.key"))
	msg := ChallengeMessage([]byte("nonce"), 1)
	sig := id.Sign(msg)
	if !Verify(id.PublicKey(), msg, sig) {
		t.Fatal("valid signature rejected")
	}
	if Verify(id.PublicKey(), ChallengeMessage([]byte("nonce"), 2), sig) {
		t.Fatal("signature for another role accepted")
	}
}

func TestReplicaID(t *testing.T) {
	owner := "ABCD-EFGH-IJKL-MNOP-QRST"
	a, b := NewReplicaID(owner), NewReplicaID(owner)
	if a == b {
		t.Fatal("replica IDs repeat")
	}
	if ReplicaOwner(a) != owner {
		t.Fatalf("owner of %s = %s", a, ReplicaOwner(a))
	}
	n, err := NormalizeReplicaID(strings.ToLower(strings.ReplaceAll(a, "-", " ")))
	if err != nil || n != a {
		t.Fatalf("normalize: %q, %v", n, err)
	}
	if _, err := NormalizeReplicaID(owner); err == nil {
		t.Fatal("a storage ID was accepted as replica ID")
	}
}

func TestReplicaProof(t *testing.T) {
	owner := "ABCD-EFGH-IJKL-MNOP-QRST"
	rid := NewReplicaID(owner)
	k := NewReplicaKey(rid)
	if NewReplicaKey(rid).Tag() != k.Tag() {
		t.Fatal("tag not stable")
	}
	proof := k.Prove(ReplicaHolderRole, "HOLD-ERID-AAAA-BBBB-CCCC")
	if !VerifyReplica(k.Public(), k.Tag(), ReplicaHolderRole, "HOLD-ERID-AAAA-BBBB-CCCC", proof) {
		t.Fatal("valid proof rejected")
	}
	if VerifyReplica(k.Public(), k.Tag(), ReplicaHolderRole, "OTHE-RIDX-AAAA-BBBB-CCCC", proof) {
		t.Fatal("proof reused by another machine")
	}
	if VerifyReplica(k.Public(), k.Tag(), ReplicaOwnerRole, "HOLD-ERID-AAAA-BBBB-CCCC", proof) {
		t.Fatal("holder proof accepted as owner proof")
	}
	wrong := NewReplicaKey(NewReplicaID(owner))
	if VerifyReplica(wrong.Public(), k.Tag(), ReplicaHolderRole, "HOLD-ERID-AAAA-BBBB-CCCC", wrong.Prove(ReplicaHolderRole, "HOLD-ERID-AAAA-BBBB-CCCC")) {
		t.Fatal("wrong replica ID accepted for the tag")
	}
}
