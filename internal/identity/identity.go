// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package identity gives every storage and client machine a key pair and a
// short, human-friendly ID derived from the public key. Machines prove they
// own their ID by signing a challenge from the server, so an ID can be
// shared freely (e.g. read over the phone) without being a password.
package identity

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base32"
	"encoding/pem"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
)

// idChars is the number of base32 characters in an ID (100 bits).
const idChars = 20

var b32 = base32.StdEncoding.WithPadding(base32.NoPadding)

type Identity struct {
	priv ed25519.PrivateKey
	id   string
}

func (i *Identity) ID() string                   { return i.id }
func (i *Identity) PublicKey() ed25519.PublicKey { return i.priv.Public().(ed25519.PublicKey) }
func (i *Identity) Sign(msg []byte) []byte       { return ed25519.Sign(i.priv, msg) }

// PrivateKey is used for end-to-end TLS certificates; it never leaves the process.
func (i *Identity) PrivateKey() ed25519.PrivateKey { return i.priv }

// IDFromKey derives the ID for a public key, formatted XXXX-XXXX-XXXX-XXXX-XXXX.
func IDFromKey(pub ed25519.PublicKey) string {
	sum := sha256.Sum256(pub)
	raw := b32.EncodeToString(sum[:])[:idChars]
	var b strings.Builder
	for i := 0; i < idChars; i += 4 {
		if i > 0 {
			b.WriteByte('-')
		}
		b.WriteString(raw[i : i+4])
	}
	return b.String()
}

// NormalizeID accepts an ID typed by a person (any case, with or without
// dashes or spaces, common look-alike digits) and returns the canonical form.
func NormalizeID(s string) (string, error) {
	r := strings.NewReplacer("-", "", " ", "", "0", "O", "1", "I", "8", "B")
	raw := r.Replace(strings.ToUpper(strings.TrimSpace(s)))
	if len(raw) != idChars {
		return "", fmt.Errorf("%q is not a valid ID (expected %d letters/digits like ABCD-EFGH-IJKL-MNOP-QRST)", s, idChars)
	}
	for _, c := range raw {
		if !(c >= 'A' && c <= 'Z' || c >= '2' && c <= '7') {
			return "", fmt.Errorf("%q is not a valid ID (unexpected character %q)", s, c)
		}
	}
	var b strings.Builder
	for i := 0; i < idChars; i += 4 {
		if i > 0 {
			b.WriteByte('-')
		}
		b.WriteString(raw[i : i+4])
	}
	return b.String(), nil
}

// Verify checks that sig over msg was made by pub.
func Verify(pub, msg, sig []byte) bool {
	return len(pub) == ed25519.PublicKeySize && ed25519.Verify(pub, msg, sig)
}

// LoadOrCreate reads the key at path, generating and saving one if missing.
func LoadOrCreate(path string) (*Identity, bool, error) {
	id, err := Load(path)
	if err == nil {
		return id, false, nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return nil, false, err
	}
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, false, err
	}
	der, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return nil, false, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return nil, false, err
	}
	data := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})
	if err := os.WriteFile(path, data, 0o600); err != nil {
		return nil, false, err
	}
	return newIdentity(priv), true, nil
}

func Load(path string) (*Identity, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	block, _ := pem.Decode(data)
	if block == nil {
		return nil, fmt.Errorf("%s: not a PEM key", path)
	}
	k, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	priv, ok := k.(ed25519.PrivateKey)
	if !ok {
		return nil, fmt.Errorf("%s: not an ed25519 key", path)
	}
	return newIdentity(priv), nil
}

func newIdentity(priv ed25519.PrivateKey) *Identity {
	return &Identity{priv: priv, id: IDFromKey(priv.Public().(ed25519.PublicKey))}
}

// ChallengeMessage is what an agent signs to prove its identity. Binding
// the role prevents a signature for one role being replayed as another.
func ChallengeMessage(nonce []byte, role uint8) []byte {
	msg := append([]byte("storage-tunnel auth v1\x00"), role)
	return append(msg, nonce...)
}

// replicaChars is the random part of a replica ID (80 bits).
const replicaChars = 16

// NewReplicaID returns a unique ID for one shared folder of the storage
// with ID owner: the owner's ID followed by random groups. Storages started
// with this ID keep copies of the folder. The owner prefix lets the server
// accept the ID only from the storage that created it; the random part
// keeps it from being guessed.
func NewReplicaID(owner string) string {
	b := make([]byte, 10)
	_, _ = rand.Read(b)
	return owner + "-" + group(b32.EncodeToString(b)[:replicaChars])
}

func group(raw string) string {
	var b strings.Builder
	for i := 0; i < len(raw); i += 4 {
		if i > 0 {
			b.WriteByte('-')
		}
		b.WriteString(raw[i : i+4])
	}
	return b.String()
}

// NormalizeReplicaID is NormalizeID for replica IDs.
func NormalizeReplicaID(s string) (string, error) {
	r := strings.NewReplacer("-", "", " ", "", "0", "O", "1", "I", "8", "B")
	raw := r.Replace(strings.ToUpper(strings.TrimSpace(s)))
	if len(raw) != idChars+replicaChars {
		return "", fmt.Errorf("%q is not a valid replica ID (expected %d letters/digits in groups of 4)", s, idChars+replicaChars)
	}
	for _, c := range raw {
		if !(c >= 'A' && c <= 'Z' || c >= '2' && c <= '7') {
			return "", fmt.Errorf("%q is not a valid replica ID (unexpected character %q)", s, c)
		}
	}
	return group(raw), nil
}

// ReplicaOwner returns the ID of the storage that created replicaID.
func ReplicaOwner(replicaID string) string {
	n := idChars + idChars/4 - 1
	if len(replicaID) < n {
		return ""
	}
	return replicaID[:n]
}

// ReplicaKey is the signing key derived from a replica ID. The replica ID
// itself is a secret known only to the folder's storage and its replicas;
// they prove they know it by signing with this key. The server and the
// clients only ever see the public key and the tag derived from it, so
// neither can make a machine a replica.
type ReplicaKey struct {
	priv ed25519.PrivateKey
	tag  string
}

func NewReplicaKey(replicaID string) *ReplicaKey {
	seed := sha256.Sum256([]byte("storage-tunnel replica key v1\x00" + replicaID))
	priv := ed25519.NewKeyFromSeed(seed[:])
	return &ReplicaKey{priv: priv, tag: ReplicaTag(priv.Public().(ed25519.PublicKey))}
}

// Tag is the public address of the folder's replicas.
func (k *ReplicaKey) Tag() string { return k.tag }

func (k *ReplicaKey) Public() []byte { return k.priv.Public().(ed25519.PublicKey) }

// Replica proof roles.
const (
	ReplicaOwnerRole  = 'O'
	ReplicaHolderRole = 'R'
)

// Prove signs that the storage agentID owns (role ReplicaOwnerRole) or keeps
// copies of (ReplicaHolderRole) the folder. Binding the agent ID means a
// proof cannot be reused by another machine.
func (k *ReplicaKey) Prove(role byte, agentID string) []byte {
	return ed25519.Sign(k.priv, replicaMessage(role, agentID, k.tag))
}

// tagChars is the length of a replica tag (130 bits).
const tagChars = 26

// ReplicaTag derives the public tag of a replica public key.
func ReplicaTag(pub ed25519.PublicKey) string {
	sum := sha256.Sum256(pub)
	return "RT" + b32.EncodeToString(sum[:])[:tagChars]
}

// VerifyReplica checks a proof made with Prove for the given key and tag.
func VerifyReplica(pub []byte, tag string, role byte, agentID string, sig []byte) bool {
	return len(pub) == ed25519.PublicKeySize && ReplicaTag(pub) == tag &&
		ed25519.Verify(pub, replicaMessage(role, agentID, tag), sig)
}

func replicaMessage(role byte, agentID, tag string) []byte {
	return []byte("storage-tunnel replica v1\x00" + string(role) + agentID + "\x00" + tag)
}
