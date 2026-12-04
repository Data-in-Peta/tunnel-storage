// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package e2e encrypts client <-> storage streams end to end, so the relay
// server only forwards ciphertext. Both sides authenticate with the
// ed25519 key behind their machine ID; no certificate authority is involved.
//
// TLS 1.3 negotiates AES-GCM when both CPUs have AES instructions (AES-NI,
// ARMv8 crypto) and ChaCha20-Poly1305 otherwise, so hardware offload is
// used whenever both ends support it.
package e2e

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"fmt"
	"math/big"
	"net"
	"sync"
	"time"

	"storage-tunnel/internal/identity"
)

const alpn = "storage-tunnel-e2e/1"

var (
	certMu sync.Mutex
	certs  = map[string]tls.Certificate{}
)

// certificate returns a self-signed certificate for the identity's key,
// created once per process.
func certificate(id *identity.Identity) (tls.Certificate, error) {
	certMu.Lock()
	defer certMu.Unlock()
	if c, ok := certs[id.ID()]; ok {
		return c, nil
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: id.ID()},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(10 * 365 * 24 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, id.PublicKey(), id.PrivateKey())
	if err != nil {
		return tls.Certificate{}, err
	}
	c := tls.Certificate{Certificate: [][]byte{der}, PrivateKey: id.PrivateKey()}
	certs[id.ID()] = c
	return c, nil
}

// verifyID checks that the peer's certificate key belongs to want.
func verifyID(want string) func([][]byte, [][]*x509.Certificate) error {
	return func(raw [][]byte, _ [][]*x509.Certificate) error {
		got, err := idOf(raw)
		if err != nil {
			return err
		}
		if got != want {
			return fmt.Errorf("peer is %s, expected %s", got, want)
		}
		return nil
	}
}

// Server wraps a storage-side stream; clientID is the ID the relay verified.
func Server(st net.Conn, me *identity.Identity, clientID string) (*tls.Conn, error) {
	cert, err := certificate(me)
	if err != nil {
		return nil, err
	}
	conn := tls.Server(st, &tls.Config{
		MinVersion:            tls.VersionTLS13,
		Certificates:          []tls.Certificate{cert},
		ClientAuth:            tls.RequireAnyClientCert,
		VerifyPeerCertificate: verifyID(clientID),
		NextProtos:            []string{alpn},
	})
	return conn, handshake(conn)
}

// ServerAny wraps a direct connection from a client that is not known yet
// and returns the client ID its key proves.
func ServerAny(st net.Conn, me *identity.Identity) (*tls.Conn, string, error) {
	cert, err := certificate(me)
	if err != nil {
		return nil, "", err
	}
	var client string
	conn := tls.Server(st, &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{cert},
		ClientAuth:   tls.RequireAnyClientCert,
		VerifyPeerCertificate: func(raw [][]byte, _ [][]*x509.Certificate) error {
			id, err := idOf(raw)
			client = id
			return err
		},
		NextProtos: []string{alpn},
	})
	if err := handshake(conn); err != nil {
		return nil, "", err
	}
	return conn, client, nil
}

func idOf(raw [][]byte) (string, error) {
	if len(raw) == 0 {
		return "", errors.New("peer sent no certificate")
	}
	c, err := x509.ParseCertificate(raw[0])
	if err != nil {
		return "", err
	}
	pub, ok := c.PublicKey.(ed25519.PublicKey)
	if !ok {
		return "", errors.New("peer certificate is not an ed25519 identity")
	}
	return identity.IDFromKey(pub), nil
}

// Client wraps a client-side stream to the storage with ID storageID.
func Client(st net.Conn, me *identity.Identity, storageID string) (*tls.Conn, error) {
	cert, err := certificate(me)
	if err != nil {
		return nil, err
	}
	conn := tls.Client(st, &tls.Config{
		MinVersion:            tls.VersionTLS13,
		Certificates:          []tls.Certificate{cert},
		InsecureSkipVerify:    true, // the peer is verified by its ID below
		VerifyPeerCertificate: verifyID(storageID),
		NextProtos:            []string{alpn},
		ServerName:            "storage-tunnel",
	})
	return conn, handshake(conn)
}

func handshake(c *tls.Conn) error {
	_ = c.SetDeadline(time.Now().Add(30 * time.Second))
	if err := c.Handshake(); err != nil {
		c.Close()
		return fmt.Errorf("end-to-end encryption: %w", err)
	}
	_ = c.SetDeadline(time.Time{})
	return nil
}

// Describe names the cipher of an encrypted stream, e.g. "AES-128-GCM".
func Describe(c *tls.Conn) string {
	switch c.ConnectionState().CipherSuite {
	case tls.TLS_AES_128_GCM_SHA256:
		return "AES-128-GCM (hardware AES)"
	case tls.TLS_AES_256_GCM_SHA384:
		return "AES-256-GCM (hardware AES)"
	case tls.TLS_CHACHA20_POLY1305_SHA256:
		return "ChaCha20-Poly1305 (no hardware AES on one side)"
	}
	return tls.CipherSuiteName(c.ConnectionState().CipherSuite)
}
