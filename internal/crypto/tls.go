// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package crypto builds the TLS configurations for agent <-> server links.
package crypto

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/hex"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"storage-tunnel/internal/config"
)

// ALPN identifies the protocol during the TLS handshake.
const ALPN = "storage-tunnel/1"

// GenerateSelfSigned creates an ECDSA P-256 certificate for hosts.
func GenerateSelfSigned(hosts []string, validFor time.Duration) (certPEM, keyPEM []byte, err error) {
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	serial, err := rand.Int(rand.Reader, new(big.Int).Lsh(big.NewInt(1), 128))
	if err != nil {
		return nil, nil, err
	}
	cn := "storage-tunnel"
	if len(hosts) > 0 {
		cn = hosts[0]
	}
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: cn, Organization: []string{"storage-tunnel"}},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(validFor),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	for _, h := range hosts {
		if ip := net.ParseIP(h); ip != nil {
			tmpl.IPAddresses = append(tmpl.IPAddresses, ip)
		} else {
			tmpl.DNSNames = append(tmpl.DNSNames, h)
		}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		return nil, nil, err
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		return nil, nil, err
	}
	certPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM = pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	return certPEM, keyPEM, nil
}

// EnsureServerCert generates a self-signed certificate and key when either
// file is missing (creating folders as needed). It reports whether new
// files were created.
func EnsureServerCert(c config.ServerTLS) (bool, error) {
	_, certErr := os.Stat(c.CertFile)
	_, keyErr := os.Stat(c.KeyFile)
	if certErr == nil && keyErr == nil {
		return false, nil
	}
	// A lone certificate or key is useless without its partner; keep it
	// as .bak instead of overwriting it.
	for _, f := range []string{c.CertFile, c.KeyFile} {
		if _, err := os.Stat(f); err == nil {
			if err := os.Rename(f, f+".bak"); err != nil {
				return false, err
			}
		}
	}
	certPEM, keyPEM, err := GenerateSelfSigned(c.Hosts, 10*365*24*time.Hour)
	if err != nil {
		return false, err
	}
	for _, f := range []string{c.CertFile, c.KeyFile} {
		if err := os.MkdirAll(filepath.Dir(f), 0o750); err != nil {
			return false, err
		}
	}
	if err := writeFileAtomic(c.KeyFile, keyPEM, 0o600); err != nil {
		return false, err
	}
	if err := writeFileAtomic(c.CertFile, certPEM, 0o644); err != nil {
		return false, err
	}
	return true, nil
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, perm); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func ServerTLSConfig(c config.ServerTLS) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(c.CertFile, c.KeyFile)
	if err != nil {
		return nil, fmt.Errorf("load server certificate: %w", err)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		MinVersion:   tls.VersionTLS13,
		NextProtos:   []string{ALPN},
	}, nil
}

// ClientTLSConfig verifies the server through, in order of precedence:
// a public-key pin, a private CA file, or the system trust store. When no
// pin or CA is configured and onFirstPin is set, any certificate is
// accepted once and its pin reported (trust on first use) so the caller can
// save it; later connections then require that pin.
func ClientTLSConfig(c config.ClientTLS, address string, onFirstPin func(pin string)) (*tls.Config, error) {
	if c.PinSHA256 == "" && c.CAFile == "" && !c.InsecureSkipVerify && onFirstPin != nil {
		cfg, err := ClientTLSConfig(c, address, nil)
		if err != nil {
			return nil, err
		}
		cfg.InsecureSkipVerify = true
		cfg.VerifyConnection = func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New("server sent no certificate")
			}
			onFirstPin(Pin(cs.PeerCertificates[0]))
			return nil
		}
		return cfg, nil
	}
	cfg := &tls.Config{
		MinVersion:         tls.VersionTLS13,
		NextProtos:         []string{ALPN},
		ServerName:         c.ServerName,
		InsecureSkipVerify: c.InsecureSkipVerify,
	}
	if cfg.ServerName == "" {
		host, _, err := net.SplitHostPort(address)
		if err != nil {
			host = address
		}
		cfg.ServerName = host
	}
	if c.CAFile != "" {
		pemData, err := os.ReadFile(c.CAFile)
		if err != nil {
			return nil, fmt.Errorf("read ca_file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemData) {
			return nil, fmt.Errorf("ca_file %s: no certificates found", c.CAFile)
		}
		cfg.RootCAs = pool
	}
	if c.PinSHA256 != "" {
		want, err := hex.DecodeString(strings.ReplaceAll(c.PinSHA256, ":", ""))
		if err != nil || len(want) != sha256.Size {
			return nil, errors.New("pin_sha256 must be 64 hex characters")
		}
		// The pin replaces chain verification unless a CA was also given.
		if c.CAFile == "" {
			cfg.InsecureSkipVerify = true
		}
		cfg.VerifyConnection = func(cs tls.ConnectionState) error {
			if len(cs.PeerCertificates) == 0 {
				return errors.New("server sent no certificate")
			}
			got := sha256.Sum256(cs.PeerCertificates[0].RawSubjectPublicKeyInfo)
			if subtle.ConstantTimeCompare(got[:], want) != 1 {
				return fmt.Errorf("server key pin mismatch: got %x", got)
			}
			return nil
		}
	}
	return cfg, nil
}

// Pin returns the hex SHA-256 of a certificate's public key.
func Pin(cert *x509.Certificate) string {
	sum := sha256.Sum256(cert.RawSubjectPublicKeyInfo)
	return hex.EncodeToString(sum[:])
}

// PinFromFile reads a PEM certificate and returns its pin.
func PinFromFile(certFile string) (string, error) {
	data, err := os.ReadFile(certFile)
	if err != nil {
		return "", err
	}
	block, _ := pem.Decode(data)
	if block == nil || block.Type != "CERTIFICATE" {
		return "", fmt.Errorf("%s: no PEM certificate", certFile)
	}
	cert, err := x509.ParseCertificate(block.Bytes)
	if err != nil {
		return "", err
	}
	return Pin(cert), nil
}
