// Organization: Data in Peta
// Author: Arpana Shrivastva

package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestReplicaCheckInterval(t *testing.T) {
	for _, c := range []struct {
		yaml string
		want time.Duration
		ok   bool
	}{
		{"", DefaultReplicaCheck, true},
		{"replica_check_interval: 5s", 5 * time.Second, true},
		{"replica_check_interval: 10s", 10 * time.Second, true},
		{"replica_check_interval: 500ms", 0, false},
		{"replica_check_interval: 1h", 0, false},
	} {
		p := filepath.Join(t.TempDir(), "client.yaml")
		os.WriteFile(p, []byte("server:\n  address: example.com:7443\n"+c.yaml+"\n"), 0o600)
		cfg, err := LoadClient(p)
		if !c.ok {
			if err == nil || !strings.Contains(err.Error(), "replica_check_interval") {
				t.Errorf("%q: expected a replica_check_interval error, got %v", c.yaml, err)
			}
			continue
		}
		if err != nil {
			t.Errorf("%q: %v", c.yaml, err)
		} else if cfg.ReplicaCheck != c.want {
			t.Errorf("%q: interval %s, want %s", c.yaml, cfg.ReplicaCheck, c.want)
		}
	}
}

func TestReplicaShareValidation(t *testing.T) {
	const rid = "STAB-CDEF-GHIJ-KLMN-OPQR-K7Q2-XW3D-PL4M-N2B5"
	dir := t.TempDir()
	for _, c := range []struct {
		name   string
		shares []Share
		bad    string
	}{
		{"replica folder", []Share{{Name: "copy", Path: dir, ReplicaOf: rid}}, ""},
		{"malformed replica_of", []Share{{Name: "copy", Path: dir, ReplicaOf: "nope"}}, "replica"},
		{"replica folder with clients", []Share{{Name: "copy", Path: dir, ReplicaOf: rid, Clients: []Grant{{ID: "STAB-CDEF-GHIJ-KLMN-OPQR"}}}}, "client"},
		{"same replica ID twice", []Share{{Name: "a", Path: dir, ReplicaID: rid}, {Name: "b", Path: t.TempDir(), ReplicaID: rid}}, "replica"},
		{"malformed replica_allow", []Share{{Name: "a", Path: dir, ReplicaID: rid, ReplicaAllow: []string{"x"}}}, "replica_allow"},
	} {
		cfg := &Storage{Server: Upstream{Address: "example.com:7443"}, Shares: c.shares}
		cfg.SetDefaults()
		err := cfg.Validate()
		if c.bad == "" && err != nil {
			t.Errorf("%s: %v", c.name, err)
		}
		if c.bad != "" && (err == nil || !strings.Contains(err.Error(), c.bad)) {
			t.Errorf("%s: want an error about %q, got %v", c.name, c.bad, err)
		}
	}
}
