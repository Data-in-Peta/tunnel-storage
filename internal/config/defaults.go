// Organization: Data in Peta
// Author: Arpana Shrivastva

package config

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strconv"
)

const serverTemplate = `# storage-tunnel server configuration (created automatically).
# Quick setup instead of editing: server init -public <this-server's-public-ip>

# Shown to users in setup hints; set it to this server's public IP or name.
public_address: ""
listen: ":%[1]s"
transport: tls            # tls | none (none = agent links not encrypted)
handshake_timeout: 10s

# Missing certificate/key files (and their folders) are created
# automatically as a self-signed pair.
tls:
  cert_file: %[2]s
  key_file: %[3]s
  hosts: []               # default: the host of public_address

# Optional: only these storage/client IDs may connect (empty = any ID;
# storages still decide which clients see their folders). Reloaded live.
allow: []

# Live directory of connected machines for "server status" (loopback only;
# "off" disables it).
admin_listen: "127.0.0.1:7480"

%[4]s`

const storageTemplate = `# storage-tunnel storage configuration (created automatically).
# Quick setup instead of editing:
#   storage share <folder> -client <client-ID> -server <server-ip>
name: %[1]s
key_file: %[2]s   # this machine's identity (its ID); created automatically

server:
  address: ""             # server IP or name, e.g. 203.0.113.10
  transport: tls
  tls:
    pin_sha256: ""        # learned on first connect
  connections: 8          # parallel connections to the server (1..32)

# End-to-end encryption between this storage and its clients (TLS 1.3,
# hardware AES when both CPUs support it). Clients follow this setting.
encrypt: false

# Compression of data that shrinks, when a client asks for it (its
# transfer.compression setting): on | off
compression: on

# Folders to share. Each gets a unique replica_id automatically; storages
# started with "storage replicate <folder> -replica-id <ID>" keep copies.
# Example:
#   - name: raw
#     path: /var/lib/raw
#     clients:
#       - id: ABCD-EFGH-IJKL-MNOP-QRST
#         drive: Raw Data
#   - name: raw-copy                   # a replica of another storage's folder
#     path: /var/lib/raw-copy
#     replica_of: ABCD-EFGH-IJKL-MNOP-QRST-UVWX-YZ23-4567-ABCD
shares: []

%[3]s`

const clientTemplate = `# storage-tunnel client configuration (created automatically).
# Quick setup instead of editing: client init -server <server-ip>
name: %[1]s
key_file: %[2]s   # this PC's identity (its ID); created automatically
data_dir: %[3]s   # changes queued while a storage is offline

server:
  address: ""             # server IP or name, e.g. 203.0.113.10
  transport: tls
  tls:
    pin_sha256: ""        # learned on first connect
  connections: 8          # parallel connections to the server (1..32)

auto_accept: true         # add storages/shares that grant this PC automatically

transfer:
  workers: 8              # parallel transfer threads per storage (1..64)
  chunk_size: 1048576     # largest request size in bytes

storages: []              # filled in automatically

# How often to ask the server which replicas of the storages' folders are
# healthy; written files and folders are also sent to those (1s..10m).
replica_check_interval: 10s

%[4]s`

func logTemplate() string {
	return fmt.Sprintf(`log:
  level: info             # console / service journal: debug | info | warn | error
  format: text            # text | json
  # Warnings and errors also go to daily files <dir>/<role>_YYYYMMDD.log.
  dir: %s
  file_level: warn
  keep_days: 30
`, yamlString(DefaultLogDir()))
}

// yamlString quotes s so Windows paths and odd host names stay literal.
func yamlString(s string) string { return strconv.Quote(s) }

// ensure writes content to path unless the file exists. It reports
// whether the file was created.
func ensure(path, content string) (bool, error) {
	if _, err := os.Stat(path); err == nil {
		return false, nil
	} else if !errors.Is(err, fs.ErrNotExist) {
		return false, err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return false, err
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if errors.Is(err, fs.ErrExist) {
		return false, nil // created concurrently
	}
	if err != nil {
		return false, err
	}
	if _, err := f.WriteString(content); err != nil {
		f.Close()
		os.Remove(path)
		return false, err
	}
	return true, f.Close()
}

// EnsureServer creates a default server config at path if it is missing.
func EnsureServer(path string) (bool, error) {
	dir := filepath.Dir(path)
	return ensure(path, fmt.Sprintf(serverTemplate, DefaultPort,
		yamlString(filepath.Join(dir, "server.crt")), yamlString(filepath.Join(dir, "server.key")), logTemplate()))
}

// EnsureStorage creates a default storage config at path if it is missing.
func EnsureStorage(path string) (bool, error) {
	return ensure(path, fmt.Sprintf(storageTemplate, yamlString(hostname()),
		yamlString(filepath.Join(filepath.Dir(path), "storage.key")), logTemplate()))
}

// EnsureClient creates a default client config at path if it is missing.
func EnsureClient(path string) (bool, error) {
	return ensure(path, fmt.Sprintf(clientTemplate, yamlString(hostname()),
		yamlString(filepath.Join(filepath.Dir(path), "client.key")), yamlString(DefaultQueueDir()), logTemplate()))
}

// DefaultLog is the logging setup used before a config can be read.
func DefaultLog() Log {
	var l Log
	l.setDefaults()
	return l
}
