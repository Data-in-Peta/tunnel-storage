// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package config defines and loads the YAML configuration for the three
// binaries: server (public relay), storage and client.
package config

import (
	"bytes"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"

	"gopkg.in/yaml.v3"

	"storage-tunnel/internal/identity"
)

// Transport selects how a single link (agent <-> server) is carried.
type Transport string

const (
	TransportTLS  Transport = "tls"
	TransportNone Transport = "none"
)

// DefaultPort is used when an address is given without a port.
const DefaultPort = "7443"

type Log struct {
	Level  string `yaml:"level"`  // console/journal: debug | info | warn | error
	Format string `yaml:"format"` // text | json
	// Dir receives daily files <role>_YYYYMMDD.log ("-" disables them).
	Dir       string `yaml:"dir,omitempty"`
	FileLevel string `yaml:"file_level,omitempty"` // level for Dir files (default warn)
	KeepDays  int    `yaml:"keep_days,omitempty"`  // days of files to keep (default 30)
	File      string `yaml:"file,omitempty"`       // optional extra file at Level, never rotated
}

// DefaultQueueDir holds changes queued for offline storages:
// /var/lib/storage-tunnel/queues on Linux, %TEMP%\storage-tunnel on Windows.
func DefaultQueueDir() string {
	if runtime.GOOS == "windows" {
		return filepath.Join(os.TempDir(), "storage-tunnel")
	}
	return "/var/lib/storage-tunnel/queues"
}

// UserQueueDir is the fallback when DefaultQueueDir is not writable
// (an agent running without administrator rights).
func UserQueueDir() string {
	home, err := os.UserHomeDir()
	if err != nil {
		return filepath.Join(os.TempDir(), "storage-tunnel-queues")
	}
	return filepath.Join(home, ".local", "share", "storage-tunnel", "queues")
}

// DefaultLogDir is /var/log/storage-tunnel on Linux and
// %ProgramData%\storage-tunnel\logs on Windows.
func DefaultLogDir() string {
	if runtime.GOOS == "windows" {
		base := os.Getenv("ProgramData")
		if base == "" {
			base = `C:\ProgramData`
		}
		return filepath.Join(base, "storage-tunnel", "logs")
	}
	return "/var/log/storage-tunnel"
}

// ServerTLS is the certificate the public server presents.
type ServerTLS struct {
	CertFile string `yaml:"cert_file"`
	KeyFile  string `yaml:"key_file"`
	// AutoSelfSigned is kept for older configs; missing certificate files
	// are now always generated.
	AutoSelfSigned bool `yaml:"auto_self_signed,omitempty"`
	// Hosts are the DNS names / IPs put into a generated certificate.
	Hosts []string `yaml:"hosts"`
}

// ClientTLS controls how an agent verifies the public server.
type ClientTLS struct {
	CAFile     string `yaml:"ca_file"`
	ServerName string `yaml:"server_name"`
	// PinSHA256 is the hex SHA-256 of the server certificate's public key.
	// It is learned on first connect when empty (trust on first use).
	PinSHA256          string `yaml:"pin_sha256"`
	InsecureSkipVerify bool   `yaml:"insecure_skip_verify"`
}

type Server struct {
	// PublicAddress is the host:port agents dial (informational).
	PublicAddress  string        `yaml:"public_address"`
	Listen         string        `yaml:"listen"`
	Transport      Transport     `yaml:"transport"`
	TLS            ServerTLS     `yaml:"tls"`
	HandshakeLimit time.Duration `yaml:"handshake_timeout"`
	// Allow restricts which agent IDs may use this server; empty allows any
	// agent that proves its ID. Storages still decide who sees their shares.
	Allow []string `yaml:"allow"`
	// AdminListen serves the live directory of agents (health,
	// configuration, replicas) to "server status". Keep it on a loopback
	// address; "off" disables it.
	AdminListen string `yaml:"admin_listen"`
	// Alerts notify about problems: agents offline or silent, folders
	// waiting for their disk, full disks, replicas down, clock differences.
	Alerts Alerts `yaml:"alerts"`
	// UpdatesDir holds the release that agents update themselves to
	// ("server publish <release folder>" fills it).
	UpdatesDir string `yaml:"updates_dir"`
	// Standby marks a backup relay: agents use it only while the main
	// server is down and then go back, so leaving is not reported as
	// being offline.
	Standby bool `yaml:"standby,omitempty"`
	Log     Log  `yaml:"log"`
}

const (
	DefaultAdminListen = "127.0.0.1:7480"
	DefaultUpdatesDir  = "/var/lib/storage-tunnel/updates"
)

// Alerts configures problem notifications. Without webhook and command
// they are off.
type Alerts struct {
	// Webhook receives a JSON POST per alert (Slack, Teams and Discord
	// incoming webhooks show its text).
	Webhook string `yaml:"webhook,omitempty"`
	// Command is run per alert, with the details in ST_ALERT_* variables.
	Command []string `yaml:"command,omitempty"`
	// Delay is how long a problem must last before it is sent (default
	// 1m), so short reconnects stay quiet.
	Delay time.Duration `yaml:"delay,omitempty"`
	// Repeat re-sends problems still open after this long (0 = never).
	Repeat time.Duration `yaml:"repeat,omitempty"`
	// Ignore skips problems by role ("client", "storage", "folder") or
	// kind ("offline", "silent", "clock").
	Ignore []string `yaml:"ignore,omitempty"`
}

// Enabled reports whether alerts go anywhere.
func (a Alerts) Enabled() bool { return a.Webhook != "" || len(a.Command) > 0 }

const DefaultAlertDelay = time.Minute

// Upstream is the agent-side description of how to reach the public server.
type Upstream struct {
	Address string `yaml:"address"`
	// Backups are relays used while Address is unreachable. They must use
	// the same certificate as the main server (copy its cert and key
	// files), so the pinned fingerprint fits all of them.
	Backups      []string      `yaml:"backups,omitempty"`
	Transport    Transport     `yaml:"transport"`
	TLS          ClientTLS     `yaml:"tls"`
	DialTimeout  time.Duration `yaml:"dial_timeout"`
	Heartbeat    time.Duration `yaml:"heartbeat"`
	MaxReconnect time.Duration `yaml:"max_reconnect_delay"`
	// Connections is the number of parallel TCP connections to the server.
	// File data is spread over them, which keeps transfers fast on links
	// where a single connection is slowed down by packet loss.
	Connections int `yaml:"connections"`
}

const (
	DefaultConnections = 8
	MaxConnections     = 32
)

// Grant gives one client access to a share.
type Grant struct {
	ID       string `yaml:"id"`
	ReadOnly bool   `yaml:"read_only"`
	// Drive is the partition name the client shows for this share
	// (default: the share name).
	Drive string `yaml:"drive,omitempty"`
}

// Share is a folder on the storage machine and the clients that may use it.
type Share struct {
	Name     string `yaml:"name"`
	Path     string `yaml:"path"`
	ReadOnly bool   `yaml:"read_only"` // for every client
	// QuotaBytes caps the size reported to clients (0 = real disk size).
	QuotaBytes uint64  `yaml:"quota_bytes"`
	Clients    []Grant `yaml:"clients"`
	// ReplicaID is this folder's unique replica ID, created automatically.
	// Storages started with it ("storage replicate") receive copies of
	// every file and folder clients create or write here. Keep it secret
	// like a password: it never leaves the storage machines.
	ReplicaID string `yaml:"replica_id,omitempty"`
	// ReplicaAllow optionally limits which storage IDs may keep copies,
	// even if they know the replica ID (empty = any that knows it).
	ReplicaAllow []string `yaml:"replica_allow,omitempty"`
	// ReplicaOf makes this folder a copy of another storage's folder: it
	// receives what clients create or write there and refuses deletes,
	// renames and reads. Such folders have no clients of their own.
	ReplicaOf string `yaml:"replica_of,omitempty"`
	// Filesystem is the disk the folder was shared from, recorded by
	// "storage share"/"replicate" (e.g. "ext4 UUID=… on /var/lib/raw").
	// While another filesystem is mounted there (the disk is missing after
	// a reboot) the folder is neither created nor served, so nothing is
	// written to the wrong disk. Empty = any disk.
	Filesystem string `yaml:"filesystem,omitempty"`
}

// IsReplica reports whether the folder is a copy of another storage's folder.
func (s *Share) IsReplica() bool { return s.ReplicaOf != "" }

// Grant returns the client's grant on the share, or nil.
func (s *Share) Grant(clientID string) *Grant {
	for i := range s.Clients {
		if s.Clients[i].ID == clientID {
			return &s.Clients[i]
		}
	}
	return nil
}

type Storage struct {
	Name    string   `yaml:"name"`
	KeyFile string   `yaml:"key_file"`
	Server  Upstream `yaml:"server"`
	// Encrypt makes every client stream end-to-end encrypted (TLS 1.3 between
	// client and storage, with hardware AES when both CPUs support it).
	Encrypt bool    `yaml:"encrypt"`
	Shares  []Share `yaml:"shares"`
	// Direct lets clients on the same network connect straight to this
	// storage instead of through the relay.
	Direct Direct `yaml:"direct"`
	// Updates is "notify" (default: log when the server offers a newer
	// release), "auto" (install it and restart) or "off".
	Updates string `yaml:"updates,omitempty"`
	// Compression is "on" (default: clients may compress data that
	// shrinks, see the client's transfer.compression) or "off".
	Compression string `yaml:"compression,omitempty"`
	Log         Log    `yaml:"log"`
}

// CompressionEnabled reports whether clients may compress transfers.
func (c *Storage) CompressionEnabled() bool { return c.Compression != "off" }

// Direct configures a storage's direct (LAN) connections.
type Direct struct {
	// Listen is the TCP address for direct client connections
	// (default ":7444"; "off" disables them).
	Listen string `yaml:"listen"`
	// Addresses are announced to clients instead of this machine's own
	// interface addresses, e.g. a NAT port forward ("host:port").
	Addresses []string `yaml:"addresses,omitempty"`
}

// Enabled reports whether direct connections are accepted.
func (d Direct) Enabled() bool { return d.Listen != "off" }

// EnsureReplicaIDs gives every shared folder without one a new replica ID
// owned by the storage with ID owner. It reports whether any was added.
func (c *Storage) EnsureReplicaIDs(owner string) bool {
	changed := false
	for i := range c.Shares {
		sh := &c.Shares[i]
		if !sh.IsReplica() && (sh.ReplicaID == "" || identity.ReplicaOwner(sh.ReplicaID) != owner) {
			sh.ReplicaID = identity.NewReplicaID(owner)
			changed = true
		}
	}
	return changed
}

func (c *Storage) Share(name string) *Share {
	for i := range c.Shares {
		if c.Shares[i].Name == name {
			return &c.Shares[i]
		}
	}
	return nil
}

// ClientIDs lists every client that has access to at least one share.
func (c *Storage) ClientIDs() []string {
	seen := map[string]bool{}
	var out []string
	for _, s := range c.Shares {
		for _, g := range s.Clients {
			if !seen[g.ID] {
				seen[g.ID] = true
				out = append(out, g.ID)
			}
		}
	}
	return out
}

type Mount struct {
	Share string `yaml:"share"`
	// Target is a drive letter on Windows ("X:") or a directory on Linux.
	Target     string `yaml:"target"`
	VolumeName string `yaml:"volume_name"`
	ReadOnly   bool   `yaml:"read_only"`
	// ReplicaTag is the public address of the folder's replicas, as
	// reported by its storage.
	ReplicaTag string `yaml:"replica_tag,omitempty"`
	// Disabled keeps the share known but not mounted.
	Disabled bool `yaml:"disabled,omitempty"`
}

// ClientStorage is one storage machine used by a client. Entries are added
// automatically when a storage shares with this client; targets can be
// edited.
type ClientStorage struct {
	ID     string  `yaml:"id"`
	Name   string  `yaml:"name"`
	Mounts []Mount `yaml:"mounts"`
}

// Transfer tunes parallel file transfer between client and storage.
type Transfer struct {
	// Workers is the number of parallel transfer threads per storage.
	Workers int `yaml:"workers"`
	// ChunkSize is the bytes moved per request; large files are split into
	// chunks that the workers send concurrently.
	ChunkSize int `yaml:"chunk_size"`
	// Compression is "auto" (default: compress large requests and replies
	// that shrink, through the relay only), "on" (also on direct LAN
	// connections) or "off".
	Compression string `yaml:"compression,omitempty"`
}

const (
	DefaultWorkers   = 8
	DefaultChunkSize = 1 << 20
	MaxWorkers       = 64
	MaxChunkSize     = 1 << 20
	MinChunkSize     = 4 << 10
)

func (t *Transfer) SetDefaults() {
	if t.Workers == 0 {
		t.Workers = DefaultWorkers
	}
	if t.ChunkSize == 0 {
		t.ChunkSize = DefaultChunkSize
	}
	if t.Compression == "" {
		t.Compression = "auto"
	}
}

func (t *Transfer) Validate() error {
	var errs []error
	if t.Workers < 1 || t.Workers > MaxWorkers {
		errs = append(errs, fmt.Errorf("transfer.workers %d: must be 1..%d", t.Workers, MaxWorkers))
	}
	if t.ChunkSize < MinChunkSize || t.ChunkSize > MaxChunkSize {
		errs = append(errs, fmt.Errorf("transfer.chunk_size %d: must be %d..%d", t.ChunkSize, MinChunkSize, MaxChunkSize))
	}
	switch t.Compression {
	case "", "auto", "on", "off":
	default:
		errs = append(errs, fmt.Errorf("transfer.compression %q: must be auto, on or off", t.Compression))
	}
	return errors.Join(errs...)
}

type Client struct {
	Name    string   `yaml:"name"`
	KeyFile string   `yaml:"key_file"`
	DataDir string   `yaml:"data_dir"` // queued changes for offline storages (store-and-forward)
	Server  Upstream `yaml:"server"`
	// AutoAccept adds storages automatically when they share with this
	// client (default true).
	AutoAccept *bool           `yaml:"auto_accept,omitempty"`
	Transfer   Transfer        `yaml:"transfer"`
	Storages   []ClientStorage `yaml:"storages"`
	// ReplicaCheck is how often the client asks the server which replicas
	// of its storages' folders are healthy (default 10s).
	ReplicaCheck time.Duration `yaml:"replica_check_interval"`
	// Direct is "on" (default) to connect straight to storages on the same
	// network when they allow it, or "off" to always use the relay.
	Direct string `yaml:"direct,omitempty"`
	// Updates is "notify" (default), "auto" or "off"; see Storage.Updates.
	Updates string `yaml:"updates,omitempty"`
	Log     Log    `yaml:"log"`
}

// ValidUpdates checks an updates setting.
func ValidUpdates(v string) error {
	switch v {
	case "", "notify", "auto", "off":
		return nil
	}
	return fmt.Errorf("updates %q: must be notify, auto or off", v)
}

// UpdatesMode returns the setting with its default.
func UpdatesMode(v string) string {
	if v == "" {
		return "notify"
	}
	return v
}

// DirectEnabled reports whether direct storage connections are tried.
func (c *Client) DirectEnabled() bool { return c.Direct != "off" }

const (
	DefaultReplicaCheck = 10 * time.Second
	MinReplicaCheck     = time.Second
	MaxReplicaCheck     = 10 * time.Minute
)

func (c *Client) AutoAcceptEnabled() bool { return c.AutoAccept == nil || *c.AutoAccept }

// Storage finds a storage by ID or by name.
func (c *Client) Storage(idOrName string) *ClientStorage {
	norm, _ := identity.NormalizeID(idOrName)
	for i := range c.Storages {
		s := &c.Storages[i]
		if s.ID == norm || strings.EqualFold(s.Name, idOrName) {
			return s
		}
	}
	return nil
}

// DefaultDir is where configs, keys and data live: ProgramData on Windows,
// /etc for root on Linux, otherwise the user's config directory.
func DefaultDir() string {
	if runtime.GOOS == "windows" {
		base := os.Getenv("ProgramData")
		if base == "" {
			base = `C:\ProgramData`
		}
		return filepath.Join(base, "storage-tunnel")
	}
	if os.Geteuid() == 0 {
		return "/etc/storage-tunnel"
	}
	if dir, err := os.UserConfigDir(); err == nil {
		return filepath.Join(dir, "storage-tunnel")
	}
	return "/etc/storage-tunnel"
}

// DefaultPath returns the conventional config location for a role.
func DefaultPath(role string) string {
	return filepath.Join(DefaultDir(), role+".yaml")
}

// WithPort adds the default port to a bare host or IP.
func WithPort(addr string) string {
	if addr == "" {
		return ""
	}
	if _, _, err := net.SplitHostPort(addr); err == nil {
		return addr
	}
	return net.JoinHostPort(strings.Trim(addr, "[]"), DefaultPort)
}

// Save writes c as YAML, creating the directory. The file is readable by
// the owner only.
func Save(path string, c any) error {
	data, err := yaml.Marshal(c)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o750); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, data, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}

func load(path string, out any) error {
	data, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true)
	if err := dec.Decode(out); err != nil {
		return fmt.Errorf("parse %s: %w", path, err)
	}
	return nil
}

// LoadServer reads, fills defaults and validates. The Read* variants skip
// validation, for commands that edit a config step by step.
func LoadServer(path string) (*Server, error) {
	c, err := ReadServer(path)
	if err != nil {
		return nil, err
	}
	return c, c.Validate()
}

func ReadServer(path string) (*Server, error) {
	c := &Server{}
	if err := load(path, c); err != nil {
		return nil, err
	}
	c.DefaultPaths(path)
	c.SetDefaults()
	return c, nil
}

// DefaultPaths places the certificate and key next to the config file at
// configPath unless set explicitly, and names the certificate after the
// public address.
func (c *Server) DefaultPaths(configPath string) {
	dir := filepath.Dir(configPath)
	if c.TLS.CertFile == "" {
		c.TLS.CertFile = filepath.Join(dir, "server.crt")
	}
	if c.TLS.KeyFile == "" {
		c.TLS.KeyFile = filepath.Join(dir, "server.key")
	}
	if len(c.TLS.Hosts) == 0 && c.PublicAddress != "" {
		host := c.PublicAddress
		if h, _, err := net.SplitHostPort(host); err == nil {
			host = h
		}
		c.TLS.Hosts = []string{host}
	}
}

func LoadStorage(path string) (*Storage, error) {
	c, err := ReadStorage(path)
	if err != nil {
		return nil, err
	}
	return c, c.Validate()
}

func ReadStorage(path string) (*Storage, error) {
	c := &Storage{}
	if err := load(path, c); err != nil {
		return nil, err
	}
	c.DefaultPaths(path)
	c.SetDefaults()
	return c, nil
}

// DefaultPaths places the key next to the config file at configPath unless
// set explicitly.
func (c *Storage) DefaultPaths(configPath string) {
	if c.KeyFile == "" {
		c.KeyFile = filepath.Join(filepath.Dir(configPath), "storage.key")
	}
}

func LoadClient(path string) (*Client, error) {
	c, err := ReadClient(path)
	if err != nil {
		return nil, err
	}
	return c, c.Validate()
}

func ReadClient(path string) (*Client, error) {
	c := &Client{}
	if err := load(path, c); err != nil {
		return nil, err
	}
	c.DefaultPaths(path)
	c.SetDefaults()
	return c, nil
}

// DefaultPaths places the key and the outbox next to the config file at
// configPath unless set explicitly.
func (c *Client) DefaultPaths(configPath string) {
	dir := filepath.Dir(configPath)
	if c.KeyFile == "" {
		c.KeyFile = filepath.Join(dir, "client.key")
	}
	if c.DataDir == "" {
		c.DataDir = DefaultQueueDir()
	}
}

func (l *Log) setDefaults() {
	if l.Level == "" {
		l.Level = "info"
	}
	if l.Format == "" {
		l.Format = "text"
	}
	if l.Dir == "" {
		l.Dir = DefaultLogDir()
	}
	if l.FileLevel == "" {
		l.FileLevel = "warn"
	}
	if l.KeepDays == 0 {
		l.KeepDays = 30
	}
}

func (c *Server) SetDefaults() {
	if c.Listen == "" {
		c.Listen = ":" + DefaultPort
	}
	if c.Transport == "" {
		c.Transport = TransportTLS
	}
	if c.HandshakeLimit == 0 {
		c.HandshakeLimit = 10 * time.Second
	}
	if c.AdminListen == "" {
		c.AdminListen = DefaultAdminListen
	}
	c.Log.setDefaults()
	if c.Alerts.Delay == 0 {
		c.Alerts.Delay = DefaultAlertDelay
	}
	if c.UpdatesDir == "" {
		c.UpdatesDir = DefaultUpdatesDir
	}
}

func (u *Upstream) SetDefaults() {
	u.Address = WithPort(u.Address)
	for i, b := range u.Backups {
		u.Backups[i] = WithPort(strings.TrimSpace(b))
	}
	if u.Transport == "" {
		u.Transport = TransportTLS
	}
	if u.DialTimeout == 0 {
		u.DialTimeout = 10 * time.Second
	}
	if u.Heartbeat == 0 {
		u.Heartbeat = 10 * time.Second
	}
	if u.MaxReconnect == 0 {
		u.MaxReconnect = 15 * time.Second
	}
	if u.Connections == 0 {
		u.Connections = DefaultConnections
	}
}

func hostname() string {
	h, _ := os.Hostname()
	return h
}

func (c *Storage) SetDefaults() {
	if c.Name == "" {
		c.Name = hostname()
	}
	if c.KeyFile == "" {
		c.KeyFile = filepath.Join(DefaultDir(), "storage.key")
	}
	if c.Direct.Listen == "" {
		c.Direct.Listen = ":" + DefaultDirectPort
	}
	c.Server.SetDefaults()
	c.Log.setDefaults()
}

// DefaultDirectPort is where storages accept direct client connections.
const DefaultDirectPort = "7444"

func (c *Client) SetDefaults() {
	if c.Name == "" {
		c.Name = hostname()
	}
	if c.KeyFile == "" {
		c.KeyFile = filepath.Join(DefaultDir(), "client.key")
	}
	if c.DataDir == "" {
		c.DataDir = DefaultQueueDir()
	}
	c.Server.SetDefaults()
	c.Transfer.SetDefaults()
	c.Log.setDefaults()
	if c.ReplicaCheck == 0 {
		c.ReplicaCheck = DefaultReplicaCheck
	}
	for i := range c.Storages {
		for j := range c.Storages[i].Mounts {
			m := &c.Storages[i].Mounts[j]
			if m.VolumeName == "" {
				m.VolumeName = m.Share
			}
		}
	}
}

func validTransport(t Transport) error {
	switch t {
	case TransportTLS, TransportNone:
		return nil
	}
	return fmt.Errorf("transport %q: must be %q or %q", t, TransportTLS, TransportNone)
}

func (l *Log) validate() error {
	switch strings.ToLower(l.Level) {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("log.level %q: must be debug, info, warn or error", l.Level)
	}
	switch l.Format {
	case "text", "json":
	default:
		return fmt.Errorf("log.format %q: must be text or json", l.Format)
	}
	switch strings.ToLower(l.FileLevel) {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("log.file_level %q: must be debug, info, warn or error", l.FileLevel)
	}
	if l.KeepDays < 1 || l.KeepDays > 3650 {
		return fmt.Errorf("log.keep_days %d: must be 1..3650", l.KeepDays)
	}
	return nil
}

// ValidDriveName accepts names usable as a Windows volume label and as a
// folder name on Linux.
func ValidDriveName(name string) error {
	if strings.TrimSpace(name) == "" || len([]rune(name)) > 32 {
		return fmt.Errorf("drive name %q must be 1 to 32 characters", name)
	}
	if name != strings.TrimSpace(name) || name == "." || name == ".." {
		return fmt.Errorf("drive name %q is not allowed", name)
	}
	for _, r := range name {
		if r < 32 || strings.ContainsRune(`/\:*?"<>|,`, r) {
			return fmt.Errorf("drive name %q may not contain %q", name, r)
		}
	}
	return nil
}

func validID(field, id string) error {
	norm, err := identity.NormalizeID(id)
	if err != nil {
		return fmt.Errorf("%s: %w", field, err)
	}
	if norm != id {
		return fmt.Errorf("%s: write the ID as %s", field, norm)
	}
	return nil
}

func validReplicaID(field, id string) error {
	norm, err := identity.NormalizeReplicaID(id)
	if err != nil {
		return fmt.Errorf("%s: %w", field, err)
	}
	if norm != id {
		return fmt.Errorf("%s: write the replica ID as %s", field, norm)
	}
	return nil
}

func (c *Server) Validate() error {
	var errs []error
	if a := c.Alerts; a.Webhook != "" && !strings.HasPrefix(a.Webhook, "https://") && !strings.HasPrefix(a.Webhook, "http://") {
		errs = append(errs, fmt.Errorf("alerts.webhook %q: must be an http(s) URL", a.Webhook))
	}
	if c.Alerts.Delay < 0 || c.Alerts.Repeat < 0 {
		errs = append(errs, errors.New("alerts.delay and alerts.repeat must not be negative"))
	}
	if err := validTransport(c.Transport); err != nil {
		errs = append(errs, err)
	}
	if c.Transport == TransportTLS && (c.TLS.CertFile == "" || c.TLS.KeyFile == "") {
		errs = append(errs, errors.New("tls.cert_file and tls.key_file are required for transport tls"))
	}
	for i, id := range c.Allow {
		if err := validID(fmt.Sprintf("allow[%d]", i), id); err != nil {
			errs = append(errs, err)
		}
	}
	if err := c.Log.validate(); err != nil {
		errs = append(errs, err)
	}
	if c.AdminListen != "off" {
		if _, _, err := net.SplitHostPort(c.AdminListen); err != nil {
			errs = append(errs, fmt.Errorf("admin_listen %q: %w (use host:port or off)", c.AdminListen, err))
		}
	}
	return errors.Join(errs...)
}

func (u *Upstream) validate() error {
	var errs []error
	if u.Address == "" {
		errs = append(errs, errors.New("server.address is required"))
	}
	if err := validTransport(u.Transport); err != nil {
		errs = append(errs, fmt.Errorf("server.%w", err))
	}
	if u.TLS.PinSHA256 != "" && len(strings.ReplaceAll(u.TLS.PinSHA256, ":", "")) != 64 {
		errs = append(errs, errors.New("server.tls.pin_sha256 must be 64 hex characters"))
	}
	if u.Connections < 1 || u.Connections > MaxConnections {
		errs = append(errs, fmt.Errorf("server.connections %d: must be 1..%d", u.Connections, MaxConnections))
	}
	seen := map[string]bool{u.Address: true}
	for i, b := range u.Backups {
		if b == "" || seen[b] {
			errs = append(errs, fmt.Errorf("server.backups[%d] %q: empty or listed twice", i, b))
		}
		seen[b] = true
	}
	return errors.Join(errs...)
}

// SplitList splits a comma or space separated list of server addresses and
// adds the default port.
func SplitList(s string) []string {
	var out []string
	for _, f := range strings.FieldsFunc(s, func(r rune) bool { return r == ',' || r == ' ' || r == ';' }) {
		out = append(out, WithPort(f))
	}
	return out
}

// Addresses lists the main server first, then the backups.
func (u *Upstream) Addresses() []string {
	return append([]string{u.Address}, u.Backups...)
}

// ValidShareName keeps names usable as folder and volume names everywhere.
func ValidShareName(n string) error {
	if n == "" || n == "." || n == ".." || strings.ContainsAny(n, `/\:*?"<>|`) {
		return fmt.Errorf("share name %q: must not be empty or contain / \\ : * ? \" < > |", n)
	}
	return nil
}

func (c *Storage) Validate() error {
	errs := []error{c.Server.validate(), c.Log.validate()}
	if err := ValidUpdates(c.Updates); err != nil {
		errs = append(errs, err)
	}
	if c.Compression != "" && c.Compression != "on" && c.Compression != "off" {
		errs = append(errs, fmt.Errorf("compression %q: must be on or off", c.Compression))
	}
	if c.Direct.Enabled() {
		if _, _, err := net.SplitHostPort(c.Direct.Listen); err != nil {
			errs = append(errs, fmt.Errorf("direct.listen %q: %v (use \":7444\" or \"off\")", c.Direct.Listen, err))
		}
	}
	for i, a := range c.Direct.Addresses {
		if h, p, err := net.SplitHostPort(a); err != nil || h == "" || p == "" {
			errs = append(errs, fmt.Errorf("direct.addresses[%d] %q: must be host:port", i, a))
		}
	}
	seen, replicas := map[string]bool{}, map[string]bool{}
	for i, s := range c.Shares {
		if err := ValidShareName(s.Name); err != nil {
			errs = append(errs, fmt.Errorf("shares[%d]: %w", i, err))
		}
		if seen[s.Name] {
			errs = append(errs, fmt.Errorf("shares[%d]: duplicate name %q", i, s.Name))
		}
		seen[s.Name] = true
		if s.Path == "" || !filepath.IsAbs(s.Path) {
			errs = append(errs, fmt.Errorf("shares[%d]: path %q must be absolute", i, s.Path))
		}
		if s.ReplicaID != "" {
			if err := validReplicaID(fmt.Sprintf("shares[%d].replica_id", i), s.ReplicaID); err != nil {
				errs = append(errs, err)
			}
			if replicas[s.ReplicaID] {
				errs = append(errs, fmt.Errorf("shares[%d]: replica_id %s used twice", i, s.ReplicaID))
			}
			replicas[s.ReplicaID] = true
		}
		if s.IsReplica() {
			if err := validReplicaID(fmt.Sprintf("shares[%d].replica_of", i), s.ReplicaOf); err != nil {
				errs = append(errs, err)
			}
			if replicas[s.ReplicaOf] {
				errs = append(errs, fmt.Errorf("shares[%d]: replica_of %s used twice", i, s.ReplicaOf))
			}
			replicas[s.ReplicaOf] = true
			if len(s.Clients) > 0 || s.ReplicaID != "" {
				errs = append(errs, fmt.Errorf("shares[%d]: a replica folder (replica_of) takes no clients and no replica_id; clients of the original folder write to it", i))
			}
		}
		for j, id := range s.ReplicaAllow {
			if err := validID(fmt.Sprintf("shares[%d].replica_allow[%d]", i, j), id); err != nil {
				errs = append(errs, err)
			}
		}
		clients := map[string]bool{}
		for j, g := range s.Clients {
			if err := validID(fmt.Sprintf("shares[%d].clients[%d].id", i, j), g.ID); err != nil {
				errs = append(errs, err)
			}
			if clients[g.ID] {
				errs = append(errs, fmt.Errorf("shares[%d]: client %s listed twice", i, g.ID))
			}
			if g.Drive != "" {
				if err := ValidDriveName(g.Drive); err != nil {
					errs = append(errs, fmt.Errorf("shares[%d].clients[%d]: %w", i, j, err))
				}
			}
			clients[g.ID] = true
		}
	}
	return errors.Join(errs...)
}

func (c *Client) Validate() error {
	errs := []error{c.Server.validate(), c.Transfer.Validate(), c.Log.validate()}
	if err := ValidUpdates(c.Updates); err != nil {
		errs = append(errs, err)
	}
	if c.Direct != "" && c.Direct != "on" && c.Direct != "off" {
		errs = append(errs, fmt.Errorf("direct %q: must be on or off", c.Direct))
	}
	if c.ReplicaCheck < MinReplicaCheck || c.ReplicaCheck > MaxReplicaCheck {
		errs = append(errs, fmt.Errorf("replica_check_interval %s: must be %s..%s", c.ReplicaCheck, MinReplicaCheck, MaxReplicaCheck))
	}
	ids := map[string]bool{}
	targets := map[string]bool{}
	for i, st := range c.Storages {
		if err := validID(fmt.Sprintf("storages[%d].id", i), st.ID); err != nil {
			errs = append(errs, err)
		}
		if ids[st.ID] {
			errs = append(errs, fmt.Errorf("storages[%d]: duplicate id %s", i, st.ID))
		}
		ids[st.ID] = true
		shares := map[string]bool{}
		for j, m := range st.Mounts {
			if m.Share == "" || m.Target == "" {
				errs = append(errs, fmt.Errorf("storages[%d].mounts[%d]: share and target are required", i, j))
			}
			if shares[m.Share] {
				errs = append(errs, fmt.Errorf("storages[%d].mounts[%d]: share %q mounted twice", i, j, m.Share))
			}
			shares[m.Share] = true
			key := TargetKey(m.Target)
			if targets[key] {
				errs = append(errs, fmt.Errorf("storages[%d].mounts[%d]: target %q is already used", i, j, m.Target))
			}
			targets[key] = true
		}
	}
	return errors.Join(errs...)
}

// TargetKey compares mount targets case-insensitively.
func TargetKey(t string) string { return strings.ToLower(filepath.Clean(t)) }
