// Organization: Data in Peta
// Author: Arpana Shrivastva

// Command server is the public relay that storage and client machines dial.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"storage-tunnel/internal/cli"
	"storage-tunnel/internal/config"
	"storage-tunnel/internal/crypto"
	"storage-tunnel/internal/logging"
	"storage-tunnel/internal/relay"
	"storage-tunnel/internal/transport"
	"storage-tunnel/internal/version"
)

const prog = "server"

func main() {
	cli.Main(prog, "public relay for storage-tunnel", []cli.Command{
		{Name: "init", Usage: "first-time setup: init -public <this server's IP or name>", Run: initCmd},
		{Name: "run", Usage: "run the relay in the foreground", Run: run},
		{Name: "status", Usage: "show connected storages and clients, their health, settings and replicas [-json]", Run: status},
		{Name: "validate", Usage: "check the config file and exit", Run: validate},
		{Name: "test-alert", Usage: "send a test alert to the configured webhook / command", Run: testAlert},
		{Name: "publish", Usage: "offer a release to the agents: publish <release folder>", Run: publish},
		{Name: "update", Usage: "install the published release on this server [-check] [-force]", Run: updateCmd},
		{Name: "cert", Usage: "print the TLS certificate fingerprint", Run: cert},
	})
}

func initCmd(args []string) error {
	fs, path := cli.Flags(prog, "init", "server")
	public := fs.String("public", "", "public IP or DNS name of this server (required)")
	listen := fs.String("listen", ":"+config.DefaultPort, "address to listen on")
	plain := fs.Bool("no-tls", false, "do not encrypt agent links (not recommended)")
	force := fs.Bool("force", false, "discard the existing config and start from defaults")
	cli.Parse(fs, args)
	if *public == "" {
		return errors.New("-public is required, e.g. server init -public 203.0.113.10")
	}
	_, port, err := net.SplitHostPort(*listen)
	if err != nil {
		return fmt.Errorf("-listen: %w", err)
	}
	host := *public
	if h, _, err := net.SplitHostPort(*public); err == nil {
		host = h
	}
	pubAddr := *public
	if _, _, err := net.SplitHostPort(pubAddr); err != nil {
		pubAddr = net.JoinHostPort(host, port)
	}

	// Update the existing (possibly auto-created) config; -force starts over.
	if *force {
		if err := os.Remove(*path); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
	}
	if _, err := config.EnsureServer(*path); err != nil {
		return err
	}
	cfg, err := config.ReadServer(*path)
	if err != nil {
		return err
	}
	cfg.PublicAddress = pubAddr
	cfg.Listen = *listen
	cfg.TLS.Hosts = []string{host}
	cfg.Transport = config.TransportTLS
	if *plain {
		cfg.Transport = config.TransportNone
	} else if _, err := crypto.EnsureServerCert(cfg.TLS); err != nil {
		return err
	}
	if err := config.Save(*path, cfg); err != nil {
		return err
	}
	server := host
	if port != config.DefaultPort {
		server = pubAddr
	}
	fmt.Printf(`Server configured: %s
Machines will connect to %s (open TCP port %s in the firewall).

Next steps:
  1. Here:                 %s run
  2. On each client PC:    client init -server %s
                           (prints the client's ID)
  3. On each storage:      storage share <folder> -client <client-ID> -server %s
`, *path, pubAddr, port, prog, server, server)
	return nil
}

func run(args []string) error {
	fs, path := cli.Flags(prog, "run", "server")
	fs.Parse(args)
	created, err := config.EnsureServer(*path)
	if err != nil {
		return err
	}
	if _, err := config.EnsureServer(*path); err != nil {
		return err
	}
	cfg, err := config.LoadServer(*path)
	if err != nil {
		return err
	}
	log, closer, err := logging.New("server", cfg.Log)
	if err != nil {
		return err
	}
	defer closer.Close()
	if created {
		log.Info("created default config; set public_address or run: server init -public <ip>", "config", *path)
	}

	var tlsConf *tls.Config
	if cfg.Transport == config.TransportTLS {
		created, err := crypto.EnsureServerCert(cfg.TLS)
		if err != nil {
			return err
		}
		if tlsConf, err = crypto.ServerTLSConfig(cfg.TLS); err != nil {
			return err
		}
		pin, err := crypto.PinFromFile(cfg.TLS.CertFile)
		if err != nil {
			return err
		}
		log.Info("tls ready", "cert", cfg.TLS.CertFile, "generated", created, "fingerprint", pin)
		if created {
			log.Warn("created a new server certificate; machines that trusted an older one must re-trust it "+
				"(client: 'client init -server <ip>', storage: 'storage share <folder> -client <ID> -server <ip>')",
				"cert", cfg.TLS.CertFile, "key", cfg.TLS.KeyFile, "fingerprint", pin)
		}
	} else {
		log.Warn("transport is 'none': agent links are not encrypted")
	}

	ln, err := transport.Listen(cfg.Listen, tlsConf)
	if err != nil {
		return err
	}
	access := "any machine that proves its ID"
	if len(cfg.Allow) > 0 {
		access = fmt.Sprintf("%d allowed IDs", len(cfg.Allow))
	}
	log.Info("server listening", "addr", ln.Addr().String(), "transport", cfg.Transport,
		"access", access, "version", version.Version)

	ctx, stop := cli.SignalContext()
	defer stop()
	srv := relay.New(cfg, log)
	if cfg.Standby {
		srv.SetStandby(true)
		log.Info("standby relay: agents use it while the main server is down")
	}
	go watchConfig(ctx, *path, srv, log)
	if cfg.AdminListen != "off" {
		if aln, err := net.Listen("tcp", cfg.AdminListen); err != nil {
			log.Warn("admin endpoint unavailable; 'server status' will not work", "addr", cfg.AdminListen, "err", err)
		} else {
			go func() {
				if err := srv.ServeAdmin(ctx, aln); err != nil {
					log.Warn("admin endpoint stopped", "err", err)
				}
			}()
		}
	}
	if cfg.Alerts.Enabled() {
		a := relay.NewAlerter(cfg.Alerts, cfg.PublicAddress, srv.Directory, log)
		srv.SetAlerter(a)
		go a.Run(ctx)
		log.Info("alerts enabled", "webhook", cfg.Alerts.Webhook != "", "command", len(cfg.Alerts.Command) > 0, "delay", cfg.Alerts.Delay)
	}
	err = srv.Serve(ctx, ln)
	log.Info("server stopped")
	return err
}

// watchConfig reloads the allow-list when the config file changes.
func watchConfig(ctx context.Context, path string, srv *relay.Server, log *slog.Logger) {
	cli.WatchFile(ctx, path, func() {
		cfg, err := config.LoadServer(path)
		if err != nil {
			log.Error("config reload failed; keeping previous settings", "err", err)
			return
		}
		srv.SetAllow(cfg.Allow)
		log.Info("config reloaded", "allowed_ids", len(cfg.Allow))
	})
}

func validate(args []string) error {
	fs, path := cli.Flags(prog, "validate", "server")
	fs.Parse(args)
	if _, err := config.EnsureServer(*path); err != nil {
		return err
	}
	cfg, err := config.LoadServer(*path)
	if err != nil {
		return err
	}
	fmt.Printf("%s: OK (listen %s, transport %s)\n", *path, cfg.Listen, cfg.Transport)
	return nil
}

func cert(args []string) error {
	fs, path := cli.Flags(prog, "cert", "server")
	fs.Parse(args)
	if _, err := config.EnsureServer(*path); err != nil {
		return err
	}
	cfg, err := config.LoadServer(*path)
	if err != nil {
		return err
	}
	if cfg.Transport != config.TransportTLS {
		return errors.New("transport is not tls")
	}
	if _, err := crypto.EnsureServerCert(cfg.TLS); err != nil {
		return err
	}
	pin, err := crypto.PinFromFile(cfg.TLS.CertFile)
	if err != nil {
		return err
	}
	fmt.Printf("fingerprint: %s\n", pin)
	return nil
}

func status(args []string) error {
	fs, path := cli.Flags(prog, "status", "server")
	asJSON := fs.Bool("json", false, "print the raw directory as JSON")
	fs.Parse(args)
	if _, err := config.EnsureServer(*path); err != nil {
		return err
	}
	cfg, err := config.LoadServer(*path)
	if err != nil {
		return err
	}
	if cfg.AdminListen == "off" {
		return errors.New("admin_listen is off in the server config")
	}
	hc := &http.Client{Timeout: 10 * time.Second}
	resp, err := hc.Get("http://" + cfg.AdminListen + "/v1/directory")
	if err != nil {
		return fmt.Errorf("server not running or admin endpoint unreachable (%w)", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if *asJSON {
		_, err = os.Stdout.Write(body)
		return err
	}
	var d relay.Directory
	if err := json.Unmarshal(body, &d); err != nil {
		return err
	}
	printDirectory(&d)
	return nil
}

func health(ok bool) string {
	if ok {
		return "healthy"
	}
	return "silent"
}

// replicaOf names the folders a storage keeps copies of. Tags without a
// known folder come from a wrong replica ID (or an owner that has not
// connected since the server started) and receive nothing.
func replicaOf(tags []string, folderOf map[string]string) string {
	var names []string
	unknown := 0
	for _, t := range tags {
		if f, ok := folderOf[t]; ok {
			names = append(names, f)
		} else {
			unknown++
		}
	}
	if unknown > 0 {
		names = append(names, fmt.Sprintf("%d unknown", unknown))
	}
	return strings.Join(names, " ")
}

func printDirectory(d *relay.Directory) {
	tw := tabwriter.NewWriter(os.Stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintf(tw, "Server version %s, %d storage(s), %d client session(s)\n\n", d.Version, len(d.Storages), len(d.Clients))
	fmt.Fprintln(tw, "STORAGE\tID\tHEALTH\tCONNS\tENCRYPT\tFOLDERS\tREPLICA OF\tREMOTE\tUPTIME\tCLOCK\tSETTINGS")
	folderOf := map[string]string{}
	for _, r := range d.Replicas {
		folderOf[r.Tag] = r.Share
	}
	for _, a := range d.Storages {
		var folders []string
		for _, sh := range a.Shares {
			f := fmt.Sprintf("%s(%d clients", sh.Name, len(sh.Clients))
			if sh.ReadOnly {
				f += ", read-only"
			}
			folders = append(folders, f+")")
		}
		enc := "off"
		if a.Encrypt {
			enc = "on"
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\t%s\t%s\t%s\t%s\t%s\t%s\n", a.Name, a.ID, health(a.Healthy), a.Lanes, enc,
			dash(strings.Join(folders, " ")), dash(replicaOf(a.Replicas, folderOf)), a.Remote,
			time.Since(a.Since).Round(time.Second), clock(a.ClockSkewMS), dash(strings.Join(a.Settings, " ")))
	}
	fmt.Fprintln(tw)
	fmt.Fprintln(tw, "CLIENT\tID\tSESSION\tHEALTH\tCONNS\tREMOTE\tUPTIME\tCLOCK\tSETTINGS")
	for _, a := range d.Clients {
		fmt.Fprintf(tw, "%s\t%s\t%d\t%s\t%d\t%s\t%s\t%s\t%s\n", a.Name, a.ID, a.Session, health(a.Healthy), a.Lanes, a.Remote,
			time.Since(a.Since).Round(time.Second), clock(a.ClockSkewMS), dash(strings.Join(a.Settings, " ")))
	}
	fmt.Fprintln(tw)
	fmt.Fprintln(tw, "FOLDER\tOWNER\tOWNER STATUS\tREPLICA TAG\tREPLICAS")
	for _, r := range d.Replicas {
		owner := "offline"
		if r.OwnerOnline {
			owner = "online"
		}
		var hs []string
		for _, h := range r.Holders {
			hs = append(hs, fmt.Sprintf("%s(%s)", h.Name, health(h.Healthy)))
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%s\n", r.Share, r.Owner, owner, r.Tag, dash(strings.Join(hs, " ")))
	}
	fmt.Fprintln(tw)
	if len(d.Offline) > 0 {
		fmt.Fprintln(tw, "OFFLINE\tROLE\tID\tSINCE")
		for _, o := range d.Offline {
			fmt.Fprintf(tw, "%s\t%s\t%s\t%s (%s ago)\n", o.Name, o.Role, o.ID, o.Since.Local().Format("2006-01-02 15:04"),
				time.Since(o.Since).Round(time.Minute))
		}
		fmt.Fprintln(tw)
	}
	if len(d.Problems) == 0 {
		fmt.Fprintln(tw, "PROBLEMS: none")
	} else {
		fmt.Fprintf(tw, "PROBLEMS (%d)\n", len(d.Problems))
		for _, p := range d.Problems {
			fmt.Fprintf(tw, "  %s %s\t%s\n", p.Role, p.Name, p.Text)
		}
	}
	tw.Flush()
}

func testAlert(args []string) error {
	fs, path := cli.Flags(prog, "test-alert", "server")
	fs.Parse(args)
	cfg, err := config.LoadServer(*path)
	if err != nil {
		return err
	}
	if !cfg.Alerts.Enabled() {
		return errors.New("no alerts.webhook or alerts.command in the server config")
	}
	a := relay.NewAlerter(cfg.Alerts, cfg.PublicAddress, func() relay.Directory { return relay.Directory{} }, logging.Discard())
	text := "[storage-tunnel] TEST: alerts from " + cfg.PublicAddress + " work"
	al := relay.Alert{Status: "test", Key: "test", Role: "server", Name: cfg.PublicAddress, Problem: "test alert",
		Since: time.Now(), Server: cfg.PublicAddress, Text: text, Content: text}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	if err := a.Deliver(ctx, al); err != nil {
		return err
	}
	fmt.Println("Test alert delivered.")
	return nil
}

// clock shows how far an agent's clock is from the server's.
func clock(skewMS int64) string {
	d := (time.Duration(skewMS) * time.Millisecond).Round(time.Second)
	switch {
	case d == 0:
		return "ok"
	case d > 0:
		return "+" + d.String()
	}
	return d.String()
}

func dash(s string) string {
	if s == "" || s == "0" {
		return "-"
	}
	return s
}
