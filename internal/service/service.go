// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package service installs the agents as system services that start at
// boot and are restarted automatically if they stop (systemd on Linux, the
// Service Control Manager on Windows), and lets "run" react to service stop
// requests.
package service

import (
	"context"
	"os"
	"os/signal"
	"syscall"
)

// Name is the system service name for a role ("server", "storage", "client").
func Name(role string) string { return "storage-tunnel-" + role }

type Options struct {
	Role   string
	Config string // absolute path of the config file
	// User runs the service under this account (Linux; "" = root).
	User string
	// Dirs are created and, with Files, given to User before the service
	// starts (config folder, logs, queues; the config and key files).
	Dirs  []string
	Files []string
	// Prepare runs "<binary> prepare -config <file> -user <User>" as root
	// before every start (Linux), e.g. to create missing shared folders.
	Prepare bool
}

// Context is cancelled on Ctrl+C, SIGTERM, or a stop request from the
// Windows service manager.
func Context() (context.Context, context.CancelFunc) {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	return hook(ctx, cancel)
}
