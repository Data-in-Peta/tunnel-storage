// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package mux runs many independent streams over one connection.
package mux

import (
	"log/slog"
	"net"
	"time"

	"github.com/hashicorp/yamux"
)

type Session = yamux.Session

// KeepAliveInterval is how often each side pings the other.
const KeepAliveInterval = 10 * time.Second

func newConfig(log *slog.Logger) *yamux.Config {
	c := yamux.DefaultConfig()
	c.AcceptBacklog = 1024
	c.EnableKeepAlive = true
	c.KeepAliveInterval = KeepAliveInterval
	c.ConnectionWriteTimeout = 30 * time.Second
	// Large windows keep throughput high on high-latency WAN links.
	c.MaxStreamWindowSize = 4 << 20
	c.LogOutput = nil
	c.Logger = slog.NewLogLogger(log.With("component", "mux").Handler(), slog.LevelDebug)
	return c
}

// Client starts the side that dials (agents).
func Client(conn net.Conn, log *slog.Logger) (*Session, error) {
	return yamux.Client(conn, newConfig(log))
}

// Server starts the side that accepts (public server).
func Server(conn net.Conn, log *slog.Logger) (*Session, error) {
	return yamux.Server(conn, newConfig(log))
}
