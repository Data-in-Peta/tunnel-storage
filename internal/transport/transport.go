// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package transport opens the TCP or TLS link between an agent and the
// public server.
package transport

import (
	"context"
	"crypto/tls"
	"net"
	"sync/atomic"
	"time"
)

const tcpKeepAlive = 30 * time.Second

// Listen accepts plain TCP when tlsConf is nil, otherwise TLS.
func Listen(addr string, tlsConf *tls.Config) (net.Listener, error) {
	lc := net.ListenConfig{KeepAlive: tcpKeepAlive}
	ln, err := lc.Listen(context.Background(), "tcp", addr)
	if err != nil {
		return nil, err
	}
	if tlsConf == nil {
		return ln, nil
	}
	return tls.NewListener(ln, tlsConf), nil
}

// Dial connects with plain TCP when tlsConf is nil, otherwise TLS. The TLS
// handshake completes before Dial returns.
func Dial(ctx context.Context, addr string, tlsConf *tls.Config, timeout time.Duration) (net.Conn, error) {
	nd := &net.Dialer{Timeout: timeout, KeepAlive: tcpKeepAlive}
	if tlsConf == nil {
		return nd.DialContext(ctx, "tcp", addr)
	}
	td := &tls.Dialer{NetDialer: nd, Config: tlsConf}
	return td.DialContext(ctx, "tcp", addr)
}

// Handshake completes a server-side TLS handshake within timeout so slow
// or idle clients cannot hold an accept slot. Plain connections pass through.
func Handshake(conn net.Conn, timeout time.Duration) error {
	tc, ok := conn.(*tls.Conn)
	if !ok {
		return nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return tc.HandshakeContext(ctx)
}

// Activity wraps a connection and records when data last arrived, so a
// link that is busy (heartbeat replies queued behind file data) can be told
// apart from a dead one.
type Activity struct {
	net.Conn
	last atomic.Int64
}

func Track(c net.Conn) *Activity {
	a := &Activity{Conn: c}
	a.last.Store(time.Now().UnixNano())
	return a
}

func (a *Activity) Read(p []byte) (int, error) {
	n, err := a.Conn.Read(p)
	if n > 0 {
		a.last.Store(time.Now().UnixNano())
	}
	return n, err
}

// Idle is the time since data last arrived.
func (a *Activity) Idle() time.Duration {
	return time.Since(time.Unix(0, a.last.Load()))
}
