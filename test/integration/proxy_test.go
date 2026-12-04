// Organization: Data in Peta
// Author: Arpana Shrivastva

package integration

import (
	"net"
	"sync"
	"testing"
	"time"
)

// proxy sits between agents and the server to simulate network trouble:
// slow links, single dropped connections, outages and frozen (half-open)
// connections.
type proxy struct {
	addr   string
	target string
	ln     net.Listener
	rate   int // bytes per second per direction and connection; 0 = unlimited

	mu     sync.Mutex
	down   bool
	conns  []*proxyConn
	frozen chan struct{} // closed = flowing; replaced while frozen
}

type proxyConn struct {
	a, b     net.Conn
	frozen   chan struct{} // guarded by proxy.mu
	dead     chan struct{}
	killOnce sync.Once
}

func (c *proxyConn) kill() {
	c.killOnce.Do(func() {
		close(c.dead)
		c.a.Close()
		c.b.Close()
	})
}

func startProxy(t testing.TB, target string, rate int) *proxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &proxy{addr: ln.Addr().String(), target: target, ln: ln, rate: rate}
	t.Cleanup(func() {
		ln.Close()
		p.killAll()
	})
	go p.serve()
	return p
}

func (p *proxy) serve() {
	for {
		a, err := p.ln.Accept()
		if err != nil {
			return
		}
		p.mu.Lock()
		down := p.down
		p.mu.Unlock()
		if down {
			a.Close()
			continue
		}
		b, err := net.Dial("tcp", p.target)
		if err != nil {
			a.Close()
			continue
		}
		c := &proxyConn{a: a, b: b, frozen: make(chan struct{}), dead: make(chan struct{})}
		close(c.frozen)
		p.mu.Lock()
		p.conns = append(p.conns, c)
		p.mu.Unlock()
		go p.pipe(c, c.b, c.a)
		go p.pipe(c, c.a, c.b)
	}
}

func (p *proxy) pipe(c *proxyConn, dst, src net.Conn) {
	defer c.kill()
	buf := make([]byte, 16<<10)
	for {
		n, err := src.Read(buf)
		if n > 0 {
			p.mu.Lock()
			gate := c.frozen
			p.mu.Unlock()
			select { // a frozen connection never delivers again
			case <-gate:
			case <-c.dead:
				return
			}
			if p.rate > 0 {
				time.Sleep(time.Duration(n) * time.Second / time.Duration(p.rate))
			}
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// conn returns the i-th connection made through the proxy.
func (p *proxy) conn(i int) *proxyConn {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.conns[i]
}

func (p *proxy) count() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.conns)
}

func (p *proxy) killAll() {
	p.mu.Lock()
	conns := p.conns
	p.mu.Unlock()
	for _, c := range conns {
		c.kill()
	}
}

// setDown refuses new connections and drops existing ones (an outage).
func (p *proxy) setDown(down bool) {
	p.mu.Lock()
	p.down = down
	p.mu.Unlock()
	if down {
		p.killAll()
	}
}

// freezeAll stops all current connections without closing them, like a
// network path that silently died; new connections still work.
func (p *proxy) freezeAll() {
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, c := range p.conns {
		c.frozen = make(chan struct{})
	}
}
