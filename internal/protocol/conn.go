// Organization: Data in Peta
// Author: Arpana Shrivastva

package protocol

import (
	"bufio"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// Frame layout (big-endian):
//
//	| body length u32 | type u16 | request id u32 | body ... |
//
// The top bit of type marks a zstd-compressed body (see compress.go).
const (
	headerSize   = 10
	MaxFrameBody = MaxIOSize + 64<<10
)

var encPool = sync.Pool{New: func() any { return &Encoder{buf: make([]byte, 0, 4096)} }}

// Conn reads and writes framed messages on a byte stream. Writes are safe
// for concurrent use; reads are not.
type Conn struct {
	r   *bufio.Reader
	w   *bufio.Writer
	wmu sync.Mutex
	hdr [headerSize]byte

	compress   atomic.Bool
	gate       compressGate // guarded by wmu
	compressed bool         // the last frame read was compressed
}

// SetCompress turns compression of large frames on or off. Only enable it
// when the peer reads compressed frames.
func (c *Conn) SetCompress(on bool) { c.compress.Store(on) }

// LastCompressed reports whether the last frame read was compressed, so a
// server can answer in kind.
func (c *Conn) LastCompressed() bool { return c.compressed }

func NewConn(rw io.ReadWriter) *Conn {
	return &Conn{
		r: bufio.NewReaderSize(rw, 64<<10),
		w: bufio.NewWriterSize(rw, 64<<10),
	}
}

// IdleClosed reports whether the stream st under c can no longer carry a
// request: the peer closed it while it was idle, or sent something
// unasked. Call it only between requests; it hardly waits.
func (c *Conn) IdleClosed(st net.Conn) bool {
	if c.r.Buffered() > 0 {
		return true
	}
	// Look below TLS: a timeout inside TLS would break the session.
	raw := st
	if u, ok := st.(interface{ NetConn() net.Conn }); ok {
		raw = u.NetConn()
	}
	var wait time.Duration
	switch raw.(type) {
	case *net.TCPConn:
		// Sockets report an expired deadline before looking for data.
		wait = time.Millisecond
	case interface{ StreamID() uint32 }:
		// Multiplexed streams report a close before an expired deadline.
	default:
		return false // unknown wrapper (it may hide TLS): assume open
	}
	_ = raw.SetReadDeadline(time.Now().Add(wait))
	var b [1]byte
	n, err := raw.Read(b[:])
	_ = raw.SetReadDeadline(time.Time{})
	if n > 0 {
		return true
	}
	var ne net.Error
	return !(errors.As(err, &ne) && ne.Timeout())
}

func (c *Conn) WriteMsg(reqID uint32, m Message) error {
	e := encPool.Get().(*Encoder)
	defer func() {
		if cap(e.buf) <= 2*MaxFrameBody {
			e.Reset()
			encPool.Put(e)
		}
	}()
	e.Reset()
	e.buf = append(e.buf, make([]byte, headerSize)...)
	m.Encode(e)
	body := len(e.buf) - headerSize
	if body > MaxFrameBody {
		return fmt.Errorf("protocol: %T body of %d bytes exceeds limit", m, body)
	}
	typ := uint16(m.Type())
	binary.BigEndian.PutUint32(e.buf[6:], reqID)

	c.wmu.Lock()
	defer c.wmu.Unlock()
	frame := e.buf
	if c.compress.Load() {
		// Small frames (requests such as Read) are always sent compressed:
		// it costs a few bytes and asks the peer to compress its reply.
		small := body < minCompress
		if small || c.gate.try() {
			z := compressFrame(e.buf, small)
			if z != nil {
				defer putZBuf(z)
				frame, typ = *z, typ|compressedFlag
				body = len(frame) - headerSize
			}
			if !small {
				c.gate.result(z != nil)
			}
		}
	}
	binary.BigEndian.PutUint32(frame[0:], uint32(body))
	binary.BigEndian.PutUint16(frame[4:], typ)
	if _, err := c.w.Write(frame); err != nil {
		return err
	}
	return c.w.Flush()
}

func (c *Conn) ReadMsg() (uint32, Message, error) {
	if _, err := io.ReadFull(c.r, c.hdr[:]); err != nil {
		return 0, nil, err
	}
	n := binary.BigEndian.Uint32(c.hdr[0:])
	typ := MsgType(binary.BigEndian.Uint16(c.hdr[4:]))
	reqID := binary.BigEndian.Uint32(c.hdr[6:])
	if n > MaxFrameBody {
		return 0, nil, fmt.Errorf("protocol: frame of %d bytes exceeds limit", n)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(c.r, body); err != nil {
		return 0, nil, err
	}
	c.compressed = typ&compressedFlag != 0
	if c.compressed {
		typ &^= compressedFlag
		var err error
		if body, err = decompress(body); err != nil {
			return reqID, nil, fmt.Errorf("protocol: %v frame: %w", typ, err)
		}
	}
	m, err := newMessage(typ)
	if err != nil {
		return reqID, nil, err
	}
	d := NewDecoder(body)
	m.Decode(d)
	if err := d.Err(); err != nil {
		return reqID, nil, fmt.Errorf("decode %T: %w", m, err)
	}
	return reqID, m, nil
}
