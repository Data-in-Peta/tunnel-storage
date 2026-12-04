// Organization: Data in Peta
// Author: Arpana Shrivastva

package protocol

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"io"
	"log/slog"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/klauspost/compress/zstd"
)

// countingWriter counts the bytes that reach the wire.
type countingWriter struct {
	io.Reader
	n int
	w io.Writer
}

func (c *countingWriter) Write(p []byte) (int, error) { c.n += len(p); return c.w.Write(p) }

func TestCompressedFramesRoundTrip(t *testing.T) {
	var buf bytes.Buffer
	cw := &countingWriter{Reader: &buf, w: &buf}
	c := NewConn(cw)
	c.SetCompress(true)
	text := []byte(strings.Repeat("sensor 17 reading 0042 ok\n", 20000))
	if err := c.WriteMsg(7, &Write{Handle: 3, Offset: 9, Data: text}); err != nil {
		t.Fatal(err)
	}
	if cw.n > len(text)/10 {
		t.Fatalf("text not compressed: %d bytes on the wire for %d", cw.n, len(text))
	}
	id, m, err := c.ReadMsg()
	if err != nil {
		t.Fatal(err)
	}
	w := m.(*Write)
	if id != 7 || w.Handle != 3 || w.Offset != 9 || !bytes.Equal(w.Data, text) || !c.LastCompressed() {
		t.Fatalf("got id %d %+v compressed=%v", id, w.Handle, c.LastCompressed())
	}

	// Small frames are marked compressed so the peer answers in kind.
	if err := c.WriteMsg(8, &Read{Handle: 3, Size: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	if _, m, err = c.ReadMsg(); err != nil || m.(*Read).Size != 1<<20 || !c.LastCompressed() {
		t.Fatalf("small frame: %v %+v compressed=%v", err, m, c.LastCompressed())
	}

	c.SetCompress(false)
	if err := c.WriteMsg(9, &Write{Data: text}); err != nil {
		t.Fatal(err)
	}
	if _, _, err = c.ReadMsg(); err != nil || c.LastCompressed() {
		t.Fatalf("compression off but frame compressed (err %v)", err)
	}
}

func TestIncompressibleDataBacksOff(t *testing.T) {
	var buf bytes.Buffer
	c := NewConn(&buf)
	c.SetCompress(true)
	noise := make([]byte, 64<<10)
	rand.Read(noise)
	compressed := 0
	for i := range 20 {
		if err := c.WriteMsg(uint32(i), &Write{Data: noise}); err != nil {
			t.Fatal(err)
		}
		if _, _, err := c.ReadMsg(); err != nil {
			t.Fatal(err)
		}
		if c.LastCompressed() {
			compressed++
		}
	}
	if compressed != 0 {
		t.Fatalf("%d random frames sent compressed", compressed)
	}
	if c.gate.skip == 0 {
		t.Fatal("gate did not back off after incompressible frames")
	}
}

func TestServerAnswersInKind(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	text := []byte(strings.Repeat("abc", 100000))
	go ServeStream(context.Background(), b, func(ctx context.Context, req Message) (Message, error) {
		return &ReadResp{Data: text}, nil
	}, slog.New(slog.DiscardHandler))
	c := NewConn(a)
	for _, on := range []bool{false, true, false} {
		c.SetCompress(on)
		if err := c.WriteMsg(1, &Read{Size: 1}); err != nil {
			t.Fatal(err)
		}
		_, m, err := c.ReadMsg()
		if err != nil || !bytes.Equal(m.(*ReadResp).Data, text) {
			t.Fatalf("reply: %v", err)
		}
		if c.LastCompressed() != on {
			t.Fatalf("request compressed=%v, reply compressed=%v", on, c.LastCompressed())
		}
	}
}

func TestDecompressionBombRejected(t *testing.T) {
	enc, _ := zstd.NewWriter(nil)
	z := enc.EncodeAll(make([]byte, MaxFrameBody+1), nil)
	var buf bytes.Buffer
	hdr := make([]byte, headerSize)
	binary.BigEndian.PutUint32(hdr[0:], uint32(len(z)))
	binary.BigEndian.PutUint16(hdr[4:], uint16(TypeWrite)|compressedFlag)
	buf.Write(hdr)
	buf.Write(z)
	if _, _, err := NewConn(&buf).ReadMsg(); err == nil {
		t.Fatal("oversized decompressed frame accepted")
	}
}

func TestListExportsFeaturesFromOlderStorages(t *testing.T) {
	e := &Encoder{}
	(&ListExportsResp{Exports: []ExportInfo{{Name: "raw"}}, Features: []string{FeatureZstd}}).Encode(e)
	old := e.Bytes()[:len(e.Bytes())-4-4-len(FeatureZstd)]
	var m ListExportsResp
	d := NewDecoder(old)
	m.Decode(d)
	if d.Err() != nil || len(m.Exports) != 1 || m.Features != nil {
		t.Fatalf("older reply: %v %+v", d.Err(), m)
	}
}

func TestIdleClosed(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	a, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	b, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	c := NewConn(a)
	if c.IdleClosed(a) {
		t.Fatal("open idle stream reported closed")
	}
	b.Close()
	time.Sleep(20 * time.Millisecond)
	if !c.IdleClosed(a) {
		t.Fatal("closed stream reported open")
	}
	p1, _ := net.Pipe()
	if NewConn(p1).IdleClosed(p1) {
		t.Fatal("unknown stream types must be assumed open")
	}
}
