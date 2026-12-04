// Organization: Data in Peta
// Author: Arpana Shrivastva

package protocol

import (
	"errors"
	"sync"

	"github.com/klauspost/compress/zstd"
)

const (
	compressedFlag = 0x8000
	// minCompress is the smallest frame body worth compressing.
	minCompress = 2 << 10
)

var (
	zDec, _ = zstd.NewReader(nil, zstd.WithDecoderConcurrency(0),
		zstd.WithDecoderMaxMemory(MaxFrameBody), zstd.WithDecoderMaxWindow(8<<20))
	zEncPool = sync.Pool{New: func() any {
		e, _ := zstd.NewWriter(nil, zstd.WithEncoderLevel(zstd.SpeedFastest),
			zstd.WithEncoderConcurrency(1), zstd.WithLowerEncoderMem(true))
		return e
	}}
	zBufs = sync.Pool{New: func() any { b := make([]byte, 0, 64<<10); return &b }}
)

func putZBuf(b *[]byte) {
	if cap(*b) <= 2*MaxFrameBody {
		*b = (*b)[:0]
		zBufs.Put(b)
	}
}

// compressFrame returns frame (header + body) with the body compressed, or
// nil when that saves less than a tenth (unless always).
func compressFrame(frame []byte, always bool) *[]byte {
	body := frame[headerSize:]
	enc := zEncPool.Get().(*zstd.Encoder)
	defer zEncPool.Put(enc)
	out := zBufs.Get().(*[]byte)
	z := append((*out)[:0], frame[:headerSize]...)
	z = enc.EncodeAll(body, z)
	*out = z
	if !always && len(z)-headerSize > len(body)-len(body)/10 {
		putZBuf(out)
		return nil
	}
	return out
}

var errTooLarge = errors.New("decompressed frame exceeds limit")

func decompress(body []byte) ([]byte, error) {
	out, err := zDec.DecodeAll(body, nil)
	if err != nil {
		return nil, err
	}
	if len(out) > MaxFrameBody {
		return nil, errTooLarge
	}
	return out, nil
}

// compressGate stops trying to compress a stream's frames for a while after
// several in a row did not shrink (already compressed or random data), so
// such transfers cost no extra CPU.
type compressGate struct {
	misses int // incompressible frames in a row
	skip   int // frames to send without trying
}

func (g *compressGate) try() bool {
	if g.skip > 0 {
		g.skip--
		return false
	}
	return true
}

func (g *compressGate) result(shrank bool) {
	if shrank {
		g.misses = 0
		return
	}
	if g.misses++; g.misses >= 4 {
		g.misses, g.skip = 0, 64
	}
}
