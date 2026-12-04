// Organization: Data in Peta
// Author: Arpana Shrivastva

package transfer

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// SetResumeDir keeps the progress of large uploads and downloads in dir, so
// a transfer that breaks off continues where it stopped the next time the
// same file is copied. Call it before starting transfers.
func (p *Pool) SetResumeDir(dir string) {
	p.resumeDir = dir
	pruneOnce.Do(func() { go pruneResume(dir) })
}

// resumeKeep is how long unfinished transfers can be resumed.
const resumeKeep = 7 * 24 * time.Hour

var pruneOnce sync.Once

func pruneResume(dir string) {
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if fi, err := e.Info(); err == nil && time.Since(fi.ModTime()) > resumeKeep {
			os.Remove(filepath.Join(dir, e.Name()))
		}
	}
}

// resumable reports whether a file of size is worth resuming.
func (p *Pool) resumable(size int64) bool {
	return p.resumeDir != "" && size > 4*int64(p.chunk)
}

// resumeState is the saved progress of one transfer. Everything before
// Done was acknowledged; later chunks may or may not have landed.
type resumeState struct {
	Export string `json:"export"`
	Remote string `json:"remote"`
	Local  string `json:"local"`
	Size   int64  `json:"size"`
	MTime  int64  `json:"mtime"`
	Done   int64  `json:"done"`
}

// resumeKey names a transfer between two places. The saved state records
// the file's size and time; a changed file starts over in the same
// temporary file instead of leaving the old one behind.
func resumeKey(kind, export, remote, local string) string {
	h := sha256.Sum256(fmt.Appendf(nil, "%s\x00%s\x00%s\x00%s", kind, export, remote, local))
	return hex.EncodeToString(h[:12])
}

func (p *Pool) resumeFile(key string) string { return filepath.Join(p.resumeDir, key+".json") }

func (p *Pool) loadResume(key string) *resumeState {
	b, err := os.ReadFile(p.resumeFile(key))
	if err != nil {
		return nil
	}
	var st resumeState
	if json.Unmarshal(b, &st) != nil {
		return nil
	}
	return &st
}

// resumeFrom returns where a transfer of the file (size, mtime) can
// continue: the saved position if the state is for this very file, else 0.
func (p *Pool) resumeFrom(key string, size, mtime int64) int64 {
	rs := p.loadResume(key)
	if rs == nil || rs.Size != size || rs.MTime != mtime || rs.Done <= 0 || rs.Done >= size {
		return 0
	}
	return rs.Done
}

func (p *Pool) saveResume(key string, st resumeState) {
	if err := os.MkdirAll(p.resumeDir, 0o700); err != nil {
		return
	}
	b, _ := json.Marshal(st)
	tmp := p.resumeFile(key) + ".tmp"
	if os.WriteFile(tmp, b, 0o600) == nil {
		os.Rename(tmp, p.resumeFile(key))
	}
}

func (p *Pool) dropResume(key string) { os.Remove(p.resumeFile(key)) }

// progress tracks which spans finished, in any order, and saves the end of
// the unbroken run from the start now and then.
type progress struct {
	mu    sync.Mutex
	base  int64           // everything before base is done
	ahead map[int64]int64 // finished spans after base: offset -> end
	saved int64
	at    time.Time
	save  func(done int64)
}

// saveEvery limits how often progress is written.
const (
	saveEveryBytes = 64 << 20
	saveEveryTime  = 2 * time.Second
)

func newProgress(start int64, save func(int64)) *progress {
	return &progress{base: start, saved: start, at: time.Now(), ahead: map[int64]int64{}, save: save}
}

func (pr *progress) complete(off int64, n int) {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	pr.ahead[off] = off + int64(n)
	for {
		end, ok := pr.ahead[pr.base]
		if !ok {
			break
		}
		delete(pr.ahead, pr.base)
		pr.base = end
	}
	if pr.save != nil && pr.base > pr.saved && (pr.base-pr.saved >= saveEveryBytes || time.Since(pr.at) >= saveEveryTime) {
		pr.saved, pr.at = pr.base, time.Now()
		pr.save(pr.base)
	}
}

// flush saves the final position.
func (pr *progress) flush() int64 {
	pr.mu.Lock()
	defer pr.mu.Unlock()
	if pr.save != nil && pr.base != pr.saved {
		pr.saved = pr.base
		pr.save(pr.base)
	}
	return pr.base
}
