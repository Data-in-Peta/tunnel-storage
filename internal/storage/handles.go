// Organization: Data in Peta
// Author: Arpana Shrivastva

package storage

import (
	"os"
	"sync"

	"storage-tunnel/internal/protocol"
)

const maxHandles = 16384

// handleOwner is the client that opened a file: its relay session and its
// verified ID. Direct (LAN) streams name the client's relay session, so a
// handle works on both paths, but only for the same client ID.
type handleOwner struct {
	session uint64
	client  string
}

type openFile struct {
	f        *os.File
	owner    handleOwner
	writable bool
	append   bool
	// appendMu serialises appends; positional reads and writes (pread and
	// pwrite) on one file are safe to run concurrently.
	appendMu sync.Mutex
}

// handleTable maps handles to open files. A handle is only valid for the
// client that opened it.
type handleTable struct {
	mu   sync.RWMutex
	next uint64
	m    map[uint64]*openFile
}

func newHandleTable() *handleTable { return &handleTable{m: map[uint64]*openFile{}} }

func (t *handleTable) add(f *openFile) (uint64, error) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if len(t.m) >= maxHandles {
		return 0, protocol.Errorf(protocol.CodeIO, "%v", errTooManyHandles)
	}
	t.next++
	t.m[t.next] = f
	return t.next, nil
}

func (t *handleTable) get(owner handleOwner, h uint64) (*openFile, error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if f, ok := t.m[h]; ok && f.owner == owner {
		return f, nil
	}
	return nil, protocol.Errorf(protocol.CodeBadHandle, "unknown handle %d", h)
}

func (t *handleTable) close(owner handleOwner, h uint64) error {
	t.mu.Lock()
	f, ok := t.m[h]
	if ok && f.owner == owner {
		delete(t.m, h)
	}
	t.mu.Unlock()
	if !ok || f.owner != owner {
		return protocol.Errorf(protocol.CodeBadHandle, "unknown handle %d", h)
	}
	return f.f.Close()
}

// closeOwner closes every file opened in one relay session.
func (t *handleTable) closeOwner(session uint64) int {
	t.mu.Lock()
	var gone []*openFile
	for h, f := range t.m {
		if f.owner.session == session {
			gone = append(gone, f)
			delete(t.m, h)
		}
	}
	t.mu.Unlock()
	for _, f := range gone {
		f.f.Close()
	}
	return len(gone)
}

func (t *handleTable) closeAll() int {
	t.mu.Lock()
	old := t.m
	t.m = map[uint64]*openFile{}
	t.mu.Unlock()
	for _, f := range old {
		f.f.Close()
	}
	return len(old)
}
