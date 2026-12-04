// Organization: Data in Peta
// Author: Arpana Shrivastva

package logging

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"
)

// daily writes to <dir>/<role>_YYYYMMDD.log (local time), switching files at
// midnight and deleting files older than keepDays. A file is only created
// when something is written, so quiet days leave no empty files.
type daily struct {
	dir, role string
	keepDays  int
	now       func() time.Time

	mu   sync.Mutex
	day  string
	file *os.File
}

func newDaily(dir, role string, keepDays int) *daily {
	if keepDays <= 0 {
		keepDays = 30
	}
	return &daily{dir: dir, role: role, keepDays: keepDays, now: time.Now}
}

func (d *daily) Write(p []byte) (int, error) {
	d.mu.Lock()
	defer d.mu.Unlock()
	day := d.now().Format("20060102")
	if d.file == nil || day != d.day {
		if d.file != nil {
			d.file.Close()
			d.file = nil
		}
		if err := os.MkdirAll(d.dir, 0o755); err != nil {
			return 0, err
		}
		f, err := os.OpenFile(filepath.Join(d.dir, d.role+"_"+day+".log"), os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
		if err != nil {
			return 0, err
		}
		d.file, d.day = f, day
		d.prune()
	}
	return d.file.Write(p)
}

// prune keeps this role's files for the last keepDays days, today included.
func (d *daily) prune() {
	cutoff := d.now().AddDate(0, 0, -(d.keepDays - 1)).Format("20060102")
	entries, err := os.ReadDir(d.dir)
	if err != nil {
		return
	}
	prefix := d.role + "_"
	for _, e := range entries {
		name := e.Name()
		date, ok := strings.CutPrefix(name, prefix)
		if !ok || !strings.HasSuffix(date, ".log") {
			continue
		}
		date = strings.TrimSuffix(date, ".log")
		if _, err := time.Parse("20060102", date); err != nil {
			continue
		}
		if date < cutoff {
			os.Remove(filepath.Join(d.dir, name))
		}
	}
}

func (d *daily) Close() error {
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.file == nil {
		return nil
	}
	err := d.file.Close()
	d.file = nil
	return err
}
