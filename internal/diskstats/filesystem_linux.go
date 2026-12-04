// Organization: Data in Peta
// Author: Arpana Shrivastva

package diskstats

import (
	"bufio"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"golang.org/x/sys/unix"
)

// Filesystem names the filesystem that holds path (or would hold it: the
// nearest existing parent is used), e.g. "ext4 UUID=77c3… on /var/lib/raw"
// or "nfs4 10.0.0.5:/vol on /var/lib/raw". The name stays the same across
// reboots, so a shared folder can insist on the disk it was shared from.
func Filesystem(path string) (string, error) {
	p, err := existingParent(path)
	if err != nil {
		return "", err
	}
	var st unix.Stat_t
	if err := unix.Stat(p, &st); err != nil {
		return "", err
	}
	dev := fmt.Sprintf("%d:%d", unix.Major(uint64(st.Dev)), unix.Minor(uint64(st.Dev)))

	f, err := os.Open("/proc/self/mountinfo")
	if err != nil {
		return "", err
	}
	defer f.Close()
	var best, bestSameDev mountEntry
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		m, ok := parseMountinfo(sc.Text())
		if !ok || !within(p, m.point) {
			continue
		}
		// Later lines win at equal length: they are mounted on top.
		if len(m.point) >= len(best.point) {
			best = m
		}
		if m.dev == dev && len(m.point) >= len(bestSameDev.point) {
			bestSameDev = m
		}
	}
	if err := sc.Err(); err != nil {
		return "", err
	}
	m := bestSameDev
	if m.point == "" {
		m = best // e.g. btrfs subvolumes report their own device numbers
	}
	if m.point == "" {
		return "", fmt.Errorf("no mount found for %s", p)
	}
	return fmt.Sprintf("%s %s on %s", m.fstype, stableSource(m.source), m.point), nil
}

type mountEntry struct{ dev, point, fstype, source string }

// parseMountinfo reads "id parent maj:min root point opts [optional...] - fstype source superopts".
func parseMountinfo(line string) (mountEntry, bool) {
	f := strings.Fields(line)
	sep := -1
	for i := 6; i < len(f); i++ {
		if f[i] == "-" {
			sep = i
			break
		}
	}
	if sep < 0 || sep+2 >= len(f) {
		return mountEntry{}, false
	}
	return mountEntry{dev: f[2], point: unescape(f[4]), fstype: f[sep+1], source: unescape(f[sep+2])}, true
}

// unescape decodes the octal escapes (\040 for space) used in mountinfo.
func unescape(s string) string {
	if !strings.Contains(s, `\`) {
		return s
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] == '\\' && i+3 < len(s) {
			var v int
			if _, err := fmt.Sscanf(s[i+1:i+4], "%03o", &v); err == nil {
				b.WriteByte(byte(v))
				i += 3
				continue
			}
		}
		b.WriteByte(s[i])
	}
	return b.String()
}

func within(p, point string) bool {
	return point == "/" || p == point || strings.HasPrefix(p, point+"/")
}

// stableSource replaces a device name, which may change between boots
// (sdb4 becoming sdc4), with its filesystem UUID when one is known.
func stableSource(source string) string {
	if !strings.HasPrefix(source, "/dev/") {
		return source
	}
	real, err := filepath.EvalSymlinks(source)
	if err != nil {
		return source
	}
	ents, err := os.ReadDir("/dev/disk/by-uuid")
	if err != nil {
		return source
	}
	for _, e := range ents {
		if t, err := filepath.EvalSymlinks(filepath.Join("/dev/disk/by-uuid", e.Name())); err == nil && t == real {
			return "UUID=" + e.Name()
		}
	}
	return source
}

func existingParent(path string) (string, error) {
	p, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	for {
		if r, err := filepath.EvalSymlinks(p); err == nil {
			return r, nil
		}
		parent := filepath.Dir(p)
		if parent == p {
			return "", fmt.Errorf("no existing parent of %s", path)
		}
		p = parent
	}
}
