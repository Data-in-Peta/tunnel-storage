// Organization: Data in Peta
// Author: Arpana Shrivastva

package diskstats

import (
	"fmt"
	"os"
	"path/filepath"

	"golang.org/x/sys/windows"
)

// Filesystem names the volume that holds path (or would hold it: the
// nearest existing parent is used), e.g. "NTFS serial=1A2B3C4D on D:\".
// The serial survives reboots and drive letter changes of other volumes,
// so a shared folder can insist on the disk it was shared from.
func Filesystem(path string) (string, error) {
	p, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	for {
		if _, err := os.Stat(p); err == nil {
			break
		}
		parent := filepath.Dir(p)
		if parent == p {
			return "", fmt.Errorf("no existing parent of %s", path)
		}
		p = parent
	}
	name, err := windows.UTF16PtrFromString(p)
	if err != nil {
		return "", err
	}
	vol := make([]uint16, windows.MAX_PATH+1)
	if err := windows.GetVolumePathName(name, &vol[0], uint32(len(vol))); err != nil {
		return "", err
	}
	var serial uint32
	fsName := make([]uint16, windows.MAX_PATH+1)
	if err := windows.GetVolumeInformation(&vol[0], nil, 0, &serial, nil, nil, &fsName[0], uint32(len(fsName))); err != nil {
		return "", err
	}
	return fmt.Sprintf("%s serial=%08X on %s", windows.UTF16ToString(fsName), serial, windows.UTF16ToString(vol)), nil
}
