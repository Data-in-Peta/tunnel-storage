// Organization: Data in Peta
// Author: Arpana Shrivastva

package diskstats

import "syscall"

func Get(path string) (Usage, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(path, &st); err != nil {
		return Usage{}, err
	}
	frag := uint64(st.Frsize)
	if frag == 0 {
		frag = uint64(st.Bsize)
	}
	return Usage{
		Total:     uint64(st.Blocks) * frag,
		Free:      uint64(st.Bfree) * frag,
		Avail:     uint64(st.Bavail) * frag,
		Files:     uint64(st.Files),
		FilesFree: uint64(st.Ffree),
		BlockSize: uint32(st.Bsize),
		NameMax:   uint32(st.Namelen),
	}, nil
}
