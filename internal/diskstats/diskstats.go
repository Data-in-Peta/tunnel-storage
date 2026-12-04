// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package diskstats reports the size and free space of the filesystem
// holding a path, as shown by df (Linux) or Explorer (Windows).
package diskstats

type Usage struct {
	Total     uint64 // bytes
	Free      uint64 // bytes free, including space reserved for root
	Avail     uint64 // bytes available to unprivileged users
	Files     uint64 // inode count (0 when the OS has no such limit)
	FilesFree uint64
	BlockSize uint32
	NameMax   uint32
}

func (u Usage) Used() uint64 {
	if u.Free > u.Total {
		return 0
	}
	return u.Total - u.Free
}
