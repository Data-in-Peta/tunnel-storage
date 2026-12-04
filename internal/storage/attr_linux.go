// Organization: Data in Peta
// Author: Arpana Shrivastva

package storage

import (
	"syscall"

	"storage-tunnel/internal/protocol"
)

func sysAttr(fi interface{ Sys() any }, a *protocol.Attr) {
	if st, ok := fi.Sys().(*syscall.Stat_t); ok {
		a.ATime = st.Atim.Nano()
		a.CTime = st.Ctim.Nano()
		a.Ino = st.Ino
	}
}
