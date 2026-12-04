// Organization: Data in Peta
// Author: Arpana Shrivastva

//go:build !linux && !windows

package storage

import "storage-tunnel/internal/protocol"

func sysAttr(interface{ Sys() any }, *protocol.Attr) {}
