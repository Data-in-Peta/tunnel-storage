//go:build !linux && !windows

package storage

import "storage-tunnel/internal/protocol"

func sysAttr(interface{ Sys() any }, *protocol.Attr) {}
