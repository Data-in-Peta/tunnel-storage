// Organization: Data in Peta
// Author: Arpana Shrivastva

package storage

import (
	"errors"
	"syscall"

	"storage-tunnel/internal/protocol"
)

// Win32 error codes (winerror.h).
const (
	errFileNotFound     = 2
	errPathNotFound     = 3
	errAccessDenied     = 5
	errInvalidHandle    = 6
	errNotSameDevice    = 17
	errWriteProtect     = 19
	errSharingViolation = 32
	errLockViolation    = 33
	errHandleDiskFull   = 39
	errFileExists       = 80
	errDiskFull         = 112
	errInvalidName      = 123
	errDirNotEmpty      = 145
	errAlreadyExists    = 183
	errFilenameTooLong  = 206
	errDirectory        = 267
)

func osCode(err error) (protocol.ErrCode, bool) {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return 0, false
	}
	switch errno {
	case errFileNotFound, errPathNotFound:
		return protocol.CodeNotExist, true
	case errFileExists, errAlreadyExists:
		return protocol.CodeExist, true
	case errAccessDenied, errSharingViolation, errLockViolation:
		return protocol.CodePermission, true
	case errDirectory:
		return protocol.CodeNotDir, true
	case errDirNotEmpty:
		return protocol.CodeNotEmpty, true
	case errInvalidName:
		return protocol.CodeInvalid, true
	case errDiskFull, errHandleDiskFull:
		return protocol.CodeNoSpace, true
	case errWriteProtect:
		return protocol.CodeReadOnly, true
	case errInvalidHandle:
		return protocol.CodeBadHandle, true
	case errFilenameTooLong:
		return protocol.CodeNameTooLong, true
	case errNotSameDevice:
		return protocol.CodeCrossDevice, true
	}
	return 0, false
}

func sysAttr(fi interface{ Sys() any }, a *protocol.Attr) {
	if d, ok := fi.Sys().(*syscall.Win32FileAttributeData); ok {
		a.ATime = d.LastAccessTime.Nanoseconds()
		a.CTime = d.CreationTime.Nanoseconds()
	}
}
