// Organization: Data in Peta
// Author: Arpana Shrivastva

//go:build !windows

package storage

import (
	"errors"
	"syscall"

	"storage-tunnel/internal/protocol"
)

func osCode(err error) (protocol.ErrCode, bool) {
	var errno syscall.Errno
	if !errors.As(err, &errno) {
		return 0, false
	}
	switch errno {
	case syscall.ENOENT:
		return protocol.CodeNotExist, true
	case syscall.EEXIST:
		return protocol.CodeExist, true
	case syscall.EACCES, syscall.EPERM:
		return protocol.CodePermission, true
	case syscall.ENOTDIR:
		return protocol.CodeNotDir, true
	case syscall.EISDIR:
		return protocol.CodeIsDir, true
	case syscall.ENOTEMPTY:
		return protocol.CodeNotEmpty, true
	case syscall.EINVAL:
		return protocol.CodeInvalid, true
	case syscall.ENOSPC, syscall.EDQUOT:
		return protocol.CodeNoSpace, true
	case syscall.EROFS:
		return protocol.CodeReadOnly, true
	case syscall.EBADF:
		return protocol.CodeBadHandle, true
	case syscall.ENAMETOOLONG:
		return protocol.CodeNameTooLong, true
	case syscall.EXDEV:
		return protocol.CodeCrossDevice, true
	case syscall.EIO:
		return protocol.CodeIO, true
	}
	return 0, false
}
