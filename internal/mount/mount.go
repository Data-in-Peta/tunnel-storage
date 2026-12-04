// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package mount shows a storage's shared folder as a local partition: a
// FUSE file system on Linux, so normal tools (ls, cp, df, file managers)
// work on it. Size, used and free space come from the storage's disk.
package mount

import (
	"context"
	"errors"
	"io/fs"
	"log/slog"
	"syscall"

	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/transfer"
)

// Source returns the transfer pool of the folder's storage, or nil while
// the storage is offline.
type Source func() *transfer.Pool

type Options struct {
	Target   string // directory to mount on
	Share    string // folder name on the storage
	Volume   string // partition name shown to the user
	ReadOnly bool
	Source   Source
	Log      *slog.Logger
	// CoalesceWrites joins consecutive small writes into requests of up
	// to 1 MiB, and ReadAhead fetches ahead of sequential readers. Windows
	// sends small requests one at a time, so both are always on there.
	CoalesceWrites bool
	ReadAhead      bool
}

func (o Options) fileOptions() fileOptions {
	return fileOptions{coalesce: o.CoalesceWrites, readAhead: o.ReadAhead}
}

// errno maps a storage or transfer error to the local error number, so
// tools print the right message.
func errno(err error) syscall.Errno {
	if err == nil {
		return 0
	}
	var re *protocol.RemoteError
	if errors.As(err, &re) {
		switch re.Code {
		case protocol.CodeNotExist:
			return syscall.ENOENT
		case protocol.CodeExist:
			return syscall.EEXIST
		case protocol.CodePermission, protocol.CodeUnauthorized:
			return syscall.EACCES
		case protocol.CodeNotDir:
			return syscall.ENOTDIR
		case protocol.CodeIsDir:
			return syscall.EISDIR
		case protocol.CodeNotEmpty:
			return syscall.ENOTEMPTY
		case protocol.CodeInvalid:
			return syscall.EINVAL
		case protocol.CodeNoSpace:
			return syscall.ENOSPC
		case protocol.CodeReadOnly:
			return syscall.EROFS
		case protocol.CodeBadHandle:
			return syscall.EBADF
		case protocol.CodeNameTooLong:
			return syscall.ENAMETOOLONG
		case protocol.CodeCrossDevice:
			return syscall.EXDEV
		case protocol.CodeUnsupported:
			return syscall.ENOTSUP
		case protocol.CodeUnavailable:
			return syscall.EHOSTDOWN
		}
		return syscall.EIO
	}
	switch {
	case errors.Is(err, context.DeadlineExceeded):
		return syscall.ETIMEDOUT
	case errors.Is(err, context.Canceled):
		return syscall.EINTR
	case errors.Is(err, transfer.ErrClosed):
		return syscall.EHOSTDOWN
	case errors.Is(err, fs.ErrNotExist):
		return syscall.ENOENT
	}
	return syscall.EIO
}
