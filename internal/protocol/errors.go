// Organization: Data in Peta
// Author: Arpana Shrivastva

package protocol

import (
	"errors"
	"fmt"
	"io/fs"
)

// ErrCode is a portable error code. The client maps it to the local errno
// (Linux/FUSE) or NTSTATUS (Windows/WinFsp), so OS tools print the right
// message ("No such file or directory", "Access is denied", ...).
type ErrCode uint32

const (
	CodeOK ErrCode = iota
	CodeUnknown
	CodeProtocol
	CodeUnauthorized
	CodeUnsupported
	CodeUnavailable
	CodeNotExist
	CodeExist
	CodePermission
	CodeNotDir
	CodeIsDir
	CodeNotEmpty
	CodeInvalid
	CodeIO
	CodeNoSpace
	CodeReadOnly
	CodeBadHandle
	CodeNameTooLong
	CodeCrossDevice
)

var codeNames = map[ErrCode]string{
	CodeOK:           "ok",
	CodeUnknown:      "unknown error",
	CodeProtocol:     "protocol error",
	CodeUnauthorized: "unauthorized",
	CodeUnsupported:  "operation not supported",
	CodeUnavailable:  "peer unavailable",
	CodeNotExist:     "no such file or directory",
	CodeExist:        "file exists",
	CodePermission:   "permission denied",
	CodeNotDir:       "not a directory",
	CodeIsDir:        "is a directory",
	CodeNotEmpty:     "directory not empty",
	CodeInvalid:      "invalid argument",
	CodeIO:           "input/output error",
	CodeNoSpace:      "no space left on device",
	CodeReadOnly:     "read-only file system",
	CodeBadHandle:    "bad file handle",
	CodeNameTooLong:  "file name too long",
	CodeCrossDevice:  "cross-device link",
}

func (c ErrCode) String() string {
	if s, ok := codeNames[c]; ok {
		return s
	}
	return fmt.Sprintf("error code %d", uint32(c))
}

// RemoteError is an error reported by the peer.
type RemoteError struct {
	Code    ErrCode
	Message string
}

func (e *RemoteError) Error() string {
	if e.Message == "" {
		return e.Code.String()
	}
	return e.Code.String() + ": " + e.Message
}

// Is lets callers use errors.Is(err, fs.ErrNotExist) on remote errors.
func (e *RemoteError) Is(target error) bool {
	switch target {
	case fs.ErrNotExist:
		return e.Code == CodeNotExist
	case fs.ErrExist:
		return e.Code == CodeExist
	case fs.ErrPermission:
		return e.Code == CodePermission || e.Code == CodeUnauthorized
	case fs.ErrInvalid:
		return e.Code == CodeInvalid
	}
	return false
}

func Errorf(code ErrCode, format string, args ...any) *RemoteError {
	return &RemoteError{Code: code, Message: fmt.Sprintf(format, args...)}
}

// ToError converts err into a wire *Error without repeating the code text.
func ToError(err error) *Error {
	var re *RemoteError
	if errors.As(err, &re) {
		return &Error{Code: re.Code, Message: re.Message}
	}
	return &Error{Code: CodeOf(err), Message: err.Error()}
}

// CodeOf extracts a code from err, falling back to generic fs sentinels.
// OS-specific errno mapping lives in the storage package.
func CodeOf(err error) ErrCode {
	var re *RemoteError
	switch {
	case err == nil:
		return CodeOK
	case errors.As(err, &re):
		return re.Code
	case errors.Is(err, fs.ErrNotExist):
		return CodeNotExist
	case errors.Is(err, fs.ErrExist):
		return CodeExist
	case errors.Is(err, fs.ErrPermission):
		return CodePermission
	case errors.Is(err, fs.ErrInvalid):
		return CodeInvalid
	}
	return CodeUnknown
}
