// Organization: Data in Peta
// Author: Arpana Shrivastva

//go:build !linux && !windows

package mount

import (
	"errors"
	"runtime"
)

var errUnsupported = errors.New("mounting folders is not supported on " + runtime.GOOS + " yet; use the client commands (ls, put, get)")

func Supported() error { return errUnsupported }

type Mount struct{}

func New(Options) (*Mount, error) { return nil, errUnsupported }

func (*Mount) Unmount() error { return nil }
func (*Mount) Wait()          {}
