//go:build !linux && !windows

package diskstats

import (
	"errors"
	"runtime"
)

func Get(string) (Usage, error) {
	return Usage{}, errors.New("disk statistics not supported on " + runtime.GOOS)
}
