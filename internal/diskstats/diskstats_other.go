// Organization: Data in Peta
// Author: Arpana Shrivastva

//go:build !linux && !windows

package diskstats

import (
	"errors"
	"runtime"
)

func Get(string) (Usage, error) {
	return Usage{}, errors.New("disk statistics not supported on " + runtime.GOOS)
}
