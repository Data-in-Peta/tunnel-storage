// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package version holds build metadata, overridden at link time with
// -ldflags "-X storage-tunnel/internal/version.Version=v1.2.3".
package version

import (
	"fmt"
	"runtime"
)

var (
	Version = "dev"
	Commit  = "none"
)

// Organization and Author of the software, shown in command headers, the
// settings windows and the build scripts.
const (
	Organization = "Data in Peta"
	Author       = "Arpana Shrivastva"
)

func String() string {
	return fmt.Sprintf("%s (commit %s, %s, %s/%s)", Version, Commit, runtime.Version(), runtime.GOOS, runtime.GOARCH)
}
