// Organization: Data in Peta
// Author: Arpana Shrivastva

//go:build !windows

package mount

// NotifyDrive is only needed on Windows, where Explorer must be told about
// new drive letters.
func NotifyDrive(drive string, added bool) {}
