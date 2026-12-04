// Organization: Data in Peta
// Author: Arpana Shrivastva

//go:build !linux && !windows

package diskstats

// Filesystem is not implemented here; shared folders accept any disk.
func Filesystem(string) (string, error) { return "", nil }
