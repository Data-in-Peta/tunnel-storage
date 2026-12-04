// Organization: Data in Peta
// Author: Arpana Shrivastva

//go:build !windows

package gui

import (
	"errors"
	"os"
	"os/exec"
	"runtime"
)

// OpenWindow shows url in the default browser of the desktop session.
func OpenWindow(url string) error {
	name := "xdg-open"
	if runtime.GOOS == "darwin" {
		name = "open"
	}
	if os.Getenv("DISPLAY") == "" && os.Getenv("WAYLAND_DISPLAY") == "" && runtime.GOOS != "darwin" {
		return errors.New("no desktop session")
	}
	return exec.Command(name, url).Start()
}

// Elevated reports whether the program runs as root.
func Elevated() bool { return os.Geteuid() == 0 }

// RunElevated is not supported here; run the program with sudo instead.
func RunElevated([]string) error { return errors.New("run it with sudo") }

// OwnConsole is always false outside Windows.
func OwnConsole() bool { return false }

// HideConsole does nothing outside Windows.
func HideConsole() {}
