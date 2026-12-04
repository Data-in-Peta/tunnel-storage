// Organization: Data in Peta
// Author: Arpana Shrivastva

package gui

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

// OpenWindow shows url as a separate app window in Microsoft Edge (no tabs
// or address bar), or in the default browser.
func OpenWindow(url string) error {
	for _, env := range []string{"ProgramFiles(x86)", "ProgramFiles", "LocalAppData"} {
		dir := os.Getenv(env)
		if dir == "" {
			continue
		}
		edge := filepath.Join(dir, "Microsoft", "Edge", "Application", "msedge.exe")
		if _, err := os.Stat(edge); err != nil {
			continue
		}
		cmd := exec.Command(edge, "--app="+url, "--window-size=1060,780", "--no-first-run")
		if cmd.Start() == nil {
			go cmd.Wait()
			return nil
		}
	}
	return exec.Command("rundll32", "url.dll,FileProtocolHandler", url).Start()
}

// Elevated reports whether the program runs as administrator, which
// changing the settings in ProgramData and the service needs.
func Elevated() bool {
	return windows.GetCurrentProcessToken().IsElevated()
}

// RunElevated starts this program again as administrator with args (the
// user confirms the UAC prompt) and returns once it started.
func RunElevated(args []string) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	quoted := make([]string, len(args))
	for i, a := range args {
		quoted[i] = syscall.EscapeArg(a)
	}
	verb, _ := windows.UTF16PtrFromString("runas")
	file, _ := windows.UTF16PtrFromString(exe)
	params, _ := windows.UTF16PtrFromString(strings.Join(quoted, " "))
	dir, _ := windows.UTF16PtrFromString(filepath.Dir(exe))
	return windows.ShellExecute(0, verb, file, params, dir, windows.SW_HIDE)
}

var (
	kernel32           = windows.NewLazySystemDLL("kernel32.dll")
	getConsoleProcList = kernel32.NewProc("GetConsoleProcessList")
	getConsoleWindow   = kernel32.NewProc("GetConsoleWindow")
	showWindow         = windows.NewLazySystemDLL("user32.dll").NewProc("ShowWindow")
)

// OwnConsole reports whether this program's console window was opened just
// for it, i.e. it was started from Explorer rather than a command prompt.
func OwnConsole() bool {
	if getConsoleProcList.Find() != nil {
		return false
	}
	var pids [4]uint32
	n, _, _ := getConsoleProcList.Call(uintptr(unsafe.Pointer(&pids[0])), uintptr(len(pids)))
	return n == 1
}

// HideConsole hides the console window of a program started from Explorer.
func HideConsole() {
	if !OwnConsole() {
		return
	}
	if hwnd, _, _ := getConsoleWindow.Call(); hwnd != 0 {
		showWindow.Call(hwnd, 0) // SW_HIDE
	}
}
