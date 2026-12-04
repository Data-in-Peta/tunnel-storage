// Organization: Data in Peta
// Author: Arpana Shrivastva

package mount

import (
	"os"
	"syscall"
	"unsafe"

	"golang.org/x/sys/windows"
)

var (
	shell32            = windows.NewLazySystemDLL("shell32.dll")
	user32             = windows.NewLazySystemDLL("user32.dll")
	procSHChangeNotify = shell32.NewProc("SHChangeNotify")
	procSendMessageTO  = user32.NewProc("SendMessageTimeoutW")
)

const (
	shcneDriveAdd     = 0x00000100
	shcneDriveRemoved = 0x00000080
	shcnfPathW        = 0x0005
	shcnfFlush        = 0x1000

	wmDeviceChange      = 0x0219
	dbtDeviceArrival    = 0x8000
	dbtDeviceRemoveDone = 0x8004
	dbtDevtypVolume     = 2
	hwndBroadcast       = 0xffff
	smtoAbortIfHung     = 0x0002
)

// NotifyDrive tells Explorer and other programs of this session that a
// drive letter ("R:") appeared or went away.
func NotifyDrive(drive string, added bool) {
	if !isDriveLetter(drive) {
		return
	}
	root, _ := syscall.UTF16PtrFromString(drive + `\`)
	event := uintptr(shcneDriveRemoved)
	if added {
		event = shcneDriveAdd
	}
	procSHChangeNotify.Call(event, shcnfPathW|shcnfFlush, uintptr(unsafe.Pointer(root)), 0)

	type devBroadcastVolume struct {
		size, devType, reserved, unitMask uint32
		flags                             uint16
	}
	v := devBroadcastVolume{devType: dbtDevtypVolume, unitMask: 1 << ((drive[0] | 0x20) - 'a')}
	v.size = uint32(unsafe.Sizeof(v))
	msg := uintptr(dbtDeviceRemoveDone)
	if added {
		msg = dbtDeviceArrival
	}
	var result uintptr
	procSendMessageTO.Call(hwndBroadcast, wmDeviceChange, msg, uintptr(unsafe.Pointer(&v)), smtoAbortIfHung, 2000, uintptr(unsafe.Pointer(&result)))
}

// announceDrive notifies every logged-in user. A service runs in session
// 0, whose messages do not reach the users' desktops, so it starts
// "<this program> notify-drive" in each active session instead.
func announceDrive(drive string, added bool) {
	var session uint32
	if windows.ProcessIdToSessionId(windows.GetCurrentProcessId(), &session) != nil || session != 0 {
		NotifyDrive(drive, added)
		return
	}
	exe, err := os.Executable()
	if err != nil {
		return
	}
	var sessions *windows.WTS_SESSION_INFO
	var count uint32
	if windows.WTSEnumerateSessions(0, 0, 1, &sessions, &count) != nil {
		return
	}
	defer windows.WTSFreeMemory(uintptr(unsafe.Pointer(sessions)))
	what := "removed"
	if added {
		what = "added"
	}
	cmd, _ := syscall.UTF16PtrFromString(syscall.EscapeArg(exe) + " notify-drive " + drive + " " + what)
	desktop, _ := syscall.UTF16PtrFromString(`winsta0\default`)
	for _, s := range unsafe.Slice(sessions, count) {
		if s.State != windows.WTSActive || s.SessionID == 0 {
			continue
		}
		var tok windows.Token
		if windows.WTSQueryUserToken(s.SessionID, &tok) != nil {
			continue
		}
		si := windows.StartupInfo{Desktop: desktop}
		si.Cb = uint32(unsafe.Sizeof(si))
		var pi windows.ProcessInformation
		if windows.CreateProcessAsUser(tok, nil, cmd, nil, nil, false, windows.CREATE_NO_WINDOW, nil, nil, &si, &pi) == nil {
			windows.CloseHandle(pi.Thread)
			windows.CloseHandle(pi.Process)
		}
		tok.Close()
	}
}
