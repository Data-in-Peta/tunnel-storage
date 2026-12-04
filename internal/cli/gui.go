// Organization: Data in Peta
// Author: Arpana Shrivastva

package cli

import (
	"fmt"
	"runtime"

	"storage-tunnel/internal/gui"
)

// ServeGUI shows the settings window of prog until it is closed. On Windows
// it asks for administrator rights first (the settings and the service
// need them) by starting "prog gui args..." elevated.
func ServeGUI(prog, title string, app gui.App, args []string) error {
	if runtime.GOOS == "windows" && !gui.Elevated() {
		if err := gui.RunElevated(append([]string{"gui"}, args...)); err == nil {
			return nil
		}
		fmt.Println("Not running as administrator; changes may fail to save.")
	}
	gui.HideConsole()
	ctx, stop := SignalContext()
	defer stop()
	return gui.Serve(ctx, gui.Options{Title: title, App: app, Ready: func(url string) {
		fmt.Printf("%s settings window: %s\n(close the window or press Ctrl+C to stop)\n", prog, url)
	}})
}
