// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package cli provides the small subcommand dispatcher shared by the
// server, storage and client binaries.
package cli

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"runtime"
	"strings"
	"time"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/gui"
	"storage-tunnel/internal/service"
	"storage-tunnel/internal/update"
	"storage-tunnel/internal/version"
)

type Command struct {
	Name  string
	Usage string
	Run   func(args []string) error
}

// Main dispatches os.Args[1] to the matching command and exits.
func Main(prog, summary string, cmds []Command) {
	cmds = append(cmds, serviceCommands(prog)...)
	cmds = append(cmds, Command{
		Name:  "version",
		Usage: "print version information",
		Run: func([]string) error {
			Banner(os.Stdout, fmt.Sprintf("%s %s", prog, version.String()))
			return nil
		},
	})
	usage := func() {
		Banner(os.Stderr, fmt.Sprintf("%s - %s", prog, summary))
		fmt.Fprintf(os.Stderr, "\nUsage:\n  %s <command> [flags]\n\nCommands:\n", prog)
		for _, c := range cmds {
			if c.Usage == "" {
				continue // internal command
			}
			fmt.Fprintf(os.Stderr, "  %-10s %s\n", c.Name, c.Usage)
		}
		fmt.Fprintf(os.Stderr, "\nRun '%s <command> -h' for command flags.\n", prog)
	}
	if len(os.Args) < 2 && gui.OwnConsole() {
		// Double-clicked in Explorer: open the settings window.
		for _, c := range cmds {
			if c.Name == "gui" {
				os.Args = append(os.Args, "gui")
			}
		}
	}
	if len(os.Args) < 2 {
		usage()
		os.Exit(2)
	}
	name := os.Args[1]
	if name == "-h" || name == "--help" || name == "help" {
		usage()
		return
	}
	for _, c := range cmds {
		if c.Name == name {
			if err := c.Run(os.Args[2:]); err != nil {
				fmt.Fprintf(os.Stderr, "%s %s: %v\n", prog, name, err)
				if errors.Is(err, ErrRestart) {
					os.Exit(update.ExitCode)
				}
				os.Exit(1)
			}
			return
		}
	}
	fmt.Fprintf(os.Stderr, "%s: unknown command %q\n\n", prog, name)
	usage()
	os.Exit(2)
}

// Banner prints the Data in Peta logo and organization name above line,
// in the logo's teal when f is a terminal that shows colours.
func Banner(f *os.File, line string) {
	teal, bold, reset := "", "", ""
	if fi, err := f.Stat(); err == nil && fi.Mode()&os.ModeCharDevice != 0 &&
		runtime.GOOS != "windows" && os.Getenv("NO_COLOR") == "" && os.Getenv("TERM") != "dumb" {
		teal, bold, reset = "\x1b[1;38;2;0;216;202m", "\x1b[1m", "\x1b[0m"
	}
	fmt.Fprintf(f, "%s ╭──────╮%s\n", teal, reset)
	fmt.Fprintf(f, "%s │  DP  │%s  %s%s%s\n", teal, reset, bold, version.Organization, reset)
	fmt.Fprintf(f, "%s ╰──────╯%s  %s\n", teal, reset, line)
}

// Flags returns a FlagSet with the standard -config flag.
func Flags(prog, cmd, role string) (*flag.FlagSet, *string) {
	fs := flag.NewFlagSet(prog+" "+cmd, flag.ExitOnError)
	cfg := fs.String("config", config.DefaultPath(role), "path to config file")
	return fs, cfg
}

// Parse parses flags that may appear before, between or after positional
// arguments ("join CODE -path X" and "join -path X CODE" both work) and
// returns the positional arguments.
func Parse(fs *flag.FlagSet, args []string) []string {
	var pos []string
	for {
		fs.Parse(args)
		args = fs.Args()
		if len(args) == 0 {
			return pos
		}
		pos = append(pos, args[0])
		args = args[1:]
	}
}

// StringList is a repeatable flag: -client A -client B (commas also work).
type StringList []string

func (l *StringList) String() string { return strings.Join(*l, ",") }

func (l *StringList) Set(v string) error {
	for _, s := range strings.Split(v, ",") {
		if s = strings.TrimSpace(s); s != "" {
			*l = append(*l, s)
		}
	}
	return nil
}

// WatchFile calls onChange whenever path's modification time changes,
// checking every two seconds until ctx is cancelled.
func WatchFile(ctx context.Context, path string, onChange func()) {
	modTime := func() time.Time {
		if fi, err := os.Stat(path); err == nil {
			return fi.ModTime()
		}
		return time.Time{}
	}
	last := modTime()
	t := time.NewTicker(2 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if mt := modTime(); !mt.Equal(last) {
			last = mt
			onChange()
		}
	}
}

// WaitValid returns load(path) once it succeeds. While the config is
// incomplete (e.g. a freshly created default without a server address) it
// logs the problem and waits for the file to change, so a service keeps
// running instead of exiting and restarting.
func WaitValid[T any](ctx context.Context, path string, load func(string) (T, error), log *slog.Logger) (T, error) {
	cfg, err := load(path)
	if err == nil {
		return cfg, nil
	}
	log.Warn("config incomplete; waiting for it to be completed", "config", path, "problem", err)
	changed := make(chan struct{}, 1)
	wctx, cancel := context.WithCancel(ctx)
	defer cancel()
	go WatchFile(wctx, path, func() {
		select {
		case changed <- struct{}{}:
		default:
		}
	})
	for {
		select {
		case <-ctx.Done():
			var zero T
			return zero, ctx.Err()
		case <-changed:
		}
		if cfg, err = load(path); err == nil {
			log.Info("config completed", "config", path)
			return cfg, nil
		}
		log.Warn("config still incomplete", "config", path, "problem", err)
	}
}

// SignalContext is cancelled on Ctrl+C, SIGTERM or a service stop request.
func SignalContext() (context.Context, context.CancelFunc) {
	return service.Context()
}
