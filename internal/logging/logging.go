// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package logging builds the structured logger shared by all binaries.
//
// Everything at the configured level goes to stderr (the console or the
// service journal). Warnings and errors are also written to daily files,
// <dir>/<role>_YYYYMMDD.log, kept for a limited number of days.
package logging

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"strings"

	"storage-tunnel/internal/config"
)

// Discard returns a logger that drops everything.
func Discard() *slog.Logger { return slog.New(slog.DiscardHandler) }

func parseLevel(s string, def slog.Level) slog.Level {
	switch strings.ToLower(s) {
	case "debug":
		return slog.LevelDebug
	case "info":
		return slog.LevelInfo
	case "warn", "warning":
		return slog.LevelWarn
	case "error":
		return slog.LevelError
	}
	return def
}

func newHandler(w io.Writer, format string, level slog.Level) slog.Handler {
	opts := &slog.HandlerOptions{Level: level}
	if format == "json" {
		return slog.NewJSONHandler(w, opts)
	}
	return slog.NewTextHandler(w, opts)
}

type closers []io.Closer

func (c closers) Close() error {
	var errs []error
	for _, x := range c {
		errs = append(errs, x.Close())
	}
	return errors.Join(errs...)
}

// New returns a logger for role ("server", "storage" or "client") configured
// from c and sets it as the slog default. The closer releases log files.
func New(role string, c config.Log) (*slog.Logger, io.Closer, error) {
	handlers := []slog.Handler{newHandler(os.Stderr, c.Format, parseLevel(c.Level, slog.LevelInfo))}
	var cl closers

	if c.Dir != "-" {
		dir, err := usableDir(c.Dir)
		if err != nil {
			return nil, nil, err
		}
		if dir != c.Dir {
			fmt.Fprintf(os.Stderr, "note: cannot write logs to %s; using %s\n", c.Dir, dir)
		}
		d := newDaily(dir, role, c.KeepDays)
		handlers = append(handlers, newHandler(d, c.Format, parseLevel(c.FileLevel, slog.LevelWarn)))
		cl = append(cl, d)
	}
	if c.File != "" {
		f, err := os.OpenFile(c.File, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o640)
		if err != nil {
			return nil, nil, err
		}
		handlers = append(handlers, newHandler(f, c.Format, parseLevel(c.Level, slog.LevelInfo)))
		cl = append(cl, f)
	}

	l := slog.New(fanout(handlers))
	slog.SetDefault(l)
	return l, cl, nil
}

// usableDir returns dir if it can be created and written, otherwise a
// per-user fallback.
func usableDir(dir string) (string, error) {
	if writable(dir) {
		return dir, nil
	}
	home, err := os.UserHomeDir()
	if err != nil {
		return "", fmt.Errorf("log directory %s is not writable: %w", dir, err)
	}
	fb := filepath.Join(home, ".local", "state", "storage-tunnel", "logs")
	if os.PathSeparator == '\\' {
		if base, err := os.UserCacheDir(); err == nil {
			fb = filepath.Join(base, "storage-tunnel", "logs")
		}
	}
	if !writable(fb) {
		return "", fmt.Errorf("neither %s nor %s is writable", dir, fb)
	}
	return fb, nil
}

func writable(dir string) bool {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return false
	}
	f, err := os.CreateTemp(dir, ".write-test-*")
	if err != nil {
		return false
	}
	f.Close()
	os.Remove(f.Name())
	return true
}

// fanout sends each record to every handler that accepts its level.
type fanout []slog.Handler

func (f fanout) Enabled(ctx context.Context, l slog.Level) bool {
	for _, h := range f {
		if h.Enabled(ctx, l) {
			return true
		}
	}
	return false
}

func (f fanout) Handle(ctx context.Context, r slog.Record) error {
	var errs []error
	for _, h := range f {
		if h.Enabled(ctx, r.Level) {
			errs = append(errs, h.Handle(ctx, r.Clone()))
		}
	}
	return errors.Join(errs...)
}

func (f fanout) WithAttrs(attrs []slog.Attr) slog.Handler {
	out := make(fanout, len(f))
	for i, h := range f {
		out[i] = h.WithAttrs(attrs)
	}
	return out
}

func (f fanout) WithGroup(name string) slog.Handler {
	out := make(fanout, len(f))
	for i, h := range f {
		out[i] = h.WithGroup(name)
	}
	return out
}
