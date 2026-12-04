// Organization: Data in Peta
// Author: Arpana Shrivastva

//go:build !linux && !windows

package service

import (
	"context"
	"errors"
)

func hook(ctx context.Context, cancel context.CancelFunc) (context.Context, context.CancelFunc) {
	return ctx, cancel
}

var errUnsupported = errors.New("installing as a service is supported on Linux (systemd) and Windows")

func Install(Options) error        { return errUnsupported }
func Uninstall(string) error       { return errUnsupported }
func Status(string) string         { return "not supported on this system" }
func Restart(string) (bool, error) { return false, nil }
func LogHint(role string) string   { return "" }
