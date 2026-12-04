// Organization: Data in Peta
// Author: Arpana Shrivastva

package service

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"syscall"
	"time"

	"golang.org/x/sys/windows"
	"golang.org/x/sys/windows/svc"
	"golang.org/x/sys/windows/svc/mgr"
)

// supervisedEnv marks the agent process started by the service process.
const supervisedEnv = "STORAGE_TUNNEL_SUPERVISED"

// hook makes the service process a supervisor that runs the agent as a
// child process and never returns. The agent cannot be the service process
// itself: WinFsp's FUSE layer, which mounts the drives, takes over the
// service connection of the process it runs in. The child stops when its
// standard input is closed.
func hook(ctx context.Context, cancel context.CancelFunc) (context.Context, context.CancelFunc) {
	if os.Getenv(supervisedEnv) != "" {
		go func() {
			_, _ = io.Copy(io.Discard, os.Stdin)
			cancel()
		}()
		return ctx, cancel
	}
	if ok, err := svc.IsWindowsService(); err != nil || !ok {
		return ctx, cancel
	}
	_ = svc.Run("", &supervisor{})
	os.Exit(0)
	return ctx, cancel
}

type supervisor struct {
	mu    sync.Mutex
	stdin io.WriteCloser
	proc  *os.Process
}

func (s *supervisor) Execute(_ []string, req <-chan svc.ChangeRequest, status chan<- svc.Status) (bool, uint32) {
	stopping := make(chan struct{})
	done := make(chan struct{})
	updated := make(chan struct{})
	go func() {
		defer close(done)
		s.loop(stopping, updated)
	}()
	status <- svc.Status{State: svc.Running, Accepts: svc.AcceptStop | svc.AcceptShutdown}
	for {
		select {
		case <-updated:
			// The agent installed a new version. Ending as failed makes the
			// service manager's recovery start the service again, so the
			// supervisor runs the new version too.
			return true, updateExitCode
		case c, ok := <-req:
			if !ok {
				return false, 0
			}
			switch c.Cmd {
			case svc.Interrogate:
				status <- c.CurrentStatus
			case svc.Stop, svc.Shutdown:
				status <- svc.Status{State: svc.StopPending, WaitHint: 20000}
				close(stopping)
				s.stop()
				<-done
				return false, 0
			}
		}
	}
}

// updateExitCode matches update.ExitCode (an import would be circular).
const updateExitCode = 75

// loop runs the agent and restarts it 3 seconds after it exits; when it
// exits after installing an update, loop closes updated and returns.
func (s *supervisor) loop(stopping <-chan struct{}, updated chan<- struct{}) {
	exe, _ := os.Executable()
	for {
		cmd := exec.Command(exe, os.Args[1:]...)
		cmd.Env = append(os.Environ(), supervisedEnv+"=1")
		cmd.SysProcAttr = &syscall.SysProcAttr{HideWindow: true}
		in, err := cmd.StdinPipe()
		if err == nil {
			err = cmd.Start()
		}
		if err == nil {
			s.mu.Lock()
			s.stdin, s.proc = in, cmd.Process
			s.mu.Unlock()
			_ = cmd.Wait()
			s.mu.Lock()
			s.stdin, s.proc = nil, nil
			s.mu.Unlock()
			if cmd.ProcessState != nil && cmd.ProcessState.ExitCode() == updateExitCode {
				close(updated)
				return
			}
		}
		select {
		case <-stopping:
			return
		case <-time.After(3 * time.Second):
		}
	}
}

// stop asks the agent to stop (unmounting its drives) and kills it if it
// takes too long.
func (s *supervisor) stop() {
	s.mu.Lock()
	in, proc := s.stdin, s.proc
	s.mu.Unlock()
	if proc == nil {
		return
	}
	in.Close()
	exited := make(chan struct{})
	go func() {
		for {
			s.mu.Lock()
			gone := s.proc == nil
			s.mu.Unlock()
			if gone {
				close(exited)
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
	}()
	select {
	case <-exited:
	case <-time.After(15 * time.Second):
		_ = proc.Kill()
	}
}

func Install(o Options) error {
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	if exe, err = filepath.EvalSymlinks(exe); err != nil {
		return err
	}
	for _, d := range o.Dirs {
		if err := os.MkdirAll(d, 0o750); err != nil {
			return err
		}
	}
	m, err := mgr.Connect()
	if err != nil {
		return fmt.Errorf("cannot reach the service manager (run as Administrator): %w", err)
	}
	defer m.Disconnect()

	name := Name(o.Role)
	cfg := mgr.Config{
		DisplayName:      "storage-tunnel " + o.Role,
		Description:      "storage-tunnel " + o.Role + " agent; restarts automatically.",
		StartType:        mgr.StartAutomatic,
		DelayedAutoStart: true,
	}
	s, err := m.OpenService(name)
	if err == nil {
		cur, err := s.Config()
		if err != nil {
			s.Close()
			return err
		}
		cur.BinaryPathName = syscall.EscapeArg(exe) + " run -config " + syscall.EscapeArg(o.Config)
		cur.StartType, cur.DelayedAutoStart = cfg.StartType, cfg.DelayedAutoStart
		if err := s.UpdateConfig(cur); err != nil {
			s.Close()
			return err
		}
		if err := stop(s); err != nil {
			s.Close()
			return err
		}
	} else if s, err = m.CreateService(name, exe, cfg, "run", "-config", o.Config); err != nil {
		return err
	}
	defer s.Close()
	// Restart 3 seconds after any exit, forever.
	restart := mgr.RecoveryAction{Type: mgr.ServiceRestart, Delay: 3 * time.Second}
	if err := s.SetRecoveryActions([]mgr.RecoveryAction{restart, restart, restart}, 60); err != nil {
		return err
	}
	if err := s.SetRecoveryActionsOnNonCrashFailures(true); err != nil {
		return err
	}
	return s.Start()
}

// stop stops a running service and waits until it has stopped.
func stop(s *mgr.Service) error {
	st, err := s.Query()
	if err != nil {
		return err
	}
	if st.State == svc.Stopped {
		return nil
	}
	if _, err := s.Control(svc.Stop); err != nil && !errors.Is(err, windows.ERROR_SERVICE_NOT_ACTIVE) {
		return err
	}
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(300 * time.Millisecond) {
		if st, err = s.Query(); err != nil || st.State == svc.Stopped {
			return err
		}
	}
	return errors.New("service did not stop within 30s")
}

func Uninstall(role string) error {
	m, err := mgr.Connect()
	if err != nil {
		return fmt.Errorf("cannot reach the service manager (run as Administrator): %w", err)
	}
	defer m.Disconnect()
	s, err := m.OpenService(Name(role))
	if err != nil {
		return fmt.Errorf("service %s is not installed", Name(role))
	}
	defer s.Close()
	if err := stop(s); err != nil {
		return err
	}
	return s.Delete()
}

// Restart restarts the service if it is installed and running. It reports
// whether it did.
func Restart(role string) (bool, error) {
	m, err := mgr.Connect()
	if err != nil {
		return false, nil
	}
	defer m.Disconnect()
	s, err := m.OpenService(Name(role))
	if err != nil {
		return false, nil
	}
	defer s.Close()
	if st, err := s.Query(); err != nil || st.State != svc.Running {
		return false, nil
	}
	if err := stop(s); err != nil {
		return false, err
	}
	return true, s.Start()
}

func Status(role string) string {
	m, err := mgr.Connect()
	if err != nil {
		return "unknown (run as Administrator)"
	}
	defer m.Disconnect()
	s, err := m.OpenService(Name(role))
	if err != nil {
		return "not installed"
	}
	defer s.Close()
	st, err := s.Query()
	if err != nil {
		return "unknown"
	}
	state := map[svc.State]string{svc.Running: "running", svc.Stopped: "stopped", svc.StartPending: "starting",
		svc.StopPending: "stopping"}[st.State]
	if state == "" {
		state = fmt.Sprint(st.State)
	}
	return state + ", starts automatically at boot"
}

func LogHint(role string) string {
	return "log files in %ProgramData%\\storage-tunnel\\logs"
}
