// Organization: Data in Peta
// Author: Arpana Shrivastva

package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"storage-tunnel/internal/config"
)

// Alert is one notification: a problem was raised or is resolved.
type Alert struct {
	Status  string    `json:"status"` // "raised", "resolved" or "test"
	Key     string    `json:"key"`
	Role    string    `json:"role"`
	ID      string    `json:"id"`
	Name    string    `json:"name"`
	Problem string    `json:"problem"`
	Since   time.Time `json:"since"`
	Server  string    `json:"server"`
	// Text is a one-line summary; Content repeats it for chat webhooks
	// that read that field (Slack and Teams use text, Discord content).
	Text    string `json:"text"`
	Content string `json:"content"`
}

// Alerter watches the directory's problems and sends an alert when one has
// lasted cfg.Delay, and again when it is resolved.
type Alerter struct {
	cfg    config.Alerts
	server string
	dir    func() Directory
	log    *slog.Logger
	http   *http.Client

	mu     sync.Mutex
	active map[string]*alertState

	queue  chan Alert
	sent   atomic.Uint64
	failed atomic.Uint64
}

type alertState struct {
	p        Problem
	first    time.Time
	sent     bool
	lastSent time.Time
}

type AlertStats struct{ Sent, Failed uint64 }

func NewAlerter(cfg config.Alerts, server string, dir func() Directory, log *slog.Logger) *Alerter {
	return &Alerter{cfg: cfg, server: server, dir: dir, log: log.With("component", "alerts"),
		http:   &http.Client{Timeout: 10 * time.Second},
		active: map[string]*alertState{}, queue: make(chan Alert, 256)}
}

func (a *Alerter) Stats() AlertStats { return AlertStats{a.sent.Load(), a.failed.Load()} }

// alertCheckInterval is how often problems are compared.
var alertCheckInterval = 10 * time.Second

// Run checks problems and delivers alerts until ctx ends.
func (a *Alerter) Run(ctx context.Context) {
	go a.deliverLoop(ctx)
	t := time.NewTicker(alertCheckInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-t.C:
			a.check(now)
		}
	}
}

func (a *Alerter) ignored(p Problem) bool {
	return slices.Contains(a.cfg.Ignore, p.Role) || slices.ContainsFunc(a.cfg.Ignore, func(s string) bool {
		return s != "" && strings.HasSuffix(p.Key, "/"+s)
	})
}

// check compares the current problems with the last ones and queues alerts.
func (a *Alerter) check(now time.Time) {
	current := map[string]Problem{}
	for _, p := range a.dir().Problems {
		if !a.ignored(p) {
			current[p.Key] = p
		}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for k, st := range a.active {
		if _, ok := current[k]; ok {
			continue
		}
		if st.sent {
			a.enqueue(a.alert("resolved", st.p, st.first))
		}
		delete(a.active, k)
	}
	for k, p := range current {
		st := a.active[k]
		if st == nil {
			st = &alertState{p: p, first: now}
			a.active[k] = st
		}
		st.p = p // the text may change (e.g. a growing clock difference)
		due := !st.sent && now.Sub(st.first) >= a.cfg.Delay
		again := st.sent && a.cfg.Repeat > 0 && now.Sub(st.lastSent) >= a.cfg.Repeat
		if due || again {
			st.sent, st.lastSent = true, now
			a.enqueue(a.alert("raised", p, st.first))
		}
	}
}

func (a *Alerter) alert(status string, p Problem, since time.Time) Alert {
	who := p.Role + " " + p.Name
	if p.Name == "" {
		who = p.Role + " " + p.ID
	}
	text := fmt.Sprintf("[storage-tunnel] %s: %s: %s", strings.ToUpper(status), who, p.Text)
	return Alert{Status: status, Key: p.Key, Role: p.Role, ID: p.ID, Name: p.Name, Problem: p.Text,
		Since: since, Server: a.server, Text: text, Content: text}
}

func (a *Alerter) enqueue(al Alert) {
	select {
	case a.queue <- al:
	default:
		a.failed.Add(1)
		a.log.Warn("alert queue full; dropping alert", "key", al.Key, "status", al.Status)
	}
}

func (a *Alerter) deliverLoop(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case al := <-a.queue:
			if err := a.Deliver(ctx, al); err != nil {
				a.failed.Add(1)
				a.log.Warn("alert not delivered", "key", al.Key, "status", al.Status, "err", err)
			} else {
				a.sent.Add(1)
				a.log.Info("alert sent", "key", al.Key, "status", al.Status, "problem", al.Problem)
			}
		}
	}
}

// Deliver sends one alert to the webhook and runs the command, retrying
// the webhook a few times.
func (a *Alerter) Deliver(ctx context.Context, al Alert) error {
	var errs []string
	if a.cfg.Webhook != "" {
		var err error
		for try := range 3 {
			if err = a.post(ctx, al); err == nil {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(try+1) * 2 * time.Second):
			}
		}
		if err != nil {
			errs = append(errs, "webhook: "+err.Error())
		}
	}
	if len(a.cfg.Command) > 0 {
		if err := a.run(ctx, al); err != nil {
			errs = append(errs, "command: "+err.Error())
		}
	}
	if len(errs) > 0 {
		return fmt.Errorf("%s", strings.Join(errs, "; "))
	}
	return nil
}

func (a *Alerter) post(ctx context.Context, al Alert) error {
	body, _ := json.Marshal(al)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, a.cfg.Webhook, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := a.http.Do(req)
	if err != nil {
		return err
	}
	resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %s", resp.Status)
	}
	return nil
}

func (a *Alerter) run(ctx context.Context, al Alert) error {
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, a.cfg.Command[0], a.cfg.Command[1:]...)
	cmd.Env = append(os.Environ(),
		"ST_ALERT_STATUS="+al.Status, "ST_ALERT_KEY="+al.Key, "ST_ALERT_ROLE="+al.Role,
		"ST_ALERT_ID="+al.ID, "ST_ALERT_NAME="+al.Name, "ST_ALERT_PROBLEM="+al.Problem,
		"ST_ALERT_SINCE="+al.Since.Format(time.RFC3339), "ST_ALERT_SERVER="+al.Server, "ST_ALERT_TEXT="+al.Text)
	out, err := cmd.CombinedOutput()
	if err != nil {
		return fmt.Errorf("%v: %s", err, strings.TrimSpace(string(out)))
	}
	return nil
}
