// Organization: Data in Peta
// Author: Arpana Shrivastva

// Package gui is the settings window of the client and storage programs: a
// small page served on the loopback interface and shown in an app window
// (Microsoft Edge on Windows) or the default browser.
//
// Only this machine can reach it, and every request must carry the random
// token from the URL the window was opened with.
package gui

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	_ "embed"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strings"
	"sync"
	"time"
)

//go:embed logo.svg
var logo []byte

//go:embed index.html
var page []byte

// App is the program behind the window.
type App interface {
	// State is shown in the window (marshalled to JSON).
	State() (any, error)
	// Do runs one action from the window and returns a message for it.
	Do(action string, args map[string]string) (string, error)
}

// Options configure Serve.
type Options struct {
	Title string
	App   App
	// Open shows url to the user; nil uses OpenWindow.
	Open func(url string) error
	// Idle closes the window's server when the page has not been seen
	// for this long (default 20s; the page checks in every 3s).
	Idle time.Duration
	// Ready is called with the URL once the server listens.
	Ready func(url string)
}

// Serve runs the window until it is closed, idle or ctx ends.
func Serve(ctx context.Context, o Options) error {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return err
	}
	if o.Idle == 0 {
		o.Idle = 20 * time.Second
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	h := NewHandler(o.Title, o.App, cancel)
	h.host = ln.Addr().String()
	srv := &http.Server{Handler: h, ReadHeaderTimeout: 10 * time.Second}
	go srv.Serve(ln)
	defer func() {
		// Let replies in flight (such as the one to /api/quit) finish.
		sctx, scancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer scancel()
		if srv.Shutdown(sctx) != nil {
			srv.Close()
		}
	}()

	url := fmt.Sprintf("http://%s/?t=%s", ln.Addr(), h.token)
	if o.Ready != nil {
		o.Ready(url)
	}
	open := o.Open
	if open == nil {
		open = OpenWindow
	}
	if err := open(url); err != nil {
		fmt.Printf("Open this address in a browser on this PC:\n  %s\n", url)
	}
	t := time.NewTicker(time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-t.C:
			// Wait longer for the first visit: a cold browser start is slow.
			idle := o.Idle
			if !h.seenAny() {
				idle = 2 * time.Minute
			}
			if h.idleFor() > idle {
				return nil
			}
		}
	}
}

// Handler serves the page and its API.
type Handler struct {
	title string
	app   App
	quit  func()
	token string
	host  string // expected Host header; "" accepts any (tests)

	mu       sync.Mutex
	actionMu sync.Mutex
	started  time.Time
	lastSeen time.Time
}

// NewHandler returns the page handler; quit is called when the user
// closes the window.
func NewHandler(title string, app App, quit func()) *Handler {
	b := make([]byte, 24)
	rand.Read(b)
	return &Handler{title: title, app: app, quit: quit, token: hex.EncodeToString(b), started: time.Now()}
}

// Token is the secret every request must carry.
func (h *Handler) Token() string { return h.token }

func (h *Handler) seen() {
	h.mu.Lock()
	h.lastSeen = time.Now()
	h.mu.Unlock()
}

func (h *Handler) seenAny() bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	return !h.lastSeen.IsZero()
}

func (h *Handler) idleFor() time.Duration {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.lastSeen.IsZero() {
		return time.Since(h.started)
	}
	return time.Since(h.lastSeen)
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// A foreign Host means a web page tries to reach us through a
	// rebound DNS name.
	if h.host != "" && r.Host != h.host {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Frame-Options", "DENY")
	w.Header().Set("Content-Security-Policy", "default-src 'self'; script-src 'unsafe-inline'; style-src 'unsafe-inline'; frame-ancestors 'none'")
	if r.URL.Path == "/logo.svg" && r.Method == http.MethodGet {
		// The Data in Peta logo is public: no token needed.
		w.Header().Set("Content-Type", "image/svg+xml")
		w.Write(logo)
		return
	}
	if r.URL.Path == "/" && r.Method == http.MethodGet {
		if !h.valid(r.URL.Query().Get("t")) {
			http.Error(w, "this window link has expired; open the settings again", http.StatusForbidden)
			return
		}
		h.seen()
		state := []byte("null")
		if st, err := h.app.State(); err == nil {
			if b, err := json.Marshal(st); err == nil {
				state = b // json.Marshal escapes <, > and & for HTML
			}
		}
		html := strings.Replace(string(page), "{{TITLE}}", htmlEscape(h.title), -1)
		html = strings.Replace(html, "{{STATE}}", string(state), 1)
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write([]byte(html))
		return
	}
	// The API needs the token in a header, which other web pages cannot
	// send to us (no CORS).
	if !strings.HasPrefix(r.URL.Path, "/api/") || !h.valid(r.Header.Get("X-Token")) {
		http.Error(w, "forbidden", http.StatusForbidden)
		return
	}
	h.seen()
	switch r.URL.Path {
	case "/api/ping":
		w.WriteHeader(http.StatusNoContent)
	case "/api/quit":
		w.WriteHeader(http.StatusNoContent)
		if h.quit != nil {
			go h.quit()
		}
	case "/api/state":
		st, err := h.app.State()
		reply(w, st, err)
	case "/api/do":
		if r.Method != http.MethodPost {
			http.Error(w, "POST only", http.StatusMethodNotAllowed)
			return
		}
		var req struct {
			Action string            `json:"action"`
			Args   map[string]string `json:"args"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil || req.Action == "" {
			reply(w, nil, errors.New("bad request"))
			return
		}
		if req.Args == nil {
			req.Args = map[string]string{}
		}
		h.actionMu.Lock()
		msg, err := h.app.Do(req.Action, req.Args)
		h.actionMu.Unlock()
		reply(w, map[string]string{"message": msg}, err)
	default:
		http.NotFound(w, r)
	}
}

func (h *Handler) valid(t string) bool {
	return t != "" && subtle.ConstantTimeCompare([]byte(t), []byte(h.token)) == 1
}

func reply(w http.ResponseWriter, v any, err error) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(http.StatusUnprocessableEntity)
		json.NewEncoder(w).Encode(map[string]string{"error": err.Error()})
		return
	}
	json.NewEncoder(w).Encode(v)
}

func htmlEscape(s string) string {
	return strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;", `"`, "&quot;").Replace(s)
}
