// Organization: Data in Peta
// Author: Arpana Shrivastva

package gui

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

type fakeApp struct{ did []string }

func (f *fakeApp) State() (any, error) { return map[string]string{"role": "test"}, nil }

func (f *fakeApp) Do(action string, args map[string]string) (string, error) {
	if action == "fail" {
		return "", errors.New("it failed")
	}
	f.did = append(f.did, action+":"+args["x"])
	return "done " + action, nil
}

func do(t *testing.T, h http.Handler, method, target, token, body string) (int, string) {
	t.Helper()
	r := httptest.NewRequest(method, target, strings.NewReader(body))
	if token != "" {
		r.Header.Set("X-Token", token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w.Code, w.Body.String()
}

func TestHandlerNeedsToken(t *testing.T) {
	app := &fakeApp{}
	h := NewHandler("Test <settings>", app, nil)
	if code, _ := do(t, h, "GET", "/", "", ""); code != http.StatusForbidden {
		t.Fatalf("page without token: %d", code)
	}
	code, body := do(t, h, "GET", "/?t="+h.Token(), "", "")
	if code != 200 || !strings.Contains(body, "Test &lt;settings&gt;") {
		t.Fatalf("page: %d", code)
	}
	if code, _ := do(t, h, "GET", "/api/state", "wrong", ""); code != http.StatusForbidden {
		t.Fatalf("state with wrong token: %d", code)
	}
	// The token in the URL does not open the API; only the header does.
	if code, _ := do(t, h, "GET", "/api/state?t="+h.Token(), "", ""); code != http.StatusForbidden {
		t.Fatalf("state with token in URL: %d", code)
	}
	code, body = do(t, h, "GET", "/api/state", h.Token(), "")
	if code != 200 || !strings.Contains(body, `"role":"test"`) {
		t.Fatalf("state: %d %s", code, body)
	}
	if code, _ := do(t, h, "GET", "/api/do", h.Token(), ""); code != http.StatusMethodNotAllowed {
		t.Fatalf("GET action: %d", code)
	}
	code, body = do(t, h, "POST", "/api/do", h.Token(), `{"action":"share","args":{"x":"1"}}`)
	if code != 200 || !strings.Contains(body, "done share") || len(app.did) != 1 || app.did[0] != "share:1" {
		t.Fatalf("action: %d %s %v", code, body, app.did)
	}
	code, body = do(t, h, "POST", "/api/do", h.Token(), `{"action":"fail"}`)
	var e struct{ Error string }
	json.Unmarshal([]byte(body), &e)
	if code != http.StatusUnprocessableEntity || e.Error != "it failed" {
		t.Fatalf("failing action: %d %s", code, body)
	}
}

func TestHandlerRejectsForeignHost(t *testing.T) {
	h := NewHandler("t", &fakeApp{}, nil)
	h.host = "127.0.0.1:5000"
	r := httptest.NewRequest("GET", "/?t="+h.Token(), nil)
	r.Host = "evil.example:5000"
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	if w.Code != http.StatusForbidden {
		t.Fatalf("foreign host: %d", w.Code)
	}
}

func TestServeQuitsWhenClosedOrIdle(t *testing.T) {
	urls := make(chan string, 1)
	done := make(chan error, 1)
	go func() {
		done <- Serve(context.Background(), Options{Title: "t", App: &fakeApp{}, Idle: 2 * time.Second,
			Open: func(u string) error { urls <- u; return nil }})
	}()
	var opened string
	select {
	case opened = <-urls:
	case <-time.After(5 * time.Second):
	}
	u, err := url.Parse(opened)
	if err != nil || u.Query().Get("t") == "" {
		t.Fatalf("opened %q", opened)
	}
	resp, err := http.Get(opened)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("page: %v %v", err, resp)
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
	req, _ := http.NewRequest("POST", "http://"+u.Host+"/api/quit", nil)
	req.Header.Set("X-Token", u.Query().Get("t"))
	if resp, err := http.DefaultClient.Do(req); err != nil || resp.StatusCode != http.StatusNoContent {
		t.Fatalf("quit: %v %v", err, resp)
	}
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("window server still running after quit")
	}
}
