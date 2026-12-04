// Organization: Data in Peta
// Author: Arpana Shrivastva

package relay

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"storage-tunnel/internal/config"
	"storage-tunnel/internal/protocol"
)

var quietLog = slog.New(slog.DiscardHandler)

func drain(a *Alerter) []Alert {
	var out []Alert
	for {
		select {
		case al := <-a.queue:
			out = append(out, al)
		default:
			return out
		}
	}
}

func TestAlertsWaitRaiseAndResolve(t *testing.T) {
	var mu sync.Mutex
	problems := []Problem{}
	dir := func() Directory {
		mu.Lock()
		defer mu.Unlock()
		return Directory{Problems: append([]Problem(nil), problems...)}
	}
	set := func(p ...Problem) { mu.Lock(); problems = p; mu.Unlock() }
	a := NewAlerter(config.Alerts{Webhook: "http://x", Delay: time.Minute, Ignore: []string{"client", "clock"}}, "relay:7443", dir, quietLog)

	t0 := time.Now()
	disk := Problem{Key: "storage/S1/disk 96% full", Role: "storage", ID: "S1", Name: "nas", Text: "disk 96% full"}
	set(disk,
		Problem{Key: "client/C1/offline", Role: "client", ID: "C1", Name: "laptop", Text: "offline"},
		Problem{Key: "storage/S2/clock", Role: "storage", ID: "S2", Name: "nas2", Text: "clock is 1m ahead"})
	a.check(t0)
	if got := drain(a); len(got) != 0 {
		t.Fatalf("alert before the delay: %+v", got)
	}
	a.check(t0.Add(61 * time.Second))
	got := drain(a)
	if len(got) != 1 || got[0].Status != "raised" || got[0].Key != disk.Key || !strings.Contains(got[0].Text, "RAISED: storage nas: disk 96% full") {
		t.Fatalf("raised: %+v", got)
	}
	a.check(t0.Add(2 * time.Minute))
	if got := drain(a); len(got) != 0 {
		t.Fatalf("sent twice without repeat: %+v", got)
	}

	// A problem that clears before the delay never alerts.
	flap := Problem{Key: "storage/S3/silent", Role: "storage", ID: "S3", Name: "nas3", Text: "not responding"}
	set(disk, flap)
	a.check(t0.Add(3 * time.Minute))
	set(disk)
	a.check(t0.Add(3*time.Minute + 10*time.Second))
	if got := drain(a); len(got) != 0 {
		t.Fatalf("flapping problem alerted: %+v", got)
	}

	set()
	a.check(t0.Add(4 * time.Minute))
	got = drain(a)
	if len(got) != 1 || got[0].Status != "resolved" || got[0].Key != disk.Key {
		t.Fatalf("resolved: %+v", got)
	}
}

func TestAlertsRepeat(t *testing.T) {
	p := Problem{Key: "folder/T/owner", Role: "folder", ID: "T", Name: "raw", Text: "owner offline"}
	a := NewAlerter(config.Alerts{Webhook: "http://x", Delay: time.Minute, Repeat: time.Hour}, "",
		func() Directory { return Directory{Problems: []Problem{p}} }, quietLog)
	t0 := time.Now()
	a.check(t0)
	a.check(t0.Add(time.Minute))
	a.check(t0.Add(30 * time.Minute))
	a.check(t0.Add(time.Minute + time.Hour))
	if got := drain(a); len(got) != 2 {
		t.Fatalf("want first alert and one repeat, got %d", len(got))
	}
}

func TestAlertDelivery(t *testing.T) {
	var mu sync.Mutex
	var bodies []Alert
	fails := 1
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		if fails > 0 {
			fails--
			http.Error(w, "busy", http.StatusServiceUnavailable)
			return
		}
		b, _ := io.ReadAll(r.Body)
		var al Alert
		json.Unmarshal(b, &al)
		bodies = append(bodies, al)
	}))
	defer srv.Close()
	cfg := config.Alerts{Webhook: srv.URL}
	out := filepath.Join(t.TempDir(), "alert.txt")
	if runtime.GOOS != "windows" {
		cfg.Command = []string{"sh", "-c", `printf '%s|%s|%s' "$ST_ALERT_STATUS" "$ST_ALERT_NAME" "$ST_ALERT_PROBLEM" > "$0"`, out}
	}
	a := NewAlerter(cfg, "relay", nil, quietLog)
	al := a.alert("raised", Problem{Key: "k", Role: "storage", ID: "S", Name: "nas", Text: "disk 99% full"}, time.Now())
	if err := a.Deliver(context.Background(), al); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	if len(bodies) != 1 || bodies[0].Problem != "disk 99% full" || bodies[0].Content != bodies[0].Text || bodies[0].Server != "relay" {
		t.Fatalf("webhook got %+v", bodies)
	}
	mu.Unlock()
	if cfg.Command != nil {
		b, _ := os.ReadFile(out)
		if string(b) != "raised|nas|disk 99% full" {
			t.Fatalf("command got %q", b)
		}
	}
}

func TestMetrics(t *testing.T) {
	d := Directory{
		Storages: []AgentStatus{{Session: 1, ID: "S1", Name: `nas "main"`, Healthy: true, Lanes: 8, BytesIn: 10, ClockSkewMS: 1500, Since: time.Unix(100, 0)}},
		Clients:  []AgentStatus{{Session: 2, ID: "C1", Name: "pc", Healthy: false}},
		Replicas: []ReplicaStatus{{Tag: "T", Share: "raw", Owner: "S1", OwnerOnline: true, Holders: []ReplicaHolder{{ID: "S2", Healthy: true}, {ID: "S3"}}}},
		Offline:  []OfflineAgent{{Role: "storage", ID: "S9", Name: "old", Since: time.Unix(200, 0)}},
		Problems: []Problem{{Key: "client/C1/silent", Role: "client", ID: "C1", Name: "pc", Text: "not responding"}},
	}
	var buf bytes.Buffer
	writeMetrics(&buf, d, nil)
	out := buf.String()
	for _, want := range []string{
		`storage_tunnel_agents{role="storage"} 1`,
		`storage_tunnel_agent_up{role="storage",id="S1",name="nas \"main\"",session="1"} 1`,
		`storage_tunnel_agent_up{role="client",id="C1",name="pc",session="2"} 0`,
		`storage_tunnel_agent_clock_skew_seconds{role="storage",id="S1",name="nas \"main\"",session="1"} 1.5`,
		`storage_tunnel_agent_offline_since_seconds{role="storage",id="S9",name="old"} 200`,
		`storage_tunnel_folder_replicas{replica_tag="T",share="raw",state="up"} 1`,
		`storage_tunnel_folder_replicas{replica_tag="T",share="raw",state="down"} 1`,
		`storage_tunnel_problems{role="client"} 1`,
		`storage_tunnel_problem{role="client",id="C1",name="pc",text="not responding"} 1`,
		"# TYPE storage_tunnel_agent_received_bytes_total counter",
	} {
		if !strings.Contains(out, want+"\n") && !strings.Contains(out, want) {
			t.Errorf("missing %s", want)
		}
	}
}

func TestOfflineList(t *testing.T) {
	var o offlineList
	o.left(protocol.RoleStorage, "S1", "nas")
	now := time.Now()
	if got := o.list(now); len(got) != 0 {
		t.Fatalf("listed before offlineAfter: %+v", got)
	}
	got := o.list(now.Add(offlineAfter + time.Second))
	if len(got) != 1 || got[0].ID != "S1" || got[0].Role != "storage" {
		t.Fatalf("list: %+v", got)
	}
	o.returned(protocol.RoleStorage, "S1")
	if got := o.list(now.Add(time.Hour)); len(got) != 0 {
		t.Fatalf("returned agent still offline: %+v", got)
	}
	o.left(protocol.RoleClient, "C1", "pc")
	if got := o.list(now.Add(forgetOffline + time.Hour)); len(got) != 0 || len(o.gone) != 0 {
		t.Fatalf("old entry not forgotten: %+v", got)
	}
}
