// Organization: Data in Peta
// Author: Arpana Shrivastva

package relay

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"sort"
	"time"

	"storage-tunnel/internal/protocol"
	"storage-tunnel/internal/version"
)

// AgentStatus is one connected storage or client in the directory.
type AgentStatus struct {
	Session  uint64                    `json:"session"`
	ID       string                    `json:"id"`
	Name     string                    `json:"name"`
	OS       string                    `json:"os"`
	Version  string                    `json:"version"`
	Remote   string                    `json:"remote"`
	Since    time.Time                 `json:"since"`
	Healthy  bool                      `json:"healthy"`
	IdleMS   int64                     `json:"idle_ms"`
	Lanes    int                       `json:"connections"`
	BytesIn  uint64                    `json:"bytes_in"`
	BytesOut uint64                    `json:"bytes_out"`
	Encrypt  bool                      `json:"encrypt,omitempty"`
	Shares   []protocol.AnnouncedShare `json:"shares,omitempty"`
	Replicas []string                  `json:"replica_of,omitempty"` // replica tags
	Settings []string                  `json:"settings,omitempty"`
	Problems []string                  `json:"problems,omitempty"`
	// ClockSkewMS is how far the agent's clock is ahead of the server's.
	ClockSkewMS int64 `json:"clock_skew_ms,omitempty"`
}

// ReplicaStatus is one shared folder's replica ID and the storages keeping
// copies of it.
type ReplicaStatus struct {
	Tag         string          `json:"replica_tag"`
	Owner       string          `json:"owner"`
	OwnerOnline bool            `json:"owner_online"`
	Share       string          `json:"share"`
	ReadOnly    bool            `json:"read_only,omitempty"`
	Clients     int             `json:"clients"`
	Holders     []ReplicaHolder `json:"replicas"`
}

type ReplicaHolder struct {
	ID      string `json:"id"`
	Name    string `json:"name"`
	Healthy bool   `json:"healthy"`
}

type Directory struct {
	Version  string          `json:"server_version"`
	Time     time.Time       `json:"time"`
	Storages []AgentStatus   `json:"storages"`
	Clients  []AgentStatus   `json:"clients"`
	Replicas []ReplicaStatus `json:"replicas"`
	// Offline lists agents that were connected and have been gone for a
	// while.
	Offline []OfflineAgent `json:"offline"`
	// Problems combines what agents report with what the server sees.
	Problems []Problem `json:"problems"`
}

// Problem is one issue for monitoring and alerts. Key identifies it while
// it lasts, so a change of Text (e.g. a growing clock difference) is the
// same problem.
type Problem struct {
	Key  string `json:"key"`
	Role string `json:"role"` // "storage", "client" or "folder"
	ID   string `json:"id"`   // agent ID or replica tag
	Name string `json:"name"`
	Text string `json:"text"`
}

// MaxClockSkew is the clock difference from which an agent is reported.
const MaxClockSkew = 30 * time.Second

func (d *Directory) addProblems() {
	agent := func(role string, a AgentStatus) {
		for _, p := range a.Problems {
			d.Problems = append(d.Problems, Problem{Key: role + "/" + a.ID + "/" + p, Role: role, ID: a.ID, Name: a.Name, Text: p})
		}
		if !a.Healthy {
			d.Problems = append(d.Problems, Problem{Key: role + "/" + a.ID + "/silent", Role: role, ID: a.ID, Name: a.Name,
				Text: "not responding (connection silent)"})
		}
		if skew := time.Duration(a.ClockSkewMS) * time.Millisecond; skew >= MaxClockSkew || skew <= -MaxClockSkew {
			dir := "ahead of"
			if skew < 0 {
				dir, skew = "behind", -skew
			}
			d.Problems = append(d.Problems, Problem{Key: role + "/" + a.ID + "/clock", Role: role, ID: a.ID, Name: a.Name,
				Text: fmt.Sprintf("clock is %s %s the server; check NTP", skew.Round(time.Second), dir)})
		}
	}
	for _, a := range d.Storages {
		agent("storage", a)
	}
	for _, a := range d.Clients {
		agent("client", a)
	}
	for _, a := range d.Offline {
		d.Problems = append(d.Problems, Problem{Key: a.Role + "/" + a.ID + "/offline", Role: a.Role, ID: a.ID, Name: a.Name,
			Text: "offline since " + a.Since.Format("2006-01-02 15:04 MST")})
	}
	for _, r := range d.Replicas {
		if !r.OwnerOnline {
			d.Problems = append(d.Problems, Problem{Key: "folder/" + r.Tag + "/owner", Role: "folder", ID: r.Tag, Name: r.Share,
				Text: "the storage that owns this folder is offline (" + r.Owner + ")"})
		}
		for _, h := range r.Holders {
			if !h.Healthy {
				d.Problems = append(d.Problems, Problem{Key: "folder/" + r.Tag + "/replica/" + h.ID, Role: "folder", ID: r.Tag, Name: r.Share,
					Text: "replica " + h.Name + " is not responding; it gets no copies"})
			}
		}
	}
	sort.Slice(d.Problems, func(i, j int) bool { return d.Problems[i].Key < d.Problems[j].Key })
}

func statusOf(c Session) AgentStatus {
	return AgentStatus{Session: c.ID, ID: c.AgentID, Name: c.AgentName, OS: c.OS, Version: c.Version,
		Remote: c.Remote, Since: c.Since, Healthy: c.Healthy, IdleMS: c.Idle.Milliseconds(), Lanes: c.Lanes,
		BytesIn: c.BytesIn, BytesOut: c.BytesOut, Encrypt: c.Encrypt, Shares: c.Shares,
		Replicas: c.Replicas, Settings: c.Settings, Problems: c.Problems, ClockSkewMS: c.Skew.Milliseconds()}
}

// Directory returns a snapshot of every agent and replica set.
func (s *Server) Directory() Directory {
	d := Directory{Version: version.Version, Time: time.Now(), Storages: []AgentStatus{}, Clients: []AgentStatus{}, Replicas: []ReplicaStatus{}}
	for _, c := range s.Sessions() {
		if c.Role == protocol.RoleStorage {
			d.Storages = append(d.Storages, statusOf(c))
		} else {
			d.Clients = append(d.Clients, statusOf(c))
		}
	}
	s.replicaGrants.Range(func(r string, g *replicaGrant) bool {
		rs := ReplicaStatus{Tag: r, Owner: g.Owner, Share: g.Share, ReadOnly: g.ReadOnly, Clients: len(g.Clients), Holders: []ReplicaHolder{}}
		if owner, ok := s.storages.Load(g.Owner); ok {
			rs.OwnerOnline = owner.healthy()
		}
		holders, _ := s.holders.Load(r)
		for id := range holders {
			if st, ok := s.storages.Load(id); ok && st.config().Replicas.has(r) {
				rs.Holders = append(rs.Holders, ReplicaHolder{ID: id, Name: st.snapshotName(), Healthy: st.healthy()})
			}
		}
		sort.Slice(rs.Holders, func(i, j int) bool { return rs.Holders[i].ID < rs.Holders[j].ID })
		d.Replicas = append(d.Replicas, rs)
		return true
	})
	sort.Slice(d.Replicas, func(i, j int) bool { return d.Replicas[i].Tag < d.Replicas[j].Tag })
	d.Offline = s.offline.list(d.Time)
	if d.Offline == nil {
		d.Offline = []OfflineAgent{}
	}
	sort.Slice(d.Offline, func(i, j int) bool { return d.Offline[i].Since.Before(d.Offline[j].Since) })
	d.Problems = []Problem{}
	d.addProblems()
	return d
}

// ServeAdmin answers GET /v1/directory on ln until ctx is cancelled.
func (s *Server) ServeAdmin(ctx context.Context, ln net.Listener) error {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/directory", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		enc := json.NewEncoder(w)
		enc.SetIndent("", "  ")
		_ = enc.Encode(s.Directory())
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		writeMetrics(w, s.Directory(), s.alerter.Load())
	})
	hs := &http.Server{Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	stop := context.AfterFunc(ctx, func() { hs.Close() })
	defer stop()
	if err := hs.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}
