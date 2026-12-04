// Organization: Data in Peta
// Author: Arpana Shrivastva

package relay

import (
	"fmt"
	"io"
	"sort"
	"strconv"
	"strings"

	"storage-tunnel/internal/version"
)

// writeMetrics writes the directory in the Prometheus text format.
func writeMetrics(w io.Writer, d Directory, a *Alerter) {
	m := &metricWriter{w: w}
	m.help("storage_tunnel_build_info", "gauge", "Server version.")
	m.sample("storage_tunnel_build_info", 1, "version", version.Version)

	m.help("storage_tunnel_agents", "gauge", "Connected agents by role.")
	m.sample("storage_tunnel_agents", float64(len(d.Storages)), "role", "storage")
	m.sample("storage_tunnel_agents", float64(len(d.Clients)), "role", "client")

	agents := func(role string, list []AgentStatus, f func(AgentStatus) float64, name string) {
		for _, s := range list {
			m.sample(name, f(s), "role", role, "id", s.ID, "name", s.Name, "session", strconv.FormatUint(s.Session, 10))
		}
	}
	each := func(name, typ, help string, f func(AgentStatus) float64) {
		m.help(name, typ, help)
		agents("storage", d.Storages, f, name)
		agents("client", d.Clients, f, name)
	}
	each("storage_tunnel_agent_up", "gauge", "1 when the agent answers heartbeats, 0 when its connection is silent.",
		func(s AgentStatus) float64 { return b2f(s.Healthy) })
	each("storage_tunnel_agent_connections", "gauge", "TCP connections of the agent.",
		func(s AgentStatus) float64 { return float64(s.Lanes) })
	each("storage_tunnel_agent_received_bytes_total", "counter", "Bytes the server received from the agent in this session.",
		func(s AgentStatus) float64 { return float64(s.BytesIn) })
	each("storage_tunnel_agent_sent_bytes_total", "counter", "Bytes the server sent to the agent in this session.",
		func(s AgentStatus) float64 { return float64(s.BytesOut) })
	each("storage_tunnel_agent_clock_skew_seconds", "gauge", "How far the agent's clock is ahead of the server's.",
		func(s AgentStatus) float64 { return float64(s.ClockSkewMS) / 1000 })
	each("storage_tunnel_agent_problems", "gauge", "Problems the agent reports.",
		func(s AgentStatus) float64 { return float64(len(s.Problems)) })
	each("storage_tunnel_agent_connected_since_seconds", "gauge", "Unix time the agent connected.",
		func(s AgentStatus) float64 { return float64(s.Since.Unix()) })

	m.help("storage_tunnel_agent_offline_since_seconds", "gauge", "Unix time a known agent disconnected.")
	for _, o := range d.Offline {
		m.sample("storage_tunnel_agent_offline_since_seconds", float64(o.Since.Unix()), "role", o.Role, "id", o.ID, "name", o.Name)
	}

	m.help("storage_tunnel_folder_owner_up", "gauge", "1 when the storage owning a replicated folder is online.")
	for _, r := range d.Replicas {
		m.sample("storage_tunnel_folder_owner_up", b2f(r.OwnerOnline), "replica_tag", r.Tag, "share", r.Share, "owner", r.Owner)
	}
	m.help("storage_tunnel_folder_replicas", "gauge", "Replicas of a folder by state.")
	for _, r := range d.Replicas {
		up := 0
		for _, h := range r.Holders {
			if h.Healthy {
				up++
			}
		}
		m.sample("storage_tunnel_folder_replicas", float64(up), "replica_tag", r.Tag, "share", r.Share, "state", "up")
		m.sample("storage_tunnel_folder_replicas", float64(len(r.Holders)-up), "replica_tag", r.Tag, "share", r.Share, "state", "down")
	}

	m.help("storage_tunnel_problems", "gauge", "Current problems by role.")
	byRole := map[string]int{"storage": 0, "client": 0, "folder": 0}
	for _, p := range d.Problems {
		byRole[p.Role]++
	}
	roles := make([]string, 0, len(byRole))
	for r := range byRole {
		roles = append(roles, r)
	}
	sort.Strings(roles)
	for _, r := range roles {
		m.sample("storage_tunnel_problems", float64(byRole[r]), "role", r)
	}
	m.help("storage_tunnel_problem", "gauge", "One line per current problem (always 1).")
	for _, p := range d.Problems {
		m.sample("storage_tunnel_problem", 1, "role", p.Role, "id", p.ID, "name", p.Name, "text", p.Text)
	}

	if a != nil {
		st := a.Stats()
		m.help("storage_tunnel_alerts_sent_total", "counter", "Alert notifications delivered.")
		m.sample("storage_tunnel_alerts_sent_total", float64(st.Sent))
		m.help("storage_tunnel_alerts_failed_total", "counter", "Alert notifications that could not be delivered.")
		m.sample("storage_tunnel_alerts_failed_total", float64(st.Failed))
	}
}

type metricWriter struct{ w io.Writer }

func (m *metricWriter) help(name, typ, help string) {
	fmt.Fprintf(m.w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, typ)
}

// sample writes one value; labels are name, value pairs.
func (m *metricWriter) sample(name string, v float64, labels ...string) {
	var b strings.Builder
	b.WriteString(name)
	if len(labels) > 0 {
		b.WriteByte('{')
		for i := 0; i+1 < len(labels); i += 2 {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(labels[i])
			b.WriteString(`="`)
			b.WriteString(labelEscaper.Replace(labels[i+1]))
			b.WriteByte('"')
		}
		b.WriteByte('}')
	}
	fmt.Fprintf(m.w, "%s %s\n", b.String(), strconv.FormatFloat(v, 'g', -1, 64))
}

var labelEscaper = strings.NewReplacer(`\`, `\\`, `"`, `\"`, "\n", `\n`)

func b2f(b bool) float64 {
	if b {
		return 1
	}
	return 0
}
