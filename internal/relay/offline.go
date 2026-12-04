// Organization: Data in Peta
// Author: Arpana Shrivastva

package relay

import (
	"sync"
	"time"

	"storage-tunnel/internal/protocol"
)

// An agent that announced itself and then disconnected is listed as
// offline: from offlineAfter on (short reconnects are normal) until it
// returns or forgetOffline has passed. The list lives in memory; after a
// server restart only agents seen since are known.
const (
	offlineAfter  = 2 * time.Minute
	forgetOffline = 7 * 24 * time.Hour
)

// OfflineAgent is an agent that was connected and is gone.
type OfflineAgent struct {
	Role  string    `json:"role"`
	ID    string    `json:"id"`
	Name  string    `json:"name"`
	Since time.Time `json:"since"`
}

type offlineList struct {
	mu    sync.Mutex
	gone  map[string]OfflineAgent // by role + "/" + ID
	after time.Duration           // 0 = offlineAfter, <0 = never report
}

func roleName(r protocol.Role) string {
	if r == protocol.RoleStorage {
		return "storage"
	}
	return "client"
}

// left records an agent whose last session ended.
func (o *offlineList) left(role protocol.Role, id, name string) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.gone == nil {
		o.gone = map[string]OfflineAgent{}
	}
	r := roleName(role)
	o.gone[r+"/"+id] = OfflineAgent{Role: r, ID: id, Name: name, Since: time.Now()}
}

func (o *offlineList) returned(role protocol.Role, id string) {
	o.mu.Lock()
	delete(o.gone, roleName(role)+"/"+id)
	o.mu.Unlock()
}

// list returns agents offline for at least offlineAfter and forgets old ones.
func (o *offlineList) list(now time.Time) []OfflineAgent {
	o.mu.Lock()
	defer o.mu.Unlock()
	after := o.after
	if after == 0 {
		after = offlineAfter
	}
	if after < 0 {
		clear(o.gone)
		return nil
	}
	var out []OfflineAgent
	for k, a := range o.gone {
		switch d := now.Sub(a.Since); {
		case d > forgetOffline:
			delete(o.gone, k)
		case d >= after:
			out = append(out, a)
		}
	}
	return out
}
