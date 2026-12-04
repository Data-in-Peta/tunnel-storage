// Organization: Data in Peta
// Author: Arpana Shrivastva

package direct

import (
	"slices"
	"testing"
	"time"
)

func TestRouteBacksOffAndRecovers(t *testing.T) {
	r := &Route{}
	if c := r.candidates(); c != nil {
		t.Fatalf("no addresses yet, got %v", c)
	}
	r.SetAddrs([]string{"a:1", "b:1"})
	r.succeeded("b:1")
	if got := r.candidates(); !slices.Equal(got, []string{"b:1", "a:1"}) {
		t.Fatalf("working address not first: %v", got)
	}
	if r.String() != "direct b:1" {
		t.Fatalf("String = %q", r.String())
	}

	r.failed(false)
	if r.String() != "relay" || r.candidates() != nil {
		t.Fatalf("after a failure: %q %v", r.String(), r.candidates())
	}
	if wait := time.Until(r.retryAt); wait < 29*time.Second || wait > 30*time.Second {
		t.Fatalf("first backoff %s", wait)
	}
	for range 10 {
		r.failed(false)
	}
	if wait := time.Until(r.retryAt); wait > 10*time.Minute {
		t.Fatalf("backoff not capped: %s", wait)
	}

	// New addresses (another network) are tried at once.
	r.SetAddrs([]string{"c:1"})
	if got := r.candidates(); !slices.Equal(got, []string{"c:1"}) {
		t.Fatalf("after new addresses: %v", got)
	}
	r.succeeded("c:1")
	r.SetAddrs(nil)
	if r.String() != "relay" || r.candidates() != nil {
		t.Fatalf("storage stopped announcing: %q %v", r.String(), r.candidates())
	}
}

func TestVirtualInterfacesAreSkipped(t *testing.T) {
	for _, n := range []string{"docker0", "br-1a2b", "veth12", "virbr0", "tailscale0"} {
		if !virtual(n) {
			t.Errorf("%s not skipped", n)
		}
	}
	for _, n := range []string{"eth0", "enp3s0", "wlan0", "Ethernet", "Wi-Fi"} {
		if virtual(n) {
			t.Errorf("%s skipped", n)
		}
	}
}
