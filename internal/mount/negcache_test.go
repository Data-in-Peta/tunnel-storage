// Organization: Data in Peta
// Author: Arpana Shrivastva

package mount

import (
	"testing"
	"time"
)

func TestNegativeCache(t *testing.T) {
	var c negCache
	if c.has("/desktop.ini") {
		t.Fatal("empty cache has an entry")
	}
	c.add("/desktop.ini")
	if !c.has("/desktop.ini") || c.has("/other") {
		t.Fatal("lookup wrong")
	}
	c.clear()
	if c.has("/desktop.ini") {
		t.Fatal("clear kept an entry")
	}
	c.add("/x")
	c.mu.Lock()
	c.missing["/x"] = time.Now().Add(-time.Millisecond)
	c.mu.Unlock()
	if c.has("/x") {
		t.Fatal("expired entry still reported")
	}
}
