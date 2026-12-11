package bridge

import "testing"

func TestNormaliseDefaultsAndErrors(t *testing.T) {
	c := Config{Name: "x", From: Dest{Kind: "Queue", Name: "orders"}, To: Remote{URL: "http://b:8161", User: "u"}}
	if err := c.normalise(); err != nil {
		t.Fatal(err)
	}
	if c.To.Kind != "queue" || c.To.Name != "orders" || c.MaxHops != 3 || c.LocalUser != "admin" || c.Batch != 10 {
		t.Fatalf("defaults not applied: %+v", c)
	}
	bad := []Config{
		{From: Dest{Kind: "queue", Name: "a"}, To: Remote{URL: "u", User: "u"}},              // no name
		{Name: "n", From: Dest{Kind: "stream", Name: "a"}, To: Remote{URL: "u", User: "u"}},  // bad kind
		{Name: "n", From: Dest{Kind: "queue", Name: "a.*"}, To: Remote{URL: "u", User: "u"}}, // wildcard queue
		{Name: "n", From: Dest{Kind: "topic", Name: "a.>"}, To: Remote{URL: "u", User: "u"}}, // wildcard needs to.name
		{Name: "n", From: Dest{Kind: "queue", Name: "a"}, To: Remote{URL: "", User: "u"}},    // no remote
	}
	for i, b := range bad {
		if err := b.normalise(); err == nil {
			t.Errorf("case %d: expected an error", i)
		}
	}
	w := Config{Name: "w", From: Dest{Kind: "topic", Name: "a.>"}, To: Remote{URL: "u", User: "u", Name: "all"}}
	if err := w.normalise(); err != nil {
		t.Fatalf("a wildcard topic with an explicit target is valid: %v", err)
	}
}

func TestHops(t *testing.T) {
	if hopsOf(nil) != 0 || hopsOf(map[string]interface{}{HopsProp: float64(2)}) != 2 || hopsOf(map[string]interface{}{HopsProp: "3"}) != 3 {
		t.Fatal("hop counter must read numbers and numeric strings, and default to 0")
	}
}
