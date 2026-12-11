package gateway

import (
	"errors"
	"net"
	"testing"
)

type fake struct {
	up    bool
	conns int
	fail  error
}

func (f *fake) Listen(string) (net.Addr, error) {
	if f.fail != nil {
		return nil, f.fail
	}
	f.up = true
	return &net.TCPAddr{}, nil
}
func (f *fake) Close()     { f.up, f.conns = false, 0 }
func (f *fake) Conns() int { return f.conns }

func TestRegistryToggle(t *testing.T) {
	r := NewRegistry()
	r.AddFixed("rest", ":1")
	f := &fake{}
	if err := r.Add("stomp", ":2", f, true); err != nil || !f.up {
		t.Fatalf("enabled at add: %v up=%v", err, f.up)
	}
	f.conns = 3
	if l := r.List(); len(l) != 2 || l[1].Connections != 3 || !l[1].Enabled || !l[1].Toggleable || l[0].Toggleable {
		t.Fatalf("%+v", l)
	}
	if i, err := r.Set("stomp", false); err != nil || i.Enabled || f.up || i.Connections != 0 {
		t.Fatalf("off: %+v %v up=%v", i, err, f.up)
	}
	if i, err := r.Set("stomp", true); err != nil || !i.Enabled || !f.up {
		t.Fatalf("on again: %+v %v", i, err)
	}
	if _, err := r.Set("rest", false); err == nil {
		t.Fatal("rest must refuse to be switched off")
	}
	if _, err := r.Set("nope", true); err == nil {
		t.Fatal("unknown protocol must error")
	}
}

func TestRegistryPortInUseStaysOffAndReportsWhy(t *testing.T) {
	r := NewRegistry()
	f := &fake{fail: errors.New("address already in use")}
	_ = r.Add("amqp", ":3", f, false)
	i, err := r.Set("amqp", true)
	if err == nil || i.Enabled || i.Error == "" {
		t.Fatalf("a failed bind must leave it off with the reason: %+v %v", i, err)
	}
}
