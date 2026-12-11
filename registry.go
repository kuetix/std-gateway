package gateway

import (
	"fmt"
	"net"
	"sync"
)

// Listener is a protocol adapter that can be started and stopped at runtime.
// Close must drop the adapter's open connections and be restartable by Listen.
type Listener interface {
	Listen(addr string) (net.Addr, error)
	Close()
	Conns() int
}

// Info is one protocol as the admin console shows it.
type Info struct {
	Name        string `json:"name"`
	Address     string `json:"address"`
	Enabled     bool   `json:"enabled"`
	Toggleable  bool   `json:"toggleable"`
	Connections int    `json:"connections"`
	Error       string `json:"error,omitempty"`
}

type entry struct {
	info Info
	l    Listener
}

// Registry holds the broker's transport connectors (ActiveMQ's
// TransportConnector list) so they can be switched on and off.
type Registry struct {
	mu    sync.Mutex
	order []string
	m     map[string]*entry
}

func NewRegistry() *Registry { return &Registry{m: map[string]*entry{}} }

// Default is the process-wide registry the admin workflows act on.
var Default = NewRegistry()

// AddFixed lists a connector that cannot be switched off (the REST/HTTP API).
func (r *Registry) AddFixed(name, addr string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.order = append(r.order, name)
	r.m[name] = &entry{info: Info{Name: name, Address: addr, Enabled: true, Connections: -1}}
}

// Add registers a toggleable connector and starts it if enabled.
func (r *Registry) Add(name, addr string, l Listener, enabled bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	e := &entry{info: Info{Name: name, Address: addr, Toggleable: true}, l: l}
	r.order = append(r.order, name)
	r.m[name] = e
	if enabled {
		return r.start(e)
	}
	return nil
}

func (r *Registry) start(e *entry) error {
	addr, err := e.l.Listen(e.info.Address)
	if err != nil {
		e.info.Enabled, e.info.Error = false, err.Error()
		return err
	}
	e.info.Enabled, e.info.Error = true, ""
	_ = addr
	return nil
}

func (r *Registry) snapshot(e *entry) Info {
	i := e.info
	if e.l != nil && i.Enabled {
		i.Connections = e.l.Conns()
	} else if e.l != nil {
		i.Connections = 0
	}
	return i
}

func (r *Registry) List() []Info {
	r.mu.Lock()
	defer r.mu.Unlock()
	out := make([]Info, 0, len(r.order))
	for _, n := range r.order {
		out = append(out, r.snapshot(r.m[n]))
	}
	return out
}

// Set switches a connector on or off. Turning one off closes its open
// connections; turning it on binds its address again.
func (r *Registry) Set(name string, on bool) (Info, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.m[name]
	if !ok {
		return Info{}, fmt.Errorf("unknown protocol %q", name)
	}
	if e.l == nil {
		return r.snapshot(e), fmt.Errorf("%s is always on: the admin console and every other client use it", name)
	}
	switch {
	case on && !e.info.Enabled:
		if err := r.start(e); err != nil {
			return r.snapshot(e), err
		}
	case !on && e.info.Enabled:
		e.l.Close()
		e.info.Enabled, e.info.Error = false, ""
	}
	return r.snapshot(e), nil
}

// CloseAll stops every connector (shutdown).
func (r *Registry) CloseAll() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, e := range r.m {
		if e.l != nil && e.info.Enabled {
			e.l.Close()
			e.info.Enabled = false
		}
	}
}
