// Package bridge is a static store-and-forward bridge between two brokers, ActiveMQ's static network
// connector reduced to its core: every message that arrives on a local queue (or topic) is published to a
// destination on a remote broker, then acknowledged locally.
//
// It is an ordinary client of both brokers' REST APIs (gateway.Client at both ends), so authentication, ACLs and
// persistence on each side are the brokers' own. Delivery is at least once: if the remote accepts a message and
// the local acknowledgement then fails, the message is delivered twice. A topic is bridged through a durable
// subscription, so nothing is lost while the remote broker is down; a queue simply keeps its messages.
//
// Loops (A bridges to B, B bridges back to A) are cut by a hop counter in the message property x-kqm-hops: a
// message that has already crossed MaxHops bridges is dead-lettered instead of forwarded.
package bridge

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"time"

	gateway "github.com/kuetix/std-gateway"
)

const (
	HopsProp   = "x-kqm-hops"
	BridgeProp = "x-kqm-bridge"
)

// Dest is a destination: Kind "queue" or "topic".
type Dest struct {
	Kind string `json:"kind"`
	Name string `json:"name"`
}

// Remote is the broker messages are forwarded to.
type Remote struct {
	URL         string `json:"url"` // its REST base URL, e.g. http://eu-broker:8161
	User        string `json:"user"`
	Password    string `json:"password,omitempty"`    // prefer passwordEnv: config files get committed
	PasswordEnv string `json:"passwordEnv,omitempty"` // name of the environment variable holding it
	Kind        string `json:"kind,omitempty"`        // default: same as From
	Name        string `json:"name,omitempty"`        // default: same as From
}

// Config is one bridge. LocalUser logs in to this broker (default admin / KQM_ADMIN_PASSWORD).
type Config struct {
	Name             string `json:"name"`
	From             Dest   `json:"from"`
	To               Remote `json:"to"`
	LocalUser        string `json:"localUser,omitempty"`
	LocalPasswordEnv string `json:"localPasswordEnv,omitempty"`
	MaxHops          int    `json:"maxHops,omitempty"` // default 3
	Batch            int    `json:"batch,omitempty"`   // messages pulled at a time (default 10)
}

// Load reads a JSON array of Config from a file.
func Load(path string) ([]Config, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var cs []Config
	if err := json.Unmarshal(b, &cs); err != nil {
		return nil, fmt.Errorf("bridge: %s: %w", path, err)
	}
	return cs, nil
}

func (c *Config) normalise() error {
	if c.Name == "" {
		return fmt.Errorf("bridge: name is required")
	}
	c.From.Kind = strings.ToLower(c.From.Kind)
	if (c.From.Kind != "queue" && c.From.Kind != "topic") || c.From.Name == "" {
		return fmt.Errorf("bridge %s: from needs kind queue|topic and a name", c.Name)
	}
	if strings.ContainsAny(c.From.Name, "*>") && c.From.Kind == "queue" {
		return fmt.Errorf("bridge %s: a queue name has no wildcards", c.Name)
	}
	if c.To.URL == "" || c.To.User == "" {
		return fmt.Errorf("bridge %s: to.url and to.user are required", c.Name)
	}
	if c.To.Kind == "" {
		c.To.Kind = c.From.Kind
	}
	if c.To.Name == "" {
		if strings.ContainsAny(c.From.Name, "*>") {
			return fmt.Errorf("bridge %s: a wildcard source needs an explicit to.name", c.Name)
		}
		c.To.Name = c.From.Name
	}
	if c.LocalUser == "" {
		c.LocalUser = "admin"
	}
	if c.LocalPasswordEnv == "" {
		c.LocalPasswordEnv = "KQM_ADMIN_PASSWORD"
	}
	if c.MaxHops <= 0 {
		c.MaxHops = 3
	}
	if c.Batch <= 0 {
		c.Batch = 10
	}
	return nil
}

// Status is what the console shows.
type Status struct {
	Name      string `json:"name"`
	From      Dest   `json:"from"`
	To        Dest   `json:"to"`
	Remote    string `json:"remote"`
	State     string `json:"state"` // connecting | running | retrying | stopped
	Forwarded int64  `json:"forwarded"`
	Dropped   int64  `json:"dropped"` // dead-lettered for exceeding maxHops
	Failed    int64  `json:"failed"`
	LastError string `json:"lastError,omitempty"`
	LastAt    string `json:"lastAt,omitempty"`
}

type runner struct {
	cfg    Config
	local  *gateway.Client
	remote *gateway.Client
	mu     sync.Mutex
	st     Status
}

func (r *runner) set(f func(s *Status)) { r.mu.Lock(); f(&r.st); r.mu.Unlock() }
func (r *runner) status() Status        { r.mu.Lock(); defer r.mu.Unlock(); return r.st }

// Manager owns every bridge of this broker.
type Manager struct {
	mu      sync.Mutex
	runners []*runner
	cancel  context.CancelFunc
	wg      sync.WaitGroup
}

// Default is the process-wide manager, like gateway.Default.
var Default = &Manager{}

// Start runs the bridges. localBase is this broker's own REST URL (loopback) and secret the adapter secret.
// A second call replaces the first. A bad config is an error before anything starts.
func (m *Manager) Start(cfgs []Config, localBase, secret string) error {
	for i := range cfgs {
		if err := cfgs[i].normalise(); err != nil {
			return err
		}
	}
	m.Close()
	ctx, cancel := context.WithCancel(context.Background())
	m.mu.Lock()
	m.cancel = cancel
	m.runners = nil
	for _, c := range cfgs {
		local := gateway.NewClient(localBase)
		local.Secret = secret
		r := &runner{cfg: c, local: local, remote: gateway.NewClient(strings.TrimRight(c.To.URL, "/"))}
		r.st = Status{Name: c.Name, From: c.From, To: Dest{Kind: c.To.Kind, Name: c.To.Name}, Remote: c.To.URL, State: "connecting"}
		m.runners = append(m.runners, r)
		m.wg.Add(1)
		go func() { defer m.wg.Done(); r.run(ctx) }()
	}
	m.mu.Unlock()
	return nil
}

// List reports every bridge.
func (m *Manager) List() []Status {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]Status, 0, len(m.runners))
	for _, r := range m.runners {
		out = append(out, r.status())
	}
	return out
}

// Close stops every bridge. Unacknowledged messages stay on the local broker and are redelivered.
func (m *Manager) Close() {
	m.mu.Lock()
	cancel := m.cancel
	m.cancel = nil
	m.mu.Unlock()
	if cancel != nil {
		cancel()
		m.wg.Wait()
	}
}

func (r *runner) run(ctx context.Context) {
	backoff := time.Second
	for ctx.Err() == nil {
		err := r.session(ctx)
		if ctx.Err() != nil {
			break
		}
		r.set(func(s *Status) { s.State = "retrying"; s.LastError = fmt.Sprint(err); s.Failed++ })
		select {
		case <-ctx.Done():
		case <-time.After(backoff):
		}
		if backoff < 30*time.Second {
			backoff *= 2
		}
		if _, ok := err.(sessionWasUp); ok { // it ran for a while: restart the backoff
			backoff = time.Second
		}
	}
	r.set(func(s *Status) { s.State = "stopped" })
}

type sessionWasUp struct{ error }

func (r *runner) password(env, literal string) string {
	if literal != "" {
		return literal
	}
	return os.Getenv(env)
}

// session connects to both brokers and forwards until something fails or ctx ends.
func (r *runner) session(ctx context.Context) error {
	c := r.cfg
	r.set(func(s *Status) { s.State = "connecting" })
	peer := gateway.Peer{Remote: "bridge:" + c.Name, Protocol: "bridge", Agent: "kqm-bridge"}
	lconn, ltok, err := r.local.Open("bridge-"+c.Name, c.LocalUser, r.password(c.LocalPasswordEnv, ""), peer)
	if err != nil {
		return fmt.Errorf("local login: %w", err)
	}
	defer r.local.Close(lconn, ltok)
	// Subscribe to the local source first: a topic's durable subscription has to exist before the remote is
	// reachable, or messages published during a remote outage would be lost.
	opts := gateway.SubOpts{Prefetch: c.Batch}
	if c.From.Kind == "topic" {
		opts.Durable, opts.SubscriptionName = true, "bridge-"+c.Name // keeps collecting while the remote is down
	}
	sub, err := r.local.Subscribe(ltok, gateway.Destination{Kind: c.From.Kind, Name: c.From.Name}, opts)
	if err != nil {
		return fmt.Errorf("subscribe: %w", err)
	}
	if !opts.Durable { // a durable subscription must outlive this session: it is what collects while the remote is down
		defer r.local.Unsubscribe(ltok, sub)
	}
	rconn, rtok, err := r.remote.Open("bridge-"+c.Name, c.To.User, r.password(c.To.PasswordEnv, c.To.Password), peer)
	if err != nil {
		return fmt.Errorf("remote login: %w", err)
	}
	defer r.remote.Close(rconn, rtok)

	r.set(func(s *Status) { s.State = "running"; s.LastError = "" })

	to := gateway.Destination{Kind: c.To.Kind, Name: c.To.Name}
	lastKeep := time.Now()
	for ctx.Err() == nil {
		if time.Since(lastKeep) > 10*time.Second {
			if err := r.local.KeepAlive(lconn, ltok); err != nil {
				return fmt.Errorf("local keepalive: %w", err)
			}
			if err := r.remote.KeepAlive(rconn, rtok); err != nil {
				return fmt.Errorf("remote keepalive: %w", err)
			}
			lastKeep = time.Now()
		}
		msgs, err := r.local.Receive(ltok, sub, c.Batch)
		if err != nil {
			return fmt.Errorf("receive: %w", err)
		}
		if len(msgs) == 0 {
			select {
			case <-ctx.Done():
			case <-time.After(200 * time.Millisecond):
			}
			continue
		}
		for i, m := range msgs {
			if err := r.forward(ltok, rtok, sub, to, m); err != nil {
				// Give the rest of the batch back (nack = redeliver); the one that failed too.
				var ids []string
				for _, x := range msgs[i:] {
					ids = append(ids, x.ID)
				}
				_ = r.local.Ack(ltok, sub, ids, "nack")
				return sessionWasUp{err}
			}
		}
	}
	return ctx.Err()
}

func hopsOf(p map[string]interface{}) int {
	switch v := p[HopsProp].(type) {
	case float64:
		return int(v)
	case string:
		n := 0
		fmt.Sscanf(v, "%d", &n)
		return n
	}
	return 0
}

func (r *runner) forward(ltok, rtok, sub string, to gateway.Destination, m gateway.Message) error {
	hops := hopsOf(m.Properties)
	if hops >= r.cfg.MaxHops {
		r.set(func(s *Status) { s.Dropped++ })
		return r.local.Ack(ltok, sub, []string{m.ID}, "poison") // to the DLQ: a loop must be visible, not silent
	}
	props := map[string]interface{}{}
	for k, v := range m.Properties {
		props[k] = v
	}
	props[HopsProp] = hops + 1
	props[BridgeProp] = r.cfg.Name
	persistent := true
	if m.Persistent != nil {
		persistent = *m.Persistent
	}
	prio := 0
	if f, ok := m.Priority.(float64); ok {
		prio = int(f)
	}
	if _, err := r.remote.Send(rtok, to, gateway.SendOpts{Body: m.Body, Properties: props, Persistent: persistent, Priority: prio, CorrelationID: m.CorrelationID, ReplyTo: m.ReplyTo}); err != nil {
		return fmt.Errorf("send to remote: %w", err)
	}
	r.set(func(s *Status) { s.Forwarded++; s.LastAt = time.Now().UTC().Format(time.RFC3339) })
	if err := r.local.Ack(ltok, sub, []string{m.ID}, "ack"); err != nil {
		return fmt.Errorf("local ack (the message was already forwarded, so it will be delivered twice): %w", err)
	}
	return nil
}
