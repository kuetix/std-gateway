package stomp

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/kuetix/std-gateway"
)

// Server accepts STOMP connections and bridges them to the broker.
type Server struct {
	Broker *gateway.Client
	// Protocol is what the admin console shows for a connection ("stomp" by default).
	Protocol string

	mu     sync.Mutex
	ln     net.Listener
	conns  map[*session]struct{}
	closed bool
}

func (s *Server) protocol() string {
	if s.Protocol != "" {
		return s.Protocol
	}
	return "stomp"
}

func NewServer(b *gateway.Client) *Server {
	return &Server{Broker: b, conns: map[*session]struct{}{}}
}

// Listen binds addr and serves until Close. It returns the bound address.
func (s *Server) Listen(addr string) (net.Addr, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.ln = ln
	s.closed = false
	s.mu.Unlock()
	go s.serve(ln)
	return ln.Addr(), nil
}

func (s *Server) serve(ln net.Listener) {
	for {
		c, err := ln.Accept()
		if err != nil {
			return
		}
		if !s.start(c) {
			return
		}
	}
}

// start runs one session in its own goroutine; false when the server is closed.
func (s *Server) start(c net.Conn) bool {
	ss := newSession(s, c)
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		c.Close()
		return false
	}
	s.conns[ss] = struct{}{}
	s.mu.Unlock()
	go func() {
		ss.run()
		s.mu.Lock()
		delete(s.conns, ss)
		s.mu.Unlock()
	}()
	return true
}

// Serve runs one STOMP session over a connection somebody else accepted (the WebSocket
// listener) and returns when it ends. The session is dropped by Close like any other.
func (s *Server) Serve(c net.Conn) {
	ss := newSession(s, c)
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		c.Close()
		return
	}
	s.conns[ss] = struct{}{}
	s.mu.Unlock()
	ss.run()
	s.mu.Lock()
	delete(s.conns, ss)
	s.mu.Unlock()
}

// Open lets a wrapper listener (WebSocket) allow new sessions again after Close.
func (s *Server) Open() { s.mu.Lock(); s.closed = false; s.mu.Unlock() }

// Close stops accepting and drops every session (closing its broker connection).
func (s *Server) Close() {
	s.mu.Lock()
	s.closed = true
	if s.ln != nil {
		s.ln.Close()
	}
	all := make([]*session, 0, len(s.conns))
	for c := range s.conns {
		all = append(all, c)
	}
	s.mu.Unlock()
	for _, c := range all {
		c.conn.Close()
	}
}

type sub struct {
	id       string // client's subscription id
	brokerID string
	dest     gateway.Destination
	mode     string // auto | client | client-individual
	prefetch int
	stop     chan struct{}

	mu      sync.Mutex
	pending []string // delivered, not yet acked, in delivery order
}

type session struct {
	srv  *Server
	conn net.Conn
	rd   *bufio.Reader

	wmu sync.Mutex // serialises writes (pump goroutines + handler)

	version string
	esc     bool
	connID  string
	token   string
	user    string

	mu      sync.Mutex
	subs    map[string]*sub
	owner   map[string]*sub // broker message id -> sub, for ACK by message-id
	txs     map[string]string
	txAcks  map[string][]ackReq
	counter int
	done    chan struct{}
	once    sync.Once
}

type ackReq struct {
	s    *sub
	ids  []string
	kind string
}

func newSession(srv *Server, c net.Conn) *session {
	return &session{srv: srv, conn: c, rd: bufio.NewReader(c), subs: map[string]*sub{}, owner: map[string]*sub{},
		txs: map[string]string{}, txAcks: map[string][]ackReq{}, done: make(chan struct{})}
}

func (s *session) send(cmd string, h [][2]string, body []byte) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	_ = s.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	_, err := s.conn.Write(Encode(cmd, h, body, s.esc))
	return err
}

func (s *session) fail(msg string, receipt string) {
	h := [][2]string{{"message", msg}, {"content-type", "text/plain"}}
	if receipt != "" {
		h = append(h, [2]string{"receipt-id", receipt})
	}
	_ = s.send("ERROR", h, []byte(msg))
	s.shutdown()
}

func (s *session) shutdown() {
	s.once.Do(func() {
		close(s.done)
		s.mu.Lock()
		for _, sb := range s.subs {
			close(sb.stop)
		}
		txs := s.txs
		s.subs = map[string]*sub{}
		s.mu.Unlock()
		if s.token != "" {
			for _, tx := range txs { // an unfinished transaction never commits
				_ = s.srv.Broker.TxEnd(s.token, tx, false)
			}
			_ = s.srv.Broker.Close(s.connID, s.token)
		}
		s.conn.Close()
	})
}

func (s *session) run() {
	defer s.shutdown()
	// The first frame must be CONNECT/STOMP, within a deadline.
	_ = s.conn.SetReadDeadline(time.Now().Add(30 * time.Second))
	f, err := ReadFrame(s.rd, false)
	if err != nil {
		return
	}
	if f.Command != "CONNECT" && f.Command != "STOMP" {
		s.fail("expected CONNECT", "")
		return
	}
	if !s.connect(f) {
		return
	}
	_ = s.conn.SetReadDeadline(time.Time{})
	go s.keepalive()
	for {
		f, err := ReadFrame(s.rd, s.esc)
		if err != nil {
			return
		}
		if !s.handle(f) {
			return
		}
	}
}

func (s *session) keepalive() {
	t := time.NewTicker(60 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-s.done:
			return
		case <-t.C:
			_ = s.srv.Broker.KeepAlive(s.connID, s.token)
		}
	}
}

func (s *session) connect(f *Frame) bool {
	s.version = "1.0"
	for _, v := range strings.Split(f.Header("accept-version"), ",") {
		switch strings.TrimSpace(v) {
		case "1.2":
			s.version = "1.2"
		case "1.1":
			if s.version != "1.2" {
				s.version = "1.1"
			}
		}
	}
	s.esc = s.version != "1.0"
	cid := f.Header("client-id")
	if cid == "" {
		cid = fmt.Sprintf("stomp-%d", time.Now().UnixNano())
	}
	user, pass := f.Header("login"), f.Header("passcode")
	if user == "" {
		s.fail("login and passcode are required", f.Header("receipt"))
		return false
	}
	connID, token, err := s.srv.Broker.Open(cid, user, pass, gateway.Peer{Remote: s.conn.RemoteAddr().String(), Protocol: s.srv.protocol(), Agent: f.Header("client-id")})
	if err != nil {
		s.fail("authentication failed: "+err.Error(), f.Header("receipt"))
		return false
	}
	s.connID, s.token, s.user = connID, token, user
	h := [][2]string{{"version", s.version}, {"session", connID}, {"server", "kqm/0.1"}, {"heart-beat", "0,0"}}
	return s.send("CONNECTED", h, nil) == nil
}

func (s *session) receipt(f *Frame) {
	if r := f.Header("receipt"); r != "" {
		_ = s.send("RECEIPT", [][2]string{{"receipt-id", r}}, nil)
	}
}

// handle runs one frame; false ends the session.
func (s *session) handle(f *Frame) bool {
	var err error
	switch f.Command {
	case "SEND":
		err = s.onSend(f)
	case "SUBSCRIBE":
		err = s.onSubscribe(f)
	case "UNSUBSCRIBE":
		err = s.onUnsubscribe(f)
	case "ACK", "NACK":
		err = s.onAck(f)
	case "BEGIN":
		err = s.onBegin(f)
	case "COMMIT", "ABORT":
		err = s.onEnd(f)
	case "DISCONNECT":
		s.receipt(f)
		return false
	default:
		err = fmt.Errorf("unknown command %q", f.Command)
	}
	if err != nil {
		s.fail(err.Error(), f.Header("receipt"))
		return false
	}
	s.receipt(f)
	return true
}

// ParseDestination maps /queue/a.b and /topic/a.b to broker destinations.
func ParseDestination(d string) (gateway.Destination, error) {
	switch {
	case strings.HasPrefix(d, "/queue/"):
		return gateway.Destination{Kind: "queue", Name: d[len("/queue/"):]}, nil
	case strings.HasPrefix(d, "/topic/"):
		return gateway.Destination{Kind: "topic", Name: d[len("/topic/"):]}, nil
	}
	return gateway.Destination{}, fmt.Errorf("unsupported destination %q (use /queue/<name> or /topic/<name>)", d)
}

var reserved = map[string]bool{"destination": true, "content-type": true, "content-length": true, "receipt": true,
	"transaction": true, "persistent": true, "priority": true, "expires": true, "correlation-id": true, "reply-to": true}

func (s *session) onSend(f *Frame) error {
	dest, err := ParseDestination(f.Header("destination"))
	if err != nil {
		return err
	}
	o := gateway.SendOpts{
		// ActiveMQ's STOMP default is non-persistent unless persistent:true.
		Persistent:    f.Header("persistent") == "true",
		CorrelationID: f.Header("correlation-id"),
		ReplyTo:       f.Header("reply-to"),
		Properties:    map[string]interface{}{},
	}
	if p, e := strconv.Atoi(f.Header("priority")); e == nil {
		o.Priority = p
	}
	if x, e := strconv.ParseInt(f.Header("expires"), 10, 64); e == nil && x > 0 { // absolute ms, as ActiveMQ
		if ttl := x - time.Now().UnixMilli(); ttl > 0 {
			o.TTLMs = ttl
		} else {
			o.TTLMs = 1
		}
	}
	for k, v := range f.Headers {
		if !reserved[k] {
			o.Properties[k] = v
		}
	}
	if ct := f.Header("content-type"); ct != "" {
		o.Properties["content-type"] = ct
	}
	o.Body = decodeBody(f)
	if tx := f.Header("transaction"); tx != "" {
		s.mu.Lock()
		btx, ok := s.txs[tx]
		s.mu.Unlock()
		if !ok {
			return fmt.Errorf("unknown transaction %q", tx)
		}
		o.TransactionID = btx
	}
	if _, err := s.srv.Broker.Send(s.token, dest, o); err != nil {
		return err
	}
	return nil
}

// A JSON content-type body is stored parsed, so REST consumers and the admin
// console see structure; everything else is stored as text.
func decodeBody(f *Frame) interface{} {
	if strings.HasPrefix(f.Header("content-type"), "application/json") {
		var v interface{}
		if json.Unmarshal(f.Body, &v) == nil {
			return v
		}
	}
	return string(f.Body)
}

func (s *session) onSubscribe(f *Frame) error {
	id := f.Header("id")
	if id == "" {
		if s.version != "1.0" {
			return fmt.Errorf("SUBSCRIBE requires an id header")
		}
		id = "sub-" + f.Header("destination")
	}
	dest, err := ParseDestination(f.Header("destination"))
	if err != nil {
		return err
	}
	mode := f.Header("ack")
	if mode == "" {
		mode = "auto"
	}
	if mode != "auto" && mode != "client" && mode != "client-individual" {
		return fmt.Errorf("invalid ack mode %q", mode)
	}
	prefetch := 10
	if p, e := strconv.Atoi(f.Header("activemq.prefetchSize")); e == nil && p > 0 {
		prefetch = p
	}
	opt := gateway.SubOpts{Prefetch: prefetch}
	if n := f.Header("activemq.subscriptionName"); n != "" && dest.Kind == "topic" {
		opt.Durable, opt.SubscriptionName = true, n
	}
	s.mu.Lock()
	if _, dup := s.subs[id]; dup {
		s.mu.Unlock()
		return fmt.Errorf("duplicate subscription id %q", id)
	}
	s.mu.Unlock()
	bid, err := s.srv.Broker.Subscribe(s.token, dest, opt)
	if err != nil {
		return err
	}
	sb := &sub{id: id, brokerID: bid, dest: dest, mode: mode, prefetch: prefetch, stop: make(chan struct{})}
	s.mu.Lock()
	s.subs[id] = sb
	s.mu.Unlock()
	go s.pump(sb)
	return nil
}

func (s *session) onUnsubscribe(f *Frame) error {
	id := f.Header("id")
	s.mu.Lock()
	sb, ok := s.subs[id]
	if ok {
		delete(s.subs, id)
		close(sb.stop)
	}
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("unknown subscription %q", id)
	}
	return s.srv.Broker.Unsubscribe(s.token, sb.brokerID)
}

// pump turns the broker's pull dispatch into STOMP's push: poll the
// subscription, write MESSAGE frames, back off while it is empty.
func (s *session) pump(sb *sub) {
	idle := 25 * time.Millisecond
	for {
		select {
		case <-sb.stop:
			return
		case <-s.done:
			return
		default:
		}
		msgs, err := s.srv.Broker.Receive(s.token, sb.brokerID, sb.prefetch)
		if err != nil {
			if gateway.IsAuth(err) {
				s.fail("connection closed by broker: "+err.Error(), "")
				return
			}
			time.Sleep(time.Second)
			continue
		}
		if len(msgs) == 0 {
			select {
			case <-sb.stop:
				return
			case <-s.done:
				return
			case <-time.After(idle):
			}
			if idle < 250*time.Millisecond {
				idle *= 2
			}
			continue
		}
		idle = 25 * time.Millisecond
		for _, m := range msgs {
			if !s.deliver(sb, m) {
				return
			}
		}
	}
}

func (s *session) deliver(sb *sub, m gateway.Message) bool {
	prefix := "/" + m.Destination.Kind + "/"
	if m.Destination.Kind == "" {
		prefix = "/" + sb.dest.Kind + "/"
	}
	name := m.Destination.Name
	if name == "" {
		name = sb.dest.Name
	}
	body, ctype := encodeBody(m)
	h := [][2]string{
		{"subscription", sb.id},
		{"message-id", m.ID},
		{"destination", prefix + name},
		{"content-length", strconv.Itoa(len(body))},
	}
	if s.version == "1.2" {
		h = append(h, [2]string{"ack", m.ID})
	}
	if ctype != "" {
		h = append(h, [2]string{"content-type", ctype})
	}
	if m.CorrelationID != "" {
		h = append(h, [2]string{"correlation-id", m.CorrelationID})
	}
	if m.ReplyTo != "" {
		h = append(h, [2]string{"reply-to", m.ReplyTo})
	}
	if m.Redelivered {
		h = append(h, [2]string{"redelivered", "true"})
	}
	for k, v := range m.Properties {
		if k != "content-type" && !reserved[k] {
			h = append(h, [2]string{k, fmt.Sprint(v)})
		}
	}
	if sb.mode != "auto" {
		sb.mu.Lock()
		sb.pending = append(sb.pending, m.ID)
		sb.mu.Unlock()
		s.mu.Lock()
		s.owner[m.ID] = sb
		s.mu.Unlock()
	}
	if err := s.send("MESSAGE", h, body); err != nil {
		s.shutdown()
		return false
	}
	if sb.mode == "auto" {
		_ = s.srv.Broker.Ack(s.token, sb.brokerID, []string{m.ID}, "ack")
	}
	return true
}

func encodeBody(m gateway.Message) ([]byte, string) {
	ct, _ := m.Properties["content-type"].(string)
	if str, ok := m.Body.(string); ok {
		if ct == "" {
			ct = "text/plain"
		}
		return []byte(str), ct
	}
	b, _ := json.Marshal(m.Body)
	return b, "application/json"
}

func (s *session) onAck(f *Frame) error {
	kind := "ack"
	if f.Command == "NACK" {
		kind = "nack"
	}
	id := f.Header("id") // 1.2
	if id == "" {
		id = f.Header("message-id") // 1.0 / 1.1
	}
	if id == "" {
		return fmt.Errorf("%s requires an id (1.2) or message-id header", f.Command)
	}
	s.mu.Lock()
	sb := s.owner[id]
	if sb == nil {
		if sid := f.Header("subscription"); sid != "" {
			sb = s.subs[sid]
		}
	}
	s.mu.Unlock()
	if sb == nil {
		return fmt.Errorf("unknown message %q", id)
	}
	ids := []string{id}
	if sb.mode == "client" { // cumulative: everything delivered up to and including id
		sb.mu.Lock()
		for i, p := range sb.pending {
			if p == id {
				ids = append([]string(nil), sb.pending[:i+1]...)
				break
			}
		}
		sb.mu.Unlock()
	}
	req := ackReq{s: sb, ids: ids, kind: kind}
	if tx := f.Header("transaction"); tx != "" {
		s.mu.Lock()
		defer s.mu.Unlock()
		if _, ok := s.txs[tx]; !ok {
			return fmt.Errorf("unknown transaction %q", tx)
		}
		s.txAcks[tx] = append(s.txAcks[tx], req)
		return nil
	}
	return s.settle(req)
}

func (s *session) settle(r ackReq) error {
	if err := s.srv.Broker.Ack(s.token, r.s.brokerID, r.ids, r.kind); err != nil {
		return err
	}
	r.s.mu.Lock()
	drop := map[string]bool{}
	for _, id := range r.ids {
		drop[id] = true
	}
	kept := r.s.pending[:0]
	for _, p := range r.s.pending {
		if !drop[p] {
			kept = append(kept, p)
		}
	}
	r.s.pending = kept
	r.s.mu.Unlock()
	s.mu.Lock()
	for _, id := range r.ids {
		delete(s.owner, id)
	}
	s.mu.Unlock()
	return nil
}

func (s *session) onBegin(f *Frame) error {
	tx := f.Header("transaction")
	if tx == "" {
		return fmt.Errorf("BEGIN requires a transaction header")
	}
	s.mu.Lock()
	_, dup := s.txs[tx]
	s.mu.Unlock()
	if dup {
		return fmt.Errorf("transaction %q already started", tx)
	}
	bt, err := s.srv.Broker.TxBegin(s.token)
	if err != nil {
		return err
	}
	s.mu.Lock()
	s.txs[tx] = bt
	s.mu.Unlock()
	return nil
}

func (s *session) onEnd(f *Frame) error {
	tx := f.Header("transaction")
	s.mu.Lock()
	bt, ok := s.txs[tx]
	acks := s.txAcks[tx]
	delete(s.txs, tx)
	delete(s.txAcks, tx)
	s.mu.Unlock()
	if !ok {
		return fmt.Errorf("unknown transaction %q", tx)
	}
	commit := f.Command == "COMMIT"
	if err := s.srv.Broker.TxEnd(s.token, bt, commit); err != nil {
		return err
	}
	if commit { // acks inside a transaction take effect only on commit
		for _, a := range acks {
			if err := s.settle(a); err != nil {
				return err
			}
		}
	}
	return nil
}

// Conns reports how many connections are open.
func (s *Server) Conns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}
