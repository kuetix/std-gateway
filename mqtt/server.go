// Package mqtt is an MQTT 3.1 / 3.1.1 adapter, as ActiveMQ's mqtt:// transport is: it parses packets and holds
// session state, and every decision (login, ACLs, routing, redelivery) is made by the broker's workflows
// through its REST API.
//
// Supported: CONNECT with user and password (required), PUBLISH and SUBSCRIBE at QoS 0, 1 and 2 on the way in,
// QoS 0 and 1 on the way out (a QoS 2 subscription is granted QoS 1), wildcard filters + and #, clean and
// persistent sessions (a persistent session is a durable topic subscription), keep-alive, UNSUBSCRIBE.
// Not supported: retained messages and the will message (both are accepted and ignored), MQTT 5.
// QoS 1 and 2 messages are stored persistent, QoS 0 messages are not.
package mqtt

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"strconv"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/kuetix/std-gateway"
)

type Server struct {
	Broker *gateway.Client

	mu     sync.Mutex
	ln     net.Listener
	conns  map[*session]struct{}
	closed bool
}

func NewServer(b *gateway.Client) *Server { return &Server{Broker: b, conns: map[*session]struct{}{}} }

func (s *Server) Listen(addr string) (net.Addr, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.ln, s.closed = ln, false
	s.mu.Unlock()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			ss := newSession(s, c)
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				c.Close()
				return
			}
			s.conns[ss] = struct{}{}
			s.mu.Unlock()
			go func() {
				ss.run()
				s.mu.Lock()
				delete(s.conns, ss)
				s.mu.Unlock()
			}()
		}
	}()
	return ln.Addr(), nil
}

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

func (s *Server) Conns() int { s.mu.Lock(); defer s.mu.Unlock(); return len(s.conns) }

type sub struct {
	filter   string // as the client wrote it
	brokerID string
	dest     gateway.Destination
	qos      byte // granted: 0 or 1
	stop     chan struct{}
}

type session struct {
	srv  *Server
	conn net.Conn
	rd   *bufio.Reader
	wmu  sync.Mutex

	clientID string
	clean    bool
	connID   string
	token    string
	keep     time.Duration

	mu       sync.Mutex
	subs     map[string]*sub
	inflight map[int]inflight // outbound QoS 1: packet id -> what to ack at the broker
	incoming map[int]bool     // inbound QoS 2 packet ids received, waiting for PUBREL
	nextID   int
	done     chan struct{}
	once     sync.Once
}

type inflight struct {
	s   *sub
	msg string
}

func newSession(srv *Server, c net.Conn) *session {
	return &session{srv: srv, conn: c, rd: bufio.NewReader(c), subs: map[string]*sub{}, inflight: map[int]inflight{},
		incoming: map[int]bool{}, done: make(chan struct{})}
}

func (s *session) write(b []byte) error {
	s.wmu.Lock()
	defer s.wmu.Unlock()
	_ = s.conn.SetWriteDeadline(time.Now().Add(10 * time.Second))
	_, err := s.conn.Write(b)
	return err
}

func (s *session) shutdown() {
	s.once.Do(func() {
		close(s.done)
		s.mu.Lock()
		for _, sb := range s.subs {
			close(sb.stop)
		}
		s.subs = map[string]*sub{}
		s.mu.Unlock()
		if s.token != "" {
			_ = s.srv.Broker.Close(s.connID, s.token) // non-durable subscriptions go with the connection
		}
		s.conn.Close()
	})
}

func (s *session) run() {
	defer s.shutdown()
	_ = s.conn.SetReadDeadline(time.Now().Add(30 * time.Second)) // the first packet must be CONNECT, soon
	p, err := readPacket(s.rd)
	if err != nil || p.typ != tConnect || !s.connect(p) {
		return
	}
	for {
		if s.keep > 0 {
			_ = s.conn.SetReadDeadline(time.Now().Add(s.keep * 3 / 2)) // the spec's 1.5 x keep-alive
		} else {
			_ = s.conn.SetReadDeadline(time.Time{})
		}
		p, err := readPacket(s.rd)
		if err != nil || !s.handle(p) {
			return
		}
	}
}

// CONNACK return codes.
const (
	rcOK         = 0
	rcProtocol   = 1
	rcIdentifier = 2
	rcBadLogin   = 4
)

func (s *session) connack(rc byte) bool { return s.write(encode(tConnack, 0, []byte{0, rc})) == nil }

func (s *session) connect(p *packet) bool {
	r := &reader{b: p.body}
	name := r.str()
	level := r.u8()
	flags := r.u8()
	keep := r.u16()
	cid := r.str()
	if r.err != nil || !((name == "MQTT" && level == 4) || (name == "MQIsdp" && level == 3)) {
		s.connack(rcProtocol)
		return false
	}
	if flags&0x04 != 0 { // will: parsed and ignored
		r.str()
		r.bytes()
	}
	var user, pass string
	if flags&0x80 != 0 {
		user = r.str()
	}
	if flags&0x40 != 0 {
		pass = r.str()
	}
	if r.err != nil {
		return false
	}
	s.clean = flags&0x02 != 0
	if cid == "" {
		if !s.clean { // the spec: an empty id needs a clean session
			s.connack(rcIdentifier)
			return false
		}
		cid = "mqtt-" + strconv.FormatInt(time.Now().UnixNano(), 36)
	}
	if user == "" { // the broker has no anonymous users
		s.connack(rcBadLogin)
		return false
	}
	connID, token, err := s.srv.Broker.Open(cid, user, pass, gateway.Peer{Remote: s.conn.RemoteAddr().String(), Protocol: "mqtt", Agent: cid})
	if err != nil {
		s.connack(rcBadLogin)
		return false
	}
	s.clientID, s.connID, s.token = cid, connID, token
	s.keep = time.Duration(keep) * time.Second
	return s.connack(rcOK)
}

func (s *session) handle(p *packet) bool {
	switch p.typ {
	case tPublish:
		return s.onPublish(p)
	case tPuback:
		return s.onPuback(p)
	case tPubrel:
		return s.onPubrel(p)
	case tSubscribe:
		return s.onSubscribe(p)
	case tUnsubscribe:
		return s.onUnsubscribe(p)
	case tPingreq:
		return s.write(encode(tPingresp, 0, nil)) == nil
	case tPubrec, tPubcomp: // only QoS 2 outbound uses these, and nothing is sent at QoS 2
		return true
	case tDisconnect:
		return false
	}
	return false // CONNECT again, or a packet only a server sends
}

func (s *session) onPublish(p *packet) bool {
	qos := (p.flags >> 1) & 3
	r := &reader{b: p.body}
	topic := r.str()
	id := 0
	if qos > 0 {
		id = r.u16()
	}
	if r.err != nil || qos == 3 {
		return false
	}
	payload := r.b
	name, ok := toBroker(topic, false)
	if !ok {
		return false // the spec: a malformed topic closes the connection
	}
	if qos == 2 {
		s.mu.Lock()
		dup := s.incoming[id]
		s.incoming[id] = true
		s.mu.Unlock()
		if dup { // a retransmission: already stored, just confirm again
			return s.write(encode(tPubrec, 0, u16(id))) == nil
		}
	}
	var body interface{} = string(payload)
	if !utf8.Valid(payload) {
		body = fmt.Sprintf("%x", payload) // binary has no text form here: hex, with a property saying so
	}
	props := map[string]interface{}{"mqtt-topic": topic}
	if !utf8.Valid(payload) {
		props["encoding"] = "hex"
	}
	var j interface{}
	if json.Unmarshal(payload, &j) == nil {
		if _, isObj := j.(map[string]interface{}); isObj {
			body = j // a JSON object is stored parsed, so REST consumers and the console see structure
		} else if _, isArr := j.([]interface{}); isArr {
			body = j
		}
	}
	_, err := s.srv.Broker.Send(s.token, gateway.Destination{Kind: "topic", Name: name}, gateway.SendOpts{Body: body, Persistent: qos > 0, Properties: props})
	if err != nil {
		if qos == 0 {
			return !gateway.IsAuth(err) // QoS 0 has no way to say no: drop it; a dead session ends the connection
		}
		s.mu.Lock()
		delete(s.incoming, id)
		s.mu.Unlock()
		return false // no ACK: the client resends on a new connection
	}
	switch qos {
	case 1:
		return s.write(encode(tPuback, 0, u16(id))) == nil
	case 2:
		return s.write(encode(tPubrec, 0, u16(id))) == nil
	}
	return true
}

func (s *session) onPubrel(p *packet) bool {
	r := &reader{b: p.body}
	id := r.u16()
	if r.err != nil {
		return false
	}
	s.mu.Lock()
	delete(s.incoming, id)
	s.mu.Unlock()
	return s.write(encode(tPubcomp, 0, u16(id))) == nil
}

func (s *session) onPuback(p *packet) bool {
	r := &reader{b: p.body}
	id := r.u16()
	if r.err != nil {
		return false
	}
	s.mu.Lock()
	in, ok := s.inflight[id]
	delete(s.inflight, id)
	s.mu.Unlock()
	if ok {
		_ = s.srv.Broker.Ack(s.token, in.s.brokerID, []string{in.msg}, "ack")
	}
	return true
}

func (s *session) onSubscribe(p *packet) bool {
	r := &reader{b: p.body}
	id := r.u16()
	var codes []byte
	for len(r.b) > 0 && r.err == nil {
		filter := r.str()
		qos := r.u8()
		if r.err != nil {
			return false
		}
		codes = append(codes, s.subscribe(filter, qos))
	}
	if r.err != nil || len(codes) == 0 {
		return false
	}
	return s.write(encode(tSuback, 0, append(u16(id), codes...))) == nil
}

// subscribe returns the SUBACK code: the granted QoS, or 0x80 for a failure.
func (s *session) subscribe(filter string, qos byte) byte {
	name, ok := toBroker(filter, true)
	if !ok || qos > 2 {
		return 0x80
	}
	granted := qos
	if granted > 1 {
		granted = 1
	}
	dest := gateway.Destination{Kind: "topic", Name: name}
	opt := gateway.SubOpts{Prefetch: 10}
	if !s.clean { // a persistent session keeps collecting while the client is away
		opt.Durable, opt.SubscriptionName = true, s.clientID+"/"+filter
	}
	s.mu.Lock()
	old := s.subs[filter]
	delete(s.subs, filter)
	s.mu.Unlock()
	if old != nil { // the spec: a repeated filter replaces the old subscription (and keeps its messages if durable)
		close(old.stop)
		if !opt.Durable {
			_ = s.srv.Broker.Unsubscribe(s.token, old.brokerID)
		}
	}
	bid, err := s.srv.Broker.Subscribe(s.token, dest, opt)
	if err != nil {
		return 0x80
	}
	sb := &sub{filter: filter, brokerID: bid, dest: dest, qos: granted, stop: make(chan struct{})}
	s.mu.Lock()
	s.subs[filter] = sb
	s.mu.Unlock()
	go s.pump(sb)
	return granted
}

func (s *session) onUnsubscribe(p *packet) bool {
	r := &reader{b: p.body}
	id := r.u16()
	for len(r.b) > 0 && r.err == nil {
		filter := r.str()
		s.mu.Lock()
		sb := s.subs[filter]
		delete(s.subs, filter)
		s.mu.Unlock()
		if sb != nil {
			close(sb.stop)
			_ = s.srv.Broker.Unsubscribe(s.token, sb.brokerID)
		}
	}
	if r.err != nil {
		return false
	}
	return s.write(encode(tUnsuback, 0, u16(id))) == nil
}

// pump turns the broker's pull dispatch into MQTT's push.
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
		msgs, err := s.srv.Broker.Receive(s.token, sb.brokerID, 10)
		if err != nil {
			if gateway.IsAuth(err) {
				s.shutdown()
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
				s.shutdown()
				return
			}
		}
	}
}

func (s *session) deliver(sb *sub, m gateway.Message) bool {
	name := m.Destination.Name
	if name == "" {
		name = sb.dest.Name
	}
	topic := fromBroker(name)
	var payload []byte
	if str, ok := m.Body.(string); ok {
		payload = []byte(str)
		if enc, _ := m.Properties["encoding"].(string); enc == "hex" {
			var b []byte
			if _, err := fmt.Sscanf(str, "%x", &b); err == nil {
				payload = b
			}
		}
	} else {
		payload, _ = json.Marshal(m.Body)
	}
	body := appendStr(nil, topic)
	flags := byte(0)
	id := 0
	if sb.qos == 1 {
		s.mu.Lock()
		for { // next free packet id, 1..65535
			s.nextID = s.nextID%65535 + 1
			if _, used := s.inflight[s.nextID]; !used {
				break
			}
		}
		id = s.nextID
		s.inflight[id] = inflight{s: sb, msg: m.ID}
		s.mu.Unlock()
		flags = 1 << 1
		body = append(body, u16(id)...)
	}
	if m.Redelivered {
		flags |= 1 << 3 // DUP
	}
	body = append(body, payload...)
	if err := s.write(encode(tPublish, flags, body)); err != nil {
		return false
	}
	if sb.qos == 0 { // nothing will confirm it: settle at the broker now
		_ = s.srv.Broker.Ack(s.token, sb.brokerID, []string{m.ID}, "ack")
	}
	return true
}
