package amqp

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"time"

	"github.com/kuetix/std-gateway"
)

const (
	maxFrameSize   = 512 * 1024
	maxMessageSize = 8 << 20
	sessionWindow  = 2048
	linkCredit     = 100
)

// Server accepts AMQP 1.0 connections (SASL PLAIN is mandatory) and bridges
// them to the broker.
type Server struct {
	Broker *gateway.Client

	mu     sync.Mutex
	ln     net.Listener
	conns  map[*conn]struct{}
	closed bool
}

func NewServer(b *gateway.Client) *Server { return &Server{Broker: b, conns: map[*conn]struct{}{}} }

func (s *Server) Listen(addr string) (net.Addr, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s.mu.Lock()
	s.ln = ln
	s.closed = false
	s.mu.Unlock()
	go func() {
		for {
			nc, err := ln.Accept()
			if err != nil {
				return
			}
			c := &conn{srv: s, nc: nc, rd: bufio.NewReader(nc), peerMax: 512, sessions: map[uint16]*session{}, done: make(chan struct{})}
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				nc.Close()
				return
			}
			s.conns[c] = struct{}{}
			s.mu.Unlock()
			go func() {
				c.run()
				s.mu.Lock()
				delete(s.conns, c)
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
	all := make([]*conn, 0, len(s.conns))
	for c := range s.conns {
		all = append(all, c)
	}
	s.mu.Unlock()
	for _, c := range all {
		c.nc.Close()
	}
}

type conn struct {
	srv *Server
	nc  net.Conn
	rd  *bufio.Reader

	wmu sync.Mutex

	peerMax  uint32
	peerIdle time.Duration
	connID   string
	token    string

	mu       sync.Mutex
	sessions map[uint16]*session // by channel (we reuse the peer's channel numbers)
	done     chan struct{}
	once     sync.Once
}

func (c *conn) write(typ byte, ch uint16, payload []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_ = c.nc.SetWriteDeadline(time.Now().Add(15 * time.Second))
	_, err := c.nc.Write(encodeFrame(typ, ch, payload))
	return err
}

func (c *conn) writeRaw(b []byte) error {
	c.wmu.Lock()
	defer c.wmu.Unlock()
	_ = c.nc.SetWriteDeadline(time.Now().Add(15 * time.Second))
	_, err := c.nc.Write(b)
	return err
}

func (c *conn) shutdown() {
	c.once.Do(func() {
		close(c.done)
		c.mu.Lock()
		ss := make([]*session, 0, len(c.sessions))
		for _, s := range c.sessions {
			ss = append(ss, s)
		}
		c.mu.Unlock()
		for _, s := range ss {
			s.teardown()
		}
		if c.token != "" {
			_ = c.srv.Broker.Close(c.connID, c.token)
		}
		c.nc.Close()
	})
}

// failConn sends close{error} and ends the connection.
func (c *conn) failConn(cond, desc string) {
	_ = c.write(frameAMQP, 0, perf(dClose, condition(cond, desc)))
	c.shutdown()
}

func (c *conn) run() {
	defer c.shutdown()
	defer func() {
		if r := recover(); r != nil { // a malformed peer must never take the broker down
			c.failConn("amqp:internal-error", fmt.Sprint("protocol error: ", r))
		}
	}()
	if !c.handshake() {
		return
	}
	_ = c.nc.SetReadDeadline(time.Time{})
	go c.background()
	for {
		f, err := readFrame(c.rd, maxFrameSize)
		if err != nil {
			return
		}
		if f.typ != frameAMQP {
			c.failConn("amqp:connection:framing-error", "unexpected frame type")
			return
		}
		if len(f.payload) == 0 {
			continue // heartbeat
		}
		if !c.dispatch(f) {
			return
		}
	}
}

// background sends heart-beats the peer asked for and keeps the broker
// connection record alive.
func (c *conn) background() {
	keep := time.NewTicker(60 * time.Second)
	defer keep.Stop()
	var beat <-chan time.Time
	if c.peerIdle > 0 {
		t := time.NewTicker(c.peerIdle / 2)
		defer t.Stop()
		beat = t.C
	}
	for {
		select {
		case <-c.done:
			return
		case <-keep.C:
			_ = c.srv.Broker.KeepAlive(c.connID, c.token)
		case <-beat:
			_ = c.write(frameAMQP, 0, nil)
		}
	}
}

func (c *conn) handshake() bool {
	_ = c.nc.SetReadDeadline(time.Now().Add(30 * time.Second))
	var h [8]byte
	if _, err := readFull(c.rd, h[:]); err != nil {
		return false
	}
	if !bytes.Equal(h[:], hdrSASL) {
		// Authentication is mandatory: tell the peer which protocol we speak.
		_ = c.writeRaw(hdrSASL)
		return false
	}
	if c.writeRaw(hdrSASL) != nil ||
		c.write(frameSASL, 0, perf(dSaslMechanisms, Array{Symbol("PLAIN")})) != nil {
		return false
	}
	f, err := readFrame(c.rd, 4096)
	if err != nil || f.typ != frameSASL {
		return false
	}
	desc, fl, _, err := parsePerf(f.payload)
	if err != nil || desc != dSaslInit {
		return false
	}
	user, pass, ok := parsePlain(at(fl, 1))
	if asStr(at(fl, 0)) != "PLAIN" || !ok {
		_ = c.write(frameSASL, 0, perf(dSaslOutcome, uint8(1)))
		return false
	}
	// SASL happens before the open frame names the container, so credentials are
	// verified here and the real broker connection is opened (under the
	// container-id) once open arrives.
	if id, tok, err := c.srv.Broker.Open("amqp-auth", user, pass, c.peer("")); err != nil {
		code := uint8(1)
		if !gateway.IsAuth(err) {
			code = 4
		}
		_ = c.write(frameSASL, 0, perf(dSaslOutcome, code))
		return false
	} else {
		_ = c.srv.Broker.Close(id, tok)
	}
	if c.write(frameSASL, 0, perf(dSaslOutcome, uint8(0))) != nil {
		return false
	}
	if _, err := readFull(c.rd, h[:]); err != nil || !bytes.Equal(h[:], hdrAMQP) {
		return false
	}
	if c.writeRaw(hdrAMQP) != nil {
		return false
	}
	f, err = readFrame(c.rd, maxFrameSize)
	if err != nil || f.typ != frameAMQP {
		return false
	}
	desc, fl, _, err = parsePerf(f.payload)
	if err != nil || desc != dOpen {
		c.failConn("amqp:connection:framing-error", "expected open")
		return false
	}
	cid := asStr(at(fl, 0))
	if cid == "" {
		c.failConn("amqp:invalid-field", "container-id is required")
		return false
	}
	if mf := uintOr(at(fl, 2), 0); mf >= 512 && mf < uint64(maxFrameSize) {
		c.peerMax = uint32(mf)
	} else if mf >= uint64(maxFrameSize) {
		c.peerMax = maxFrameSize
	}
	c.peerIdle = time.Duration(uintOr(at(fl, 4), 0)) * time.Millisecond
	c.connID, c.token, err = c.srv.Broker.Open(cid, user, pass, c.peer(cid))
	if err != nil {
		c.failConn("amqp:unauthorized-access", err.Error())
		return false
	}
	props := map[interface{}]interface{}{Symbol("product"): "kqm", Symbol("version"): "0.1"}
	return c.write(frameAMQP, 0, perf(dOpen, "kqm", nil, uint32(maxFrameSize), uint16(255), nil, nil, nil, nil, nil, props)) == nil
}

func (c *conn) peer(agent string) gateway.Peer {
	return gateway.Peer{Remote: c.nc.RemoteAddr().String(), Protocol: "amqp", Agent: agent}
}

func readFull(r *bufio.Reader, b []byte) (int, error) {
	n := 0
	for n < len(b) {
		m, err := r.Read(b[n:])
		n += m
		if err != nil {
			return n, err
		}
	}
	return n, nil
}

// parsePlain decodes the SASL PLAIN initial response: [authzid] NUL authcid NUL passwd.
func parsePlain(v interface{}) (user, pass string, ok bool) {
	b, isBytes := v.([]byte)
	if !isBytes {
		return "", "", false
	}
	parts := bytes.Split(b, []byte{0})
	if len(parts) != 3 || len(parts[1]) == 0 {
		return "", "", false
	}
	return string(parts[1]), string(parts[2]), true
}

func (c *conn) session(ch uint16) *session {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sessions[ch]
}

func (c *conn) dispatch(f *frame) bool {
	desc, fl, rest, err := parsePerf(f.payload)
	if err != nil {
		c.failConn("amqp:decode-error", err.Error())
		return false
	}
	switch desc {
	case dClose:
		_ = c.write(frameAMQP, 0, perf(dClose))
		return false
	case dOpen:
		c.failConn("amqp:illegal-state", "open already received")
		return false
	case dBegin:
		c.mu.Lock()
		if _, dup := c.sessions[f.channel]; dup {
			c.mu.Unlock()
			c.failConn("amqp:illegal-state", "channel already in use")
			return false
		}
		s := newSession(c, f.channel, fl)
		c.sessions[f.channel] = s
		c.mu.Unlock()
		s.begun()
		return true
	}
	s := c.session(f.channel)
	if s == nil {
		c.failConn("amqp:connection:framing-error", "frame on an unbegun channel")
		return false
	}
	switch desc {
	case dAttach:
		s.onAttach(fl)
	case dFlow:
		s.onFlow(fl)
	case dTransfer:
		s.onTransfer(fl, rest)
	case dDisposition:
		s.onDisposition(fl)
	case dDetach:
		s.onDetach(fl)
	case dEnd:
		s.teardown()
		_ = c.write(frameAMQP, f.channel, perf(dEnd))
		c.mu.Lock()
		delete(c.sessions, f.channel)
		c.mu.Unlock()
	default:
		c.failConn("amqp:not-implemented", fmt.Sprintf("performative 0x%x", desc))
		return false
	}
	return true
}

// ---------------------------------------------------------------- session

type unsettled struct {
	l     *link
	msgID string
}

type session struct {
	c  *conn
	ch uint16

	mu   sync.Mutex
	cond *sync.Cond

	nextOut      uint32 // next transfer-id we will use
	nextIn       uint32 // next transfer-id expected from the peer
	nextDelivery uint32 // next delivery-id we will use
	remoteIn     int64  // peer's remaining incoming window for our transfers
	sinceFlow    int
	links        map[uint32]*link
	unsettled    map[uint32]unsettled
	ended        bool
}

func newSession(c *conn, ch uint16, begin []interface{}) *session {
	s := &session{c: c, ch: ch, links: map[uint32]*link{}, unsettled: map[uint32]unsettled{}}
	s.cond = sync.NewCond(&s.mu)
	s.nextIn = uint32(uintOr(at(begin, 1), 0))
	s.remoteIn = int64(uintOr(at(begin, 2), 0))
	return s
}

func (s *session) begun() {
	s.mu.Lock()
	next := s.nextOut
	s.mu.Unlock()
	_ = s.c.write(frameAMQP, s.ch, perf(dBegin, s.ch, next, uint32(sessionWindow), uint32(sessionWindow), uint32(0xffff)))
}

// flowFrame is a link-less session flow, or a link flow when l != nil.
func (s *session) flowFields(l *link, credit int64, drain bool) []interface{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	f := []interface{}{s.nextIn, uint32(sessionWindow), s.nextOut, uint32(sessionWindow)}
	if l != nil {
		f = append(f, l.handle, l.count, uint32(credit), nil, drain)
	}
	return f
}

func (s *session) sendFlow(l *link, credit int64, drain bool) {
	f := s.flowFields(l, credit, drain)
	_ = s.c.write(frameAMQP, s.ch, perf(dFlow, f...))
}

func (s *session) teardown() {
	s.mu.Lock()
	s.ended = true
	ls := make([]*link, 0, len(s.links))
	for _, l := range s.links {
		ls = append(ls, l)
	}
	s.links = map[uint32]*link{}
	s.cond.Broadcast()
	s.mu.Unlock()
	for _, l := range ls {
		l.close(false)
	}
}

func (s *session) onFlow(f []interface{}) {
	s.mu.Lock()
	if v, ok := asUint(at(f, 0)); ok {
		win := uintOr(at(f, 1), 0)
		in := uint32(uint32(v) + uint32(win) - s.nextOut)
		if in > 1<<31 {
			in = 0
		}
		s.remoteIn = int64(in)
	}
	var l *link
	if h, ok := asUint(at(f, 4)); ok {
		l = s.links[uint32(h)]
	}
	s.cond.Broadcast()
	s.mu.Unlock()
	if l != nil {
		l.onFlow(f)
	}
}

func (s *session) onDisposition(f []interface{}) {
	if boolOr(at(f, 0), false) == false { // from the sender side: we are the receiver, nothing to do
		return
	}
	first := uint32(uintOr(at(f, 1), 0))
	last := first
	if l, ok := asUint(at(f, 2)); ok {
		last = uint32(l)
	}
	settled := boolOr(at(f, 3), false)
	kind := ackKind(at(f, 4), settled)
	type job struct {
		u  unsettled
		id uint32
	}
	var jobs []job
	s.mu.Lock()
	for id, n := first, 0; n < 1<<16; id, n = id+1, n+1 {
		if u, ok := s.unsettled[id]; ok {
			jobs = append(jobs, job{u, id})
			if kind != "" {
				delete(s.unsettled, id)
			}
		}
		if id == last {
			break
		}
	}
	s.mu.Unlock()
	if kind == "" {
		return // e.g. a partial "received" state
	}
	for _, j := range jobs {
		_ = s.c.srv.Broker.Ack(s.c.token, j.u.l.subID, []string{j.u.msgID}, kind)
	}
	if !settled && len(jobs) > 0 { // receiver-settle-mode second: we settle after it
		_ = s.c.write(frameAMQP, s.ch, perf(dDisposition, false, first, last, true, at(f, 4)))
	}
}

// ackKind maps a delivery state to the broker's ack type ("" = not final yet).
func ackKind(state interface{}, settled bool) string {
	d, ok := state.(Described)
	if !ok {
		if settled {
			return "ack"
		}
		return ""
	}
	switch desc, _ := asUint(d.Descriptor); desc {
	case dAccepted:
		return "ack"
	case dRejected:
		return "poison"
	case dReleased, dModified:
		return "nack"
	}
	return ""
}

func (s *session) onDetach(f []interface{}) {
	h := uint32(uintOr(at(f, 0), 0))
	s.mu.Lock()
	l := s.links[h]
	delete(s.links, h)
	s.mu.Unlock()
	if l == nil {
		_ = s.c.write(frameAMQP, s.ch, perf(dDetach, h, true, condition("amqp:unauthorized-access", "unknown handle")))
		return
	}
	l.close(boolOr(at(f, 1), false))
	_ = s.c.write(frameAMQP, s.ch, perf(dDetach, h, true))
}

// ------------------------------------------------------------------ links

type link struct {
	s      *session
	handle uint32
	name   string
	sender bool // we are the sending side (peer consumes)
	dest   gateway.Destination
	subID  string
	durable,
	presettled bool

	// guarded by s.mu
	credit int64  // sender: credit the peer has granted
	count  uint32 // delivery-count (sender: sent so far; receiver: received so far)
	drain  bool
	cur    *incoming
	rcvCr  int64
	wake   chan struct{}
	stop   chan struct{}
	closed bool
}

type incoming struct {
	id      uint32
	settled bool
	buf     bytes.Buffer
}

func (l *link) close(destroy bool) {
	l.s.mu.Lock()
	if l.closed {
		l.s.mu.Unlock()
		return
	}
	l.closed = true
	close(l.stop)
	l.s.cond.Broadcast()
	// Hand unfinished deliveries straight back instead of waiting out the ack timeout.
	var back []string
	for id, u := range l.s.unsettled {
		if u.l == l {
			back = append(back, u.msgID)
			delete(l.s.unsettled, id)
		}
	}
	l.s.mu.Unlock()
	if l.sender && l.subID != "" {
		if len(back) > 0 {
			_ = l.s.c.srv.Broker.Ack(l.s.c.token, l.subID, back, "nack")
		}
		if !l.durable || destroy {
			_ = l.s.c.srv.Broker.Unsubscribe(l.s.c.token, l.subID)
		}
	}
}

// resolve turns a source/target terminus into a broker destination.
func resolve(term interface{}, source bool) (dest gateway.Destination, durable bool, err error) {
	d, ok := term.(Described)
	if !ok {
		return dest, false, errors.New("missing terminus")
	}
	desc, _ := asUint(d.Descriptor)
	if desc == dCoord {
		return dest, false, errors.New("transactions are not supported")
	}
	f, _ := d.Value.([]interface{})
	if boolOr(at(f, 4), false) {
		return dest, false, errors.New("dynamic nodes are not supported")
	}
	addr := asStr(at(f, 0))
	if addr == "" {
		return dest, false, errors.New("an address is required")
	}
	capIdx := 6
	if source {
		capIdx = 10
	}
	kind := ""
	switch c := at(f, capIdx).(type) {
	case Symbol:
		kind = string(c)
	case Array:
		for _, e := range c {
			if s, ok := e.(Symbol); ok && (s == "topic" || s == "queue") {
				kind = string(s)
			}
		}
	}
	for _, p := range []struct{ prefix, kind string }{{"queue://", "queue"}, {"topic://", "topic"}, {"/queue/", "queue"}, {"/topic/", "topic"}} {
		if strings.HasPrefix(addr, p.prefix) {
			addr, kind = addr[len(p.prefix):], p.kind
			break
		}
	}
	if addr == "" {
		return dest, false, errors.New("an address is required")
	}
	if kind != "topic" {
		kind = "queue"
	}
	return gateway.Destination{Kind: kind, Name: addr}, uintOr(at(f, 1), 0) > 0, nil
}

func (s *session) refuse(h uint32, name string, sender bool, cond, desc string) {
	_ = s.c.write(frameAMQP, s.ch, perf(dAttach, name, h, !sender, nil, nil, nil, nil))
	_ = s.c.write(frameAMQP, s.ch, perf(dDetach, h, true, condition(cond, desc)))
}

func brokerCondition(err error) (string, string) {
	var be *gateway.Error
	if errors.As(err, &be) {
		switch {
		case be.Status == 401 || be.Status == 403:
			return "amqp:unauthorized-access", be.Message
		case be.Status == 400 || be.Status == 404:
			return "amqp:invalid-field", be.Message
		case be.Status == 429:
			return "amqp:resource-limit-exceeded", be.Message
		}
		return "amqp:internal-error", be.Message
	}
	return "amqp:internal-error", err.Error()
}

func (s *session) onAttach(f []interface{}) {
	name := asStr(at(f, 0))
	h := uint32(uintOr(at(f, 1), 0))
	peerIsReceiver := boolOr(at(f, 2), false)
	source, target := at(f, 5), at(f, 6)
	s.mu.Lock()
	_, dup := s.links[h]
	s.mu.Unlock()
	if dup {
		s.c.failConn("amqp:illegal-state", "handle already in use")
		return
	}
	l := &link{s: s, handle: h, name: name, sender: peerIsReceiver, wake: make(chan struct{}, 1), stop: make(chan struct{})}
	term := target
	if peerIsReceiver {
		term = source
	}
	dest, durable, err := resolve(term, peerIsReceiver)
	if err != nil {
		s.refuse(h, name, peerIsReceiver, "amqp:not-implemented", err.Error())
		return
	}
	l.dest, l.durable = dest, durable && dest.Kind == "topic"
	l.presettled = uintOr(at(f, 3), 2) == 1

	if peerIsReceiver { // peer consumes: we send
		so := gateway.SubOpts{Prefetch: 100}
		if l.durable {
			so.Durable, so.SubscriptionName = true, name
		}
		id, err := s.c.srv.Broker.Subscribe(s.c.token, dest, so)
		if err != nil {
			cond, desc := brokerCondition(err)
			s.refuse(h, name, true, cond, desc)
			return
		}
		l.subID = id
		s.mu.Lock()
		s.links[h] = l
		s.mu.Unlock()
		_ = s.c.write(frameAMQP, s.ch, perf(dAttach, name, h, false, at(f, 3), at(f, 4), source, target, nil, nil, uint32(0)))
		go l.pump()
		return
	}
	// peer produces: we receive. Probe authorisation up front with a real check at first send.
	l.count = uint32(uintOr(at(f, 9), 0))
	s.mu.Lock()
	s.links[h] = l
	l.rcvCr = linkCredit
	s.mu.Unlock()
	_ = s.c.write(frameAMQP, s.ch, perf(dAttach, name, h, true, at(f, 3), at(f, 4), source, target, nil, nil, nil, uint64(maxMessageSize)))
	s.sendFlow(l, linkCredit, false)
}

func (l *link) onFlow(f []interface{}) {
	if !l.sender {
		return
	}
	l.s.mu.Lock()
	credit := int64(uintOr(at(f, 6), 0))
	peerCount := l.count
	if dc, ok := asUint(at(f, 5)); ok {
		peerCount = uint32(dc)
	}
	avail := int64(uint32(peerCount + uint32(credit) - l.count))
	if avail > 1<<31 {
		avail = 0
	}
	l.credit = avail
	l.drain = boolOr(at(f, 8), false)
	echo := boolOr(at(f, 9), false)
	l.s.mu.Unlock()
	select {
	case l.wake <- struct{}{}:
	default:
	}
	if echo {
		l.s.mu.Lock()
		cr := l.credit
		l.s.mu.Unlock()
		l.s.sendFlow(l, cr, false)
	}
}

// pump turns the broker's pull dispatch into credit-driven transfers.
func (l *link) pump() {
	idle := 25 * time.Millisecond
	for {
		l.s.mu.Lock()
		credit, drain := l.credit, l.drain
		l.s.mu.Unlock()
		if credit <= 0 {
			select {
			case <-l.stop:
				return
			case <-l.wake:
			}
			continue
		}
		want := credit
		if want > 50 {
			want = 50
		}
		msgs, err := l.s.c.srv.Broker.Receive(l.s.c.token, l.subID, int(want))
		if err != nil {
			if gateway.IsAuth(err) {
				l.s.c.failConn("amqp:unauthorized-access", err.Error())
				return
			}
			select {
			case <-l.stop:
				return
			case <-time.After(time.Second):
			}
			continue
		}
		if len(msgs) == 0 {
			if drain { // nothing to give: consume the credit and say so
				l.s.mu.Lock()
				l.count += uint32(l.credit)
				l.credit, l.drain = 0, false
				l.s.mu.Unlock()
				l.s.sendFlow(l, 0, true)
				continue
			}
			select {
			case <-l.stop:
				return
			case <-l.wake:
				idle = 25 * time.Millisecond
			case <-time.After(idle):
				if idle < 250*time.Millisecond {
					idle *= 2
				}
			}
			continue
		}
		idle = 25 * time.Millisecond
		for _, m := range msgs {
			if !l.transfer(m) {
				return
			}
		}
	}
}

// transfer sends one message, splitting it across frames the peer can take.
func (l *link) transfer(m gateway.Message) bool {
	s := l.s
	payload := encodeMessage(m)
	s.mu.Lock()
	if l.closed || s.ended {
		s.mu.Unlock()
		return false
	}
	did := s.nextDelivery
	s.nextDelivery++
	l.count++
	l.credit--
	if !l.presettled {
		s.unsettled[did] = unsettled{l: l, msgID: m.ID}
	}
	s.mu.Unlock()

	tag := make([]byte, 8)
	binary.BigEndian.PutUint64(tag, uint64(did))
	room := int(s.c.peerMax) - 8 - 64
	first := true
	for len(payload) > 0 || first {
		n := len(payload)
		more := false
		if n > room {
			n, more = room, true
		}
		s.mu.Lock()
		for s.remoteIn <= 0 && !s.ended && !l.closed {
			s.cond.Wait() // the peer's session window is full
		}
		if l.closed || s.ended {
			s.mu.Unlock()
			return false
		}
		s.remoteIn--
		s.nextOut++
		s.mu.Unlock()
		var p []byte
		if first {
			p = perf(dTransfer, l.handle, did, tag, uint32(0), l.presettled, more)
		} else {
			p = perf(dTransfer, l.handle, nil, nil, nil, nil, more)
		}
		if s.c.write(frameAMQP, s.ch, append(p, payload[:n]...)) != nil {
			return false
		}
		payload, first = payload[n:], false
	}
	if l.presettled {
		_ = s.c.srv.Broker.Ack(s.c.token, l.subID, []string{m.ID}, "ack")
	}
	return true
}

func (s *session) onTransfer(f []interface{}, payload []byte) {
	h := uint32(uintOr(at(f, 0), 0))
	s.mu.Lock()
	l := s.links[h]
	s.nextIn++
	s.sinceFlow++
	needFlow := s.sinceFlow >= sessionWindow/2
	if needFlow {
		s.sinceFlow = 0
	}
	s.mu.Unlock()
	if needFlow {
		s.sendFlow(nil, 0, false)
	}
	if l == nil || l.sender {
		s.c.failConn("amqp:session:unattached-handle", "transfer on an unknown or outgoing link")
		return
	}
	if id, ok := asUint(at(f, 1)); ok { // first frame of a delivery
		l.cur = &incoming{id: uint32(id), settled: boolOr(at(f, 4), false)}
	}
	if l.cur == nil {
		s.c.failConn("amqp:session:errant-link", "continuation without a delivery")
		return
	}
	if boolOr(at(f, 9), false) { // aborted
		l.cur = nil
		return
	}
	if l.cur.buf.Len()+len(payload) > maxMessageSize {
		l.cur = nil
		_ = s.c.write(frameAMQP, s.ch, perf(dDetach, h, true, condition("amqp:link:message-size-exceeded", "message too large")))
		return
	}
	l.cur.buf.Write(payload)
	if boolOr(at(f, 5), false) {
		return // more frames follow
	}
	d := l.cur
	l.cur = nil
	s.complete(l, d)
}

// complete hands a whole delivery to the broker and settles it.
func (s *session) complete(l *link, d *incoming) {
	var outcome interface{} = Described{uint64(dAccepted), []interface{}{}}
	m, err := decodeMessage(d.buf.Bytes())
	if err == nil {
		_, err = s.c.srv.Broker.Send(s.c.token, l.dest, m.sendOpts())
	}
	if err != nil {
		cond, desc := brokerCondition(err)
		if _, bad := err.(*gateway.Error); !bad {
			cond = "amqp:decode-error"
		}
		outcome = Described{uint64(dRejected), []interface{}{condition(cond, desc)}}
	}
	if !d.settled {
		_ = s.c.write(frameAMQP, s.ch, perf(dDisposition, true, d.id, nil, true, outcome))
	}
	s.mu.Lock()
	l.count++
	l.rcvCr--
	top := l.rcvCr <= linkCredit/2
	if top {
		l.rcvCr = linkCredit
	}
	s.mu.Unlock()
	if top {
		s.sendFlow(l, linkCredit, false)
	}
}

// Conns reports how many connections are open.
func (s *Server) Conns() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.conns)
}
