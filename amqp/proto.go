package amqp

import (
	"bytes"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"unicode/utf8"

	"github.com/kuetix/std-gateway"
)

// Performative / section / outcome descriptors (AMQP 1.0 spec, part 2-3).
const (
	dOpen        = 0x10
	dBegin       = 0x11
	dAttach      = 0x12
	dFlow        = 0x13
	dTransfer    = 0x14
	dDisposition = 0x15
	dDetach      = 0x16
	dEnd         = 0x17
	dClose       = 0x18

	dError    = 0x1d
	dReceived = 0x23
	dAccepted = 0x24
	dRejected = 0x25
	dReleased = 0x26
	dModified = 0x27
	dSource   = 0x28
	dTarget   = 0x29
	dCoord    = 0x30

	dSaslMechanisms = 0x40
	dSaslInit       = 0x41
	dSaslOutcome    = 0x44

	dHeader     = 0x70
	dDelivAnn   = 0x71
	dMsgAnn     = 0x72
	dProperties = 0x73
	dAppProps   = 0x74
	dData       = 0x75
	dSequence   = 0x76
	dValue      = 0x77
	dFooter     = 0x78
)

const (
	frameAMQP = 0
	frameSASL = 1
)

var (
	hdrAMQP = []byte("AMQP\x00\x01\x00\x00")
	hdrSASL = []byte("AMQP\x03\x01\x00\x00")
)

type frame struct {
	typ     byte
	channel uint16
	payload []byte // empty = heartbeat
}

func readFrame(r io.Reader, maxSize uint32) (*frame, error) {
	var h [8]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return nil, err
	}
	size := binary.BigEndian.Uint32(h[:4])
	doff := int(h[4]) * 4
	if size < 8 || doff < 8 || uint32(doff) > size {
		return nil, errors.New("amqp: bad frame header")
	}
	if size > maxSize {
		return nil, fmt.Errorf("amqp: frame size %d exceeds %d", size, maxSize)
	}
	body := make([]byte, size-8)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	return &frame{typ: h[5], channel: binary.BigEndian.Uint16(h[6:8]), payload: body[doff-8:]}, nil
}

func encodeFrame(typ byte, channel uint16, payload []byte) []byte {
	b := make([]byte, 8, 8+len(payload))
	binary.BigEndian.PutUint32(b, uint32(8+len(payload)))
	b[4], b[5] = 2, typ
	binary.BigEndian.PutUint16(b[6:], channel)
	return append(b, payload...)
}

// perf builds a performative payload; trailing nils are trimmed as the spec allows.
func perf(desc uint64, fields ...interface{}) []byte {
	n := len(fields)
	for n > 0 && fields[n-1] == nil {
		n--
	}
	return Encode(nil, Described{desc, append([]interface{}{}, fields[:n]...)})
}

// parsePerf splits a frame payload into its performative and any trailing bytes
// (the message payload of a transfer).
func parsePerf(payload []byte) (desc uint64, fields []interface{}, rest []byte, err error) {
	v, n, err := Decode(payload)
	if err != nil {
		return 0, nil, nil, err
	}
	d, ok := v.(Described)
	if !ok {
		return 0, nil, nil, errors.New("amqp: performative is not a described type")
	}
	desc, _ = d.Descriptor.(uint64)
	switch l := d.Value.(type) {
	case []interface{}:
		fields = l
	case nil:
	default:
		return 0, nil, nil, errors.New("amqp: performative body is not a list")
	}
	return desc, fields, payload[n:], nil
}

// ---- field accessors (a missing trailing field is nil)

func at(f []interface{}, i int) interface{} {
	if i < len(f) {
		return f[i]
	}
	return nil
}

func asUint(v interface{}) (uint64, bool) {
	switch x := v.(type) {
	case uint8:
		return uint64(x), true
	case uint16:
		return uint64(x), true
	case uint32:
		return uint64(x), true
	case uint64:
		return x, true
	}
	return 0, false
}

func uintOr(v interface{}, def uint64) uint64 {
	if u, ok := asUint(v); ok {
		return u
	}
	return def
}

func boolOr(v interface{}, def bool) bool {
	if b, ok := v.(bool); ok {
		return b
	}
	return def
}

func asStr(v interface{}) string {
	switch x := v.(type) {
	case string:
		return x
	case Symbol:
		return string(x)
	}
	return ""
}

// condition builds an AMQP error.
func condition(cond, desc string) interface{} {
	return Described{uint64(dError), []interface{}{Symbol(cond), desc}}
}

// ---- messages

type message struct {
	durable       bool
	priority      int
	ttlMs         int64
	messageID     string
	replyTo       string
	correlationID string
	contentType   string
	subject       string
	props         map[string]interface{}
	body          interface{}
	bodyKind      string // data | value | sequence
	binary        bool   // body was non-UTF-8 binary, carried as base64
}

// decodeMessage parses the bare message + header sections of a transfer payload.
func decodeMessage(b []byte) (*message, error) {
	m := &message{priority: 4, props: map[string]interface{}{}}
	var data bytes.Buffer
	haveData := false
	for len(b) > 0 {
		v, n, err := Decode(b)
		if err != nil {
			return nil, err
		}
		b = b[n:]
		d, ok := v.(Described)
		if !ok {
			return nil, errors.New("amqp: message section is not described")
		}
		desc, _ := asUint(d.Descriptor)
		switch desc {
		case dHeader:
			f, _ := d.Value.([]interface{})
			m.durable = boolOr(at(f, 0), false)
			m.priority = int(uintOr(at(f, 1), 4))
			m.ttlMs = int64(uintOr(at(f, 2), 0))
		case dProperties:
			f, _ := d.Value.([]interface{})
			m.messageID = idString(at(f, 0))
			m.subject = asStr(at(f, 3))
			m.replyTo = asStr(at(f, 4))
			m.correlationID = idString(at(f, 5))
			m.contentType = asStr(at(f, 6))
		case dAppProps:
			if mp, ok := d.Value.(map[interface{}]interface{}); ok {
				for k, val := range mp {
					m.props[asStr(k)] = toJSON(val)
				}
			}
		case dData:
			bs, _ := d.Value.([]byte)
			data.Write(bs)
			haveData, m.bodyKind = true, "data"
		case dValue:
			m.bodyKind = "value"
			m.body = toJSON(d.Value)
		case dSequence:
			m.bodyKind = "sequence"
			m.body = toJSON(d.Value)
		case dDelivAnn, dMsgAnn, dFooter:
			// carried by the sender, not interpreted
		default:
			return nil, fmt.Errorf("amqp: unknown message section 0x%x", desc)
		}
	}
	if haveData {
		raw := data.Bytes()
		if utf8.Valid(raw) {
			m.body = string(raw)
		} else {
			m.body, m.binary = base64.StdEncoding.EncodeToString(raw), true
		}
	}
	if m.bodyKind == "" {
		m.bodyKind, m.body = "data", ""
	}
	return m, nil
}

func idString(v interface{}) string {
	switch x := v.(type) {
	case nil:
		return ""
	case []byte:
		return base64.StdEncoding.EncodeToString(x)
	case UUID:
		return fmt.Sprintf("%x", x[:])
	}
	return fmt.Sprint(v)
}

// toJSON converts a decoded AMQP value to something encoding/json can carry.
func toJSON(v interface{}) interface{} {
	switch x := v.(type) {
	case Symbol:
		return string(x)
	case []byte:
		return base64.StdEncoding.EncodeToString(x)
	case UUID:
		return fmt.Sprintf("%x", x[:])
	case Described:
		return toJSON(x.Value)
	case []interface{}:
		o := make([]interface{}, len(x))
		for i, e := range x {
			o[i] = toJSON(e)
		}
		return o
	case Array:
		return toJSON([]interface{}(x))
	case map[interface{}]interface{}:
		o := make(map[string]interface{}, len(x))
		for k, e := range x {
			o[fmt.Sprint(toJSON(k))] = toJSON(e)
		}
		return o
	case uint8, uint16, uint32, int8, int16, int32, int64, bool, string, float32, float64, nil:
		return x
	case uint64:
		return int64(x)
	}
	return fmt.Sprint(v)
}

// sendOpts maps an AMQP message onto the broker's send fields.
func (m *message) sendOpts() gateway.SendOpts {
	o := gateway.SendOpts{Body: m.body, Persistent: m.durable, Priority: m.priority, TTLMs: m.ttlMs,
		CorrelationID: m.correlationID, ReplyTo: m.replyTo, Properties: map[string]interface{}{}}
	for k, v := range m.props {
		o.Properties[k] = v
	}
	// Remembered so a receiver gets back the shape the sender used.
	o.Properties["amqp-body"] = m.bodyKind
	if m.binary {
		o.Properties["amqp-encoding"] = "base64"
	}
	if m.contentType != "" {
		o.Properties["content-type"] = m.contentType
	}
	if m.subject != "" {
		o.Properties["amqp-subject"] = m.subject
	}
	if m.messageID != "" {
		o.Properties["amqp-message-id"] = m.messageID
	}
	return o
}

// encodeMessage renders a broker message as AMQP sections.
func encodeMessage(m gateway.Message) []byte {
	var out []byte
	hdr := []interface{}{false, uint8(4), nil, nil, nil}
	if m.DeliveryCount > 1 {
		hdr[4] = uint32(m.DeliveryCount - 1)
	}
	if p, ok := m.Priority.(float64); ok {
		hdr[1] = uint8(p)
	}
	hdr[0] = m.Persistent == nil || *m.Persistent
	out = Encode(out, Described{uint64(dHeader), trim(hdr)})

	mid := m.ID
	if v, ok := m.Properties["amqp-message-id"].(string); ok && v != "" {
		mid = v
	}
	props := []interface{}{mid, nil, nil, nil, nil, nil, nil}
	if s, ok := m.Properties["amqp-subject"].(string); ok {
		props[3] = s
	}
	if m.ReplyTo != "" {
		props[4] = m.ReplyTo
	}
	if m.CorrelationID != "" {
		props[5] = m.CorrelationID
	}
	if ct, ok := m.Properties["content-type"].(string); ok && ct != "" {
		props[6] = Symbol(ct)
	}
	out = Encode(out, Described{uint64(dProperties), trim(props)})

	app := map[interface{}]interface{}{}
	for k, v := range m.Properties {
		switch k {
		case "amqp-body", "amqp-encoding", "amqp-subject", "amqp-message-id", "content-type":
			continue
		}
		app[k] = fromJSON(v)
	}
	if len(app) > 0 {
		out = Encode(out, Described{uint64(dAppProps), app})
	}

	enc, _ := m.Properties["amqp-encoding"].(string)
	switch kind, _ := m.Properties["amqp-body"].(string); {
	case kind == "data" || kind == "" && enc == "base64", enc == "base64":
		var bs []byte
		if s, ok := m.Body.(string); ok {
			if enc == "base64" {
				bs, _ = base64.StdEncoding.DecodeString(s)
			} else {
				bs = []byte(s)
			}
		} else {
			bs, _ = json.Marshal(m.Body)
		}
		out = Encode(out, Described{uint64(dData), bs})
	case kind == "sequence":
		l, _ := fromJSON(m.Body).([]interface{})
		out = Encode(out, Described{uint64(dSequence), l})
	default: // value (string, map, list ...), or a body that came in over REST/STOMP
		out = Encode(out, Described{uint64(dValue), fromJSON(m.Body)})
	}
	return out
}

func trim(f []interface{}) []interface{} {
	n := len(f)
	for n > 0 && f[n-1] == nil {
		n--
	}
	return f[:n]
}

// fromJSON is the inverse of toJSON for values read back from the broker.
func fromJSON(v interface{}) interface{} {
	switch x := v.(type) {
	case float64:
		if x == float64(int64(x)) {
			return int64(x)
		}
		return x
	case []interface{}:
		o := make([]interface{}, len(x))
		for i, e := range x {
			o[i] = fromJSON(e)
		}
		return o
	case map[string]interface{}:
		o := make(map[interface{}]interface{}, len(x))
		for k, e := range x {
			o[k] = fromJSON(e)
		}
		return o
	}
	return v
}
