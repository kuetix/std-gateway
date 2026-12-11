// Package amqp is an AMQP 1.0 transport connector for the kqm broker: the
// type system, framing, SASL PLAIN, and sessions/links over the broker's REST
// API (see package gateway). It implements the core of the spec that
// ActiveMQ Classic's AMQP transport exposes: queues and topics, durable topic
// subscriptions, credit-based flow control, settlement modes and multi-frame
// transfers. It does not implement transactions (coordinator links), dynamic
// nodes or link recovery/resume.
package amqp

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"time"
)

type Symbol string
type UUID [16]byte

// Described is a described type: a descriptor (uint64 or Symbol) and a value.
type Described struct {
	Descriptor interface{}
	Value      interface{}
}

// Array is an AMQP array (homogeneous). It decodes to this; lists use []interface{}.
type Array []interface{}

var errShort = errors.New("amqp: truncated data")

const maxDepth = 32

type reader struct {
	b []byte
	p int
}

func (r *reader) need(n int) error {
	if n < 0 || r.p+n > len(r.b) {
		return errShort
	}
	return nil
}

func (r *reader) u8() (byte, error) {
	if err := r.need(1); err != nil {
		return 0, err
	}
	v := r.b[r.p]
	r.p++
	return v, nil
}

func (r *reader) take(n int) ([]byte, error) {
	if err := r.need(n); err != nil {
		return nil, err
	}
	v := r.b[r.p : r.p+n]
	r.p += n
	return v, nil
}

// Decode reads one value from b and returns it with the bytes consumed.
func Decode(b []byte) (interface{}, int, error) {
	r := &reader{b: b}
	v, err := r.value(0)
	return v, r.p, err
}

func (r *reader) value(depth int) (interface{}, error) {
	if depth > maxDepth {
		return nil, errors.New("amqp: nesting too deep")
	}
	code, err := r.u8()
	if err != nil {
		return nil, err
	}
	return r.constructed(code, depth)
}

func (r *reader) constructed(code byte, depth int) (interface{}, error) {
	switch code {
	case 0x00:
		d, err := r.value(depth + 1)
		if err != nil {
			return nil, err
		}
		v, err := r.value(depth + 1)
		if err != nil {
			return nil, err
		}
		return Described{d, v}, nil
	case 0x40:
		return nil, nil
	case 0x41:
		return true, nil
	case 0x42:
		return false, nil
	case 0x43:
		return uint32(0), nil
	case 0x44:
		return uint64(0), nil
	case 0x45:
		return []interface{}{}, nil
	case 0x50, 0x51, 0x52, 0x53, 0x54, 0x55, 0x56:
		b, err := r.u8()
		if err != nil {
			return nil, err
		}
		switch code {
		case 0x50:
			return b, nil
		case 0x51:
			return int8(b), nil
		case 0x52:
			return uint32(b), nil
		case 0x53:
			return uint64(b), nil
		case 0x54:
			return int32(int8(b)), nil
		case 0x55:
			return int64(int8(b)), nil
		default:
			return b != 0, nil
		}
	case 0x60, 0x61:
		b, err := r.take(2)
		if err != nil {
			return nil, err
		}
		if code == 0x60 {
			return binary.BigEndian.Uint16(b), nil
		}
		return int16(binary.BigEndian.Uint16(b)), nil
	case 0x70, 0x71, 0x72, 0x73:
		b, err := r.take(4)
		if err != nil {
			return nil, err
		}
		u := binary.BigEndian.Uint32(b)
		switch code {
		case 0x70:
			return u, nil
		case 0x71:
			return int32(u), nil
		case 0x72:
			return math.Float32frombits(u), nil
		default:
			return rune(u), nil
		}
	case 0x80, 0x81, 0x82, 0x83:
		b, err := r.take(8)
		if err != nil {
			return nil, err
		}
		u := binary.BigEndian.Uint64(b)
		switch code {
		case 0x80:
			return u, nil
		case 0x81:
			return int64(u), nil
		case 0x82:
			return math.Float64frombits(u), nil
		default:
			return time.UnixMilli(int64(u)).UTC(), nil
		}
	case 0x98:
		b, err := r.take(16)
		if err != nil {
			return nil, err
		}
		var u UUID
		copy(u[:], b)
		return u, nil
	case 0xa0, 0xa1, 0xa3, 0xb0, 0xb1, 0xb3:
		var n int
		if code < 0xb0 {
			l, err := r.u8()
			if err != nil {
				return nil, err
			}
			n = int(l)
		} else {
			b, err := r.take(4)
			if err != nil {
				return nil, err
			}
			n = int(binary.BigEndian.Uint32(b))
		}
		b, err := r.take(n)
		if err != nil {
			return nil, err
		}
		switch code {
		case 0xa0, 0xb0:
			return append([]byte(nil), b...), nil
		case 0xa1, 0xb1:
			return string(b), nil
		default:
			return Symbol(b), nil
		}
	case 0xc0, 0xc1, 0xd0, 0xd1, 0xe0, 0xf0:
		var size, count int
		if code == 0xc0 || code == 0xc1 || code == 0xe0 {
			b, err := r.take(2)
			if err != nil {
				return nil, err
			}
			size, count = int(b[0]), int(b[1])
		} else {
			b, err := r.take(8)
			if err != nil {
				return nil, err
			}
			size, count = int(binary.BigEndian.Uint32(b)), int(binary.BigEndian.Uint32(b[4:]))
		}
		// size counts the count field; bound everything by what is really left.
		hdr := 1
		if code >= 0xd0 && code != 0xe0 {
			hdr = 4
		}
		body := size - hdr
		if body < 0 || r.need(body) != nil || count > body+1 || count < 0 {
			return nil, errShort
		}
		end := r.p + body
		sub := &reader{b: r.b[:end], p: r.p}
		defer func() { r.p = end }()
		switch code {
		case 0xc0, 0xd0:
			out := make([]interface{}, 0, count)
			for i := 0; i < count; i++ {
				v, err := sub.value(depth + 1)
				if err != nil {
					return nil, err
				}
				out = append(out, v)
			}
			return out, nil
		case 0xc1, 0xd1:
			if count%2 != 0 {
				return nil, errors.New("amqp: odd map element count")
			}
			out := make(map[interface{}]interface{}, count/2)
			for i := 0; i < count; i += 2 {
				k, err := sub.value(depth + 1)
				if err != nil {
					return nil, err
				}
				v, err := sub.value(depth + 1)
				if err != nil {
					return nil, err
				}
				if !comparable(k) {
					return nil, errors.New("amqp: unhashable map key")
				}
				out[k] = v
			}
			return out, nil
		default: // array: one element constructor, then count bare values
			ec, err := sub.u8()
			if err != nil {
				return nil, err
			}
			out := make(Array, 0, count)
			for i := 0; i < count; i++ {
				v, err := sub.constructed(ec, depth+1)
				if err != nil {
					return nil, err
				}
				out = append(out, v)
			}
			return out, nil
		}
	}
	return nil, fmt.Errorf("amqp: unsupported type code 0x%02x", code)
}

func comparable(k interface{}) (ok bool) {
	defer func() {
		if recover() != nil {
			ok = false
		}
	}()
	_ = map[interface{}]struct{}{k: {}}
	return true
}

// ---- encoding

// Encode appends the AMQP encoding of v (smallest valid form).
func Encode(b []byte, v interface{}) []byte {
	switch x := v.(type) {
	case nil:
		return append(b, 0x40)
	case bool:
		if x {
			return append(b, 0x41)
		}
		return append(b, 0x42)
	case uint8:
		return append(b, 0x50, x)
	case int8:
		return append(b, 0x51, byte(x))
	case uint16:
		return binary.BigEndian.AppendUint16(append(b, 0x60), x)
	case int16:
		return binary.BigEndian.AppendUint16(append(b, 0x61), uint16(x))
	case uint32:
		switch {
		case x == 0:
			return append(b, 0x43)
		case x < 256:
			return append(b, 0x52, byte(x))
		}
		return binary.BigEndian.AppendUint32(append(b, 0x70), x)
	case int32:
		if x >= -128 && x <= 127 {
			return append(b, 0x54, byte(int8(x)))
		}
		return binary.BigEndian.AppendUint32(append(b, 0x71), uint32(x))
	case int:
		return Encode(b, int64(x))
	case uint64:
		switch {
		case x == 0:
			return append(b, 0x44)
		case x < 256:
			return append(b, 0x53, byte(x))
		}
		return binary.BigEndian.AppendUint64(append(b, 0x80), x)
	case int64:
		if x >= -128 && x <= 127 {
			return append(b, 0x55, byte(int8(x)))
		}
		return binary.BigEndian.AppendUint64(append(b, 0x81), uint64(x))
	case float32:
		return binary.BigEndian.AppendUint32(append(b, 0x72), math.Float32bits(x))
	case float64:
		return binary.BigEndian.AppendUint64(append(b, 0x82), math.Float64bits(x))
	case time.Time:
		return binary.BigEndian.AppendUint64(append(b, 0x83), uint64(x.UnixMilli()))
	case UUID:
		return append(append(b, 0x98), x[:]...)
	case []byte:
		return varlen(b, 0xa0, 0xb0, x)
	case string:
		return varlen(b, 0xa1, 0xb1, []byte(x))
	case Symbol:
		return varlen(b, 0xa3, 0xb3, []byte(x))
	case Described:
		return Encode(Encode(append(b, 0x00), x.Descriptor), x.Value)
	case []interface{}:
		return compound(b, 0xc0, 0xd0, len(x), func(c []byte) []byte {
			for _, e := range x {
				c = Encode(c, e)
			}
			return c
		}, x)
	case map[interface{}]interface{}:
		return compound(b, 0xc1, 0xd1, len(x)*2, func(c []byte) []byte {
			for k, e := range x {
				c = Encode(Encode(c, k), e)
			}
			return c
		}, nil)
	case Array:
		// Arrays are only ever emitted for symbol arrays (capabilities).
		body := []byte{0xa3}
		for _, e := range x {
			s := []byte(e.(Symbol))
			body = append(append(body, byte(len(s))), s...)
		}
		if len(body)+1 < 256 && len(x) < 256 {
			return append(append(b, 0xe0, byte(len(body)+1), byte(len(x))), body...)
		}
		b = append(b, 0xf0)
		b = binary.BigEndian.AppendUint32(b, uint32(len(body)+4))
		b = binary.BigEndian.AppendUint32(b, uint32(len(x)))
		return append(b, body...)
	}
	panic(fmt.Sprintf("amqp: cannot encode %T", v))
}

func varlen(b []byte, small, big byte, data []byte) []byte {
	if len(data) < 256 {
		return append(append(b, small, byte(len(data))), data...)
	}
	b = binary.BigEndian.AppendUint32(append(b, big), uint32(len(data)))
	return append(b, data...)
}

func compound(b []byte, small, big byte, count int, fill func([]byte) []byte, list []interface{}) []byte {
	if list != nil && len(list) == 0 {
		return append(b, 0x45)
	}
	body := fill(nil)
	if len(body)+1 < 256 && count < 256 {
		return append(append(b, small, byte(len(body)+1), byte(count)), body...)
	}
	b = append(b, big)
	b = binary.BigEndian.AppendUint32(b, uint32(len(body)+4))
	b = binary.BigEndian.AppendUint32(b, uint32(count))
	return append(b, body...)
}
