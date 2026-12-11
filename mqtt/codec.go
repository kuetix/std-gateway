package mqtt

import (
	"bufio"
	"errors"
	"fmt"
	"io"
)

// MQTT 3.1 / 3.1.1 control packet types.
const (
	tConnect     = 1
	tConnack     = 2
	tPublish     = 3
	tPuback      = 4
	tPubrec      = 5
	tPubrel      = 6
	tPubcomp     = 7
	tSubscribe   = 8
	tSuback      = 9
	tUnsubscribe = 10
	tUnsuback    = 11
	tPingreq     = 12
	tPingresp    = 13
	tDisconnect  = 14
)

const maxPacket = 8 << 20

type packet struct {
	typ   byte
	flags byte
	body  []byte
}

// readPacket reads one control packet: type+flags, a variable-length size, the body.
func readPacket(r *bufio.Reader) (*packet, error) {
	b0, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	n, mult := 0, 1
	for i := 0; ; i++ {
		if i == 4 {
			return nil, errors.New("malformed remaining length")
		}
		d, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		n += int(d&0x7f) * mult
		mult *= 128
		if d&0x80 == 0 {
			break
		}
	}
	if n > maxPacket {
		return nil, fmt.Errorf("packet of %d bytes is over the %d limit", n, maxPacket)
	}
	body := make([]byte, n)
	if _, err := io.ReadFull(r, body); err != nil {
		return nil, err
	}
	return &packet{typ: b0 >> 4, flags: b0 & 0x0f, body: body}, nil
}

func encode(typ, flags byte, body []byte) []byte {
	out := []byte{typ<<4 | flags&0x0f}
	n := len(body)
	for {
		d := byte(n % 128)
		n /= 128
		if n > 0 {
			d |= 0x80
		}
		out = append(out, d)
		if n == 0 {
			break
		}
	}
	return append(out, body...)
}

// reader walks a packet body.
type reader struct {
	b   []byte
	err error
}

func (r *reader) u8() byte {
	if len(r.b) < 1 {
		r.err = errors.New("short packet")
		return 0
	}
	v := r.b[0]
	r.b = r.b[1:]
	return v
}

func (r *reader) u16() int {
	if len(r.b) < 2 {
		r.err = errors.New("short packet")
		return 0
	}
	v := int(r.b[0])<<8 | int(r.b[1])
	r.b = r.b[2:]
	return v
}

func (r *reader) bytes() []byte {
	n := r.u16()
	if r.err != nil || len(r.b) < n {
		r.err = errors.New("short packet")
		return nil
	}
	v := r.b[:n]
	r.b = r.b[n:]
	return v
}

func (r *reader) str() string { return string(r.bytes()) }

func appendStr(b []byte, s string) []byte {
	return append(append(b, byte(len(s)>>8), byte(len(s))), s...)
}

func u16(v int) []byte { return []byte{byte(v >> 8), byte(v)} }
