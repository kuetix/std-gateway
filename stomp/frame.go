// Package stomp is a STOMP 1.0/1.1/1.2 transport connector for the kqm
// broker. It parses frames and keeps per-connection session state; every
// broker decision is delegated to the WSL workflows via gateway.Client.
package stomp

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
)

// Frame is one STOMP frame. Headers keep the first occurrence of a repeated
// header, as the spec requires.
type Frame struct {
	Command string
	Headers map[string]string
	Body    []byte
}

func (f *Frame) Header(k string) string { return f.Headers[k] }

const maxBody = 8 << 20 // 8 MiB per frame

var errFrame = errors.New("malformed frame")

// ReadFrame reads the next frame, skipping heart-beat EOLs between frames.
// unescape applies the 1.1/1.2 header escapes (not valid on CONNECT/CONNECTED).
func ReadFrame(r *bufio.Reader, unescapeHeaders bool) (*Frame, error) {
	var cmd string
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line != "" {
			cmd = line
			break
		}
	}
	f := &Frame{Command: cmd, Headers: map[string]string{}}
	esc := unescapeHeaders && cmd != "CONNECT" && cmd != "STOMP" && cmd != "CONNECTED"
	for {
		line, err := r.ReadString('\n')
		if err != nil {
			return nil, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			break
		}
		i := strings.IndexByte(line, ':')
		if i < 0 {
			return nil, errFrame
		}
		k, v := line[:i], line[i+1:]
		if esc {
			var err error
			if k, err = unescape(k); err != nil {
				return nil, err
			}
			if v, err = unescape(v); err != nil {
				return nil, err
			}
		}
		if _, dup := f.Headers[k]; !dup {
			f.Headers[k] = v
		}
	}
	if cl, ok := f.Headers["content-length"]; ok {
		n, err := strconv.Atoi(cl)
		if err != nil || n < 0 || n > maxBody {
			return nil, errFrame
		}
		f.Body = make([]byte, n)
		if _, err := io.ReadFull(r, f.Body); err != nil {
			return nil, err
		}
		if b, err := r.ReadByte(); err != nil || b != 0 {
			return nil, errFrame
		}
		return f, nil
	}
	var buf bytes.Buffer
	for {
		b, err := r.ReadByte()
		if err != nil {
			return nil, err
		}
		if b == 0 {
			break
		}
		if buf.Len() >= maxBody {
			return nil, errFrame
		}
		buf.WriteByte(b)
	}
	f.Body = buf.Bytes()
	return f, nil
}

// Encode serialises a frame. Headers are escaped per version (1.0 has no
// escaping). Order is stable for readability: callers pass an ordered list.
func Encode(cmd string, headers [][2]string, body []byte, escapeHeaders bool) []byte {
	var b bytes.Buffer
	b.WriteString(cmd)
	b.WriteByte('\n')
	for _, h := range headers {
		k, v := h[0], h[1]
		if escapeHeaders && cmd != "CONNECTED" {
			k, v = escape(k), escape(v)
		}
		fmt.Fprintf(&b, "%s:%s\n", k, v)
	}
	b.WriteByte('\n')
	b.Write(body)
	b.WriteByte(0)
	return b.Bytes()
}

var escaper = strings.NewReplacer("\\", "\\\\", "\r", "\\r", "\n", "\\n", ":", "\\c")

func escape(s string) string { return escaper.Replace(s) }

func unescape(s string) (string, error) {
	if !strings.Contains(s, "\\") {
		return s, nil
	}
	var b strings.Builder
	for i := 0; i < len(s); i++ {
		if s[i] != '\\' {
			b.WriteByte(s[i])
			continue
		}
		i++
		if i >= len(s) {
			return "", errFrame
		}
		switch s[i] {
		case 'n':
			b.WriteByte('\n')
		case 'r':
			b.WriteByte('\r')
		case 'c':
			b.WriteByte(':')
		case '\\':
			b.WriteByte('\\')
		default:
			return "", errFrame
		}
	}
	return b.String(), nil
}
