package mqtt

import (
	"bufio"
	"bytes"
	"fmt"
	"net"
	"os"
	"testing"
	"time"
)

func TestTopicMapping(t *testing.T) {
	for _, c := range []struct {
		in     string
		filter bool
		want   string
		ok     bool
	}{
		{"a/b/c", false, "a.b.c", true}, {"a/+/c", true, "a.*.c", true}, {"a/#", true, "a.>", true}, {"#", true, ">", true},
		{"a/+/c", false, "", false}, {"a/#/c", true, "", false}, {"a.b", false, "", false}, {"", false, "", false}, {"a/b+", true, "", false},
	} {
		got, ok := toBroker(c.in, c.filter)
		if got != c.want || ok != c.ok {
			t.Errorf("toBroker(%q, %v) = %q, %v; want %q, %v", c.in, c.filter, got, ok, c.want, c.ok)
		}
	}
	if fromBroker("a.b.c") != "a/b/c" {
		t.Fatal("fromBroker")
	}
}

func TestPacketRoundTrip(t *testing.T) {
	body := make([]byte, 300) // needs a two-byte length
	b := encode(tPublish, 2, body)
	p, err := readPacket(bufio.NewReader(bytes.NewReader(b)))
	if err != nil || p.typ != tPublish || p.flags != 2 || len(p.body) != 300 {
		t.Fatalf("%v %+v", err, p)
	}
}

// ---- live broker: start it (make run in kqm) and set KQM_MQTT (default 127.0.0.1:1883)

type client struct {
	t *testing.T
	c net.Conn
	r *bufio.Reader
}

func dial(t *testing.T) net.Conn {
	if os.Getenv("KQM_BASE") == "" {
		t.Skip("KQM_BASE not set; start the broker with `make run`")
	}
	addr := os.Getenv("KQM_MQTT")
	if addr == "" {
		addr = "127.0.0.1:1883"
	}
	c, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c
}

func connectPacket(id, user, pass string, clean bool) []byte {
	flags := byte(0x80 | 0x40)
	if clean {
		flags |= 0x02
	}
	b := appendStr(nil, "MQTT")
	b = append(b, 4, flags)
	b = append(b, u16(30)...)
	b = appendStr(b, id)
	b = appendStr(b, user)
	b = appendStr(b, pass)
	return encode(tConnect, 0, b)
}

func open(t *testing.T, id string, clean bool) *client {
	c := &client{t: t, c: dial(t), r: nil}
	c.r = bufio.NewReader(c.c)
	c.write(connectPacket(id, "app", "app-change-me", clean))
	p := c.read()
	if p.typ != tConnack || p.body[1] != 0 {
		t.Fatalf("CONNACK %+v", p)
	}
	return c
}

func (c *client) write(b []byte) {
	if _, err := c.c.Write(b); err != nil {
		c.t.Fatal(err)
	}
}

func (c *client) read() *packet {
	_ = c.c.SetReadDeadline(time.Now().Add(8 * time.Second))
	p, err := readPacket(c.r)
	if err != nil {
		c.t.Fatalf("read: %v", err)
	}
	return p
}

func (c *client) subscribe(id int, filter string, qos byte) byte {
	c.write(encode(tSubscribe, 2, append(append(u16(id), appendStr(nil, filter)...), qos)))
	p := c.read()
	if p.typ != tSuback {
		c.t.Fatalf("want SUBACK, got %+v", p)
	}
	return p.body[2]
}

func (c *client) publish(topic string, qos byte, id int, payload string) {
	b := appendStr(nil, topic)
	if qos > 0 {
		b = append(b, u16(id)...)
	}
	c.write(encode(tPublish, qos<<1, append(b, payload...)))
}

// next returns the next PUBLISH: topic, qos, packet id, payload.
func (c *client) next() (string, byte, int, string) {
	p := c.read()
	if p.typ != tPublish {
		c.t.Fatalf("want PUBLISH, got %+v", p)
	}
	r := &reader{b: p.body}
	topic := r.str()
	qos := (p.flags >> 1) & 3
	id := 0
	if qos > 0 {
		id = r.u16()
	}
	return topic, qos, id, string(r.b)
}

func uniq(p string) string { return fmt.Sprintf("%s/%d", p, time.Now().UnixNano()%1e9) }

func TestBadLogin(t *testing.T) {
	c := dial(t)
	cl := &client{t: t, c: c, r: bufio.NewReader(c)}
	cl.write(connectPacket("bad", "app", "wrong", true))
	if p := cl.read(); p.typ != tConnack || p.body[1] != rcBadLogin {
		t.Fatalf("%+v", p)
	}
}

func TestQoS1PubSubWithWildcard(t *testing.T) {
	root := uniq("t1")
	sub := open(t, "sub-"+root, true)
	if g := sub.subscribe(1, root+"/+/c", 1); g != 1 {
		t.Fatalf("granted %d", g)
	}
	pub := open(t, "pub-"+root, true)
	pub.publish(root+"/b/c", 1, 7, "hello")
	if p := pub.read(); p.typ != tPuback || int(p.body[0])<<8|int(p.body[1]) != 7 {
		t.Fatalf("want PUBACK 7, got %+v", p)
	}
	topic, qos, id, body := sub.next()
	if topic != root+"/b/c" || body != "hello" || qos != 1 {
		t.Fatalf("%q %d %q", topic, qos, body)
	}
	sub.write(encode(tPuback, 0, u16(id)))
	pub.publish(root+"/other/x", 1, 8, "no") // does not match root/+/c
	pub.read()
	sub.write(encode(tPingreq, 0, nil))
	if p := sub.read(); p.typ != tPingresp {
		t.Fatalf("a non-matching message must not arrive, got %+v", p)
	}
}

func TestQoS2InboundAndGrantedDowngrade(t *testing.T) {
	root := uniq("t2")
	sub := open(t, "sub2-"+root, true)
	if g := sub.subscribe(1, root, 2); g != 1 {
		t.Fatalf("a QoS 2 subscription is granted QoS 1, got %d", g)
	}
	pub := open(t, "pub2-"+root, true)
	pub.publish(root, 2, 3, "once")
	if p := pub.read(); p.typ != tPubrec {
		t.Fatalf("%+v", p)
	}
	pub.write(encode(tPubrel, 2, u16(3)))
	if p := pub.read(); p.typ != tPubcomp {
		t.Fatalf("%+v", p)
	}
	if _, _, _, body := sub.next(); body != "once" {
		t.Fatal(body)
	}
}

func TestQoS0IsNotPersistentAndArrives(t *testing.T) {
	root := uniq("t0")
	sub := open(t, "sub0-"+root, true)
	sub.subscribe(1, root, 0)
	pub := open(t, "pub0-"+root, true)
	pub.publish(root, 0, 0, "fire")
	if _, qos, _, body := sub.next(); body != "fire" || qos != 0 {
		t.Fatalf("%d %q", qos, body)
	}
}

func TestPersistentSessionKeepsMessagesWhileAway(t *testing.T) {
	root := uniq("tp")
	id := "dur-" + root
	a := open(t, id, false)
	a.subscribe(1, root, 1)
	a.write(encode(tDisconnect, 0, nil))
	a.c.Close()
	time.Sleep(300 * time.Millisecond)

	pub := open(t, "pubp-"+root, true)
	pub.publish(root, 1, 1, "while you were out")
	pub.read()

	b := open(t, id, false)
	b.subscribe(1, root, 1) // re-attaches to the same durable subscription
	if _, _, pid, body := b.next(); body != "while you were out" {
		t.Fatal(body)
	} else {
		b.write(encode(tPuback, 0, u16(pid)))
	}
}
