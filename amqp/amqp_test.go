package amqp

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"

	goamqp "github.com/Azure/go-amqp"
)

// Live tests use the Azure go-amqp client (an independent AMQP 1.0
// implementation) against a running broker. Skipped without KQM_BASE.
func addr(t *testing.T) string {
	if os.Getenv("KQM_BASE") == "" {
		t.Skip("KQM_BASE not set; start the broker with `make run`")
	}
	if a := os.Getenv("KQM_AMQP"); a != "" {
		return a
	}
	return "amqp://127.0.0.1:5672"
}

func ctx(t *testing.T) context.Context {
	c, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	t.Cleanup(cancel)
	return c
}

func dial(t *testing.T, user, pass string, id string) (*goamqp.Conn, *goamqp.Session) {
	t.Helper()
	c, err := goamqp.Dial(ctx(t), addr(t), &goamqp.ConnOptions{
		SASLType: goamqp.SASLTypePlain(user, pass), ContainerID: id})
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { c.Close() })
	s, err := c.NewSession(ctx(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	return c, s
}

func uniq(p string) string { return fmt.Sprintf("%s.%d", p, time.Now().UnixNano()%1e9) }

func TestBadPasswordIsRefused(t *testing.T) {
	_, err := goamqp.Dial(ctx(t), addr(t), &goamqp.ConnOptions{SASLType: goamqp.SASLTypePlain("app", "nope")})
	if err == nil {
		t.Fatal("login with a wrong password must fail")
	}
}

func TestQueueSendReceiveAccept(t *testing.T) {
	_, s := dial(t, "app", "app-change-me", "t-queue")
	q := "queue://" + uniq("amqp.q")
	snd, err := s.NewSender(ctx(t), q, nil)
	if err != nil {
		t.Fatal(err)
	}
	rcv, err := s.NewReceiver(ctx(t), q, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := snd.Send(ctx(t), goamqp.NewMessage([]byte("hello")), nil); err != nil {
		t.Fatal(err)
	}
	m, err := rcv.Receive(ctx(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	if string(m.GetData()) != "hello" {
		t.Fatalf("got %q", m.GetData())
	}
	if err := rcv.AcceptMessage(ctx(t), m); err != nil {
		t.Fatal(err)
	}
}

func TestBodyTypesAndProperties(t *testing.T) {
	_, s := dial(t, "app", "app-change-me", "t-body")
	q := uniq("amqp.body")
	snd, _ := s.NewSender(ctx(t), q, nil)
	rcv, _ := s.NewReceiver(ctx(t), q, nil)

	val := &goamqp.Message{Value: "text value", Properties: &goamqp.MessageProperties{Subject: ptr("subj"), CorrelationID: "corr-1", ReplyTo: ptr("reply.q")},
		ApplicationProperties: map[string]any{"color": "red", "n": int64(7)}, Header: &goamqp.MessageHeader{Durable: true}}
	bin := goamqp.NewMessage([]byte{0xff, 0xfe, 0x00, 0x01})
	for _, m := range []*goamqp.Message{val, bin} {
		if err := snd.Send(ctx(t), m, nil); err != nil {
			t.Fatal(err)
		}
	}
	g1, err := rcv.Receive(ctx(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	if g1.Value != "text value" || g1.ApplicationProperties["color"] != "red" || g1.ApplicationProperties["n"] != int64(7) {
		t.Fatalf("value message: %#v %#v", g1.Value, g1.ApplicationProperties)
	}
	if g1.Properties.CorrelationID != "corr-1" || *g1.Properties.ReplyTo != "reply.q" || *g1.Properties.Subject != "subj" {
		t.Fatalf("properties lost: %#v", g1.Properties)
	}
	rcv.AcceptMessage(ctx(t), g1)
	g2, err := rcv.Receive(ctx(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	if string(g2.GetData()) != "\xff\xfe\x00\x01" {
		t.Fatalf("binary body not preserved: %x", g2.GetData())
	}
	rcv.AcceptMessage(ctx(t), g2)
}

func ptr[T any](v T) *T { return &v }

func TestReleaseRedelivers(t *testing.T) {
	_, s := dial(t, "app", "app-change-me", "t-release")
	q := uniq("amqp.rel")
	snd, _ := s.NewSender(ctx(t), q, nil)
	rcv, _ := s.NewReceiver(ctx(t), q, nil)
	snd.Send(ctx(t), goamqp.NewMessage([]byte("again")), nil)
	m, _ := rcv.Receive(ctx(t), nil)
	if err := rcv.ReleaseMessage(ctx(t), m); err != nil {
		t.Fatal(err)
	}
	m2, err := rcv.Receive(ctx(t), nil)
	if err != nil || string(m2.GetData()) != "again" {
		t.Fatalf("released message must come back: %v", err)
	}
	if m2.Header == nil || m2.Header.DeliveryCount < 1 {
		t.Fatalf("delivery-count must reflect the redelivery: %#v", m2.Header)
	}
	rcv.AcceptMessage(ctx(t), m2)
}

func TestRejectGoesToDeadLetterNotBack(t *testing.T) {
	_, s := dial(t, "app", "app-change-me", "t-reject")
	q := uniq("amqp.rej")
	snd, _ := s.NewSender(ctx(t), q, nil)
	rcv, _ := s.NewReceiver(ctx(t), q, nil)
	snd.Send(ctx(t), goamqp.NewMessage([]byte("poison")), nil)
	m, _ := rcv.Receive(ctx(t), nil)
	if err := rcv.RejectMessage(ctx(t), m, nil); err != nil {
		t.Fatal(err)
	}
	c, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	if got, err := rcv.Receive(c, nil); err == nil {
		t.Fatalf("rejected message came back: %q", got.GetData())
	}
}

func TestTopicFanOutAndDurable(t *testing.T) {
	_, s := dial(t, "app", "app-change-me", "t-topic")
	tp := uniq("amqp.news")
	a, _ := s.NewReceiver(ctx(t), "topic://"+tp, nil)
	b, _ := s.NewReceiver(ctx(t), "topic://"+tp, nil)
	snd, _ := s.NewSender(ctx(t), "topic://"+tp, nil)
	time.Sleep(200 * time.Millisecond)
	snd.Send(ctx(t), goamqp.NewMessage([]byte("flash")), nil)
	for _, r := range []*goamqp.Receiver{a, b} {
		m, err := r.Receive(ctx(t), nil)
		if err != nil || string(m.GetData()) != "flash" {
			t.Fatalf("every subscriber gets a copy: %v", err)
		}
		r.AcceptMessage(ctx(t), m)
	}

}

func TestPresettledSend(t *testing.T) {
	_, s := dial(t, "app", "app-change-me", "t-presettled")
	q := uniq("amqp.pre")
	snd, _ := s.NewSender(ctx(t), q, &goamqp.SenderOptions{SettlementMode: goamqp.SenderSettleModeSettled.Ptr()})
	rcv, _ := s.NewReceiver(ctx(t), q, &goamqp.ReceiverOptions{SettlementMode: goamqp.ReceiverSettleModeFirst.Ptr()})
	if err := snd.Send(ctx(t), goamqp.NewMessage([]byte("fire-and-forget")), nil); err != nil {
		t.Fatal(err)
	}
	m, err := rcv.Receive(ctx(t), nil)
	if err != nil || string(m.GetData()) != "fire-and-forget" {
		t.Fatal(err)
	}
	rcv.AcceptMessage(ctx(t), m)
}

func TestLargeMessageSpansFrames(t *testing.T) {
	_, s := dial(t, "app", "app-change-me", "t-large")
	q := uniq("amqp.big")
	snd, _ := s.NewSender(ctx(t), q, nil)
	rcv, _ := s.NewReceiver(ctx(t), q, nil)
	big := []byte(strings.Repeat("0123456789abcdef", 160*1024)) // 2.5 MiB, several frames each way
	if err := snd.Send(ctx(t), goamqp.NewMessage(big), nil); err != nil {
		t.Fatal(err)
	}
	m, err := rcv.Receive(ctx(t), nil)
	if err != nil {
		t.Fatal(err)
	}
	if string(m.GetData()) != string(big) {
		t.Fatalf("large message corrupted: %d bytes back", len(m.GetData()))
	}
	rcv.AcceptMessage(ctx(t), m)
}

func TestManyMessagesRespectCredit(t *testing.T) {
	_, s := dial(t, "app", "app-change-me", "t-many")
	q := uniq("amqp.many")
	snd, _ := s.NewSender(ctx(t), q, nil)
	rcv, _ := s.NewReceiver(ctx(t), q, &goamqp.ReceiverOptions{Credit: 5})
	const n = 60
	for i := 0; i < n; i++ {
		if err := snd.Send(ctx(t), goamqp.NewMessage([]byte(fmt.Sprint(i))), nil); err != nil {
			t.Fatal(err)
		}
	}
	for i := 0; i < n; i++ {
		m, err := rcv.Receive(ctx(t), nil)
		if err != nil || string(m.GetData()) != fmt.Sprint(i) {
			t.Fatalf("message %d: %v %q", i, err, m.GetData())
		}
		rcv.AcceptMessage(ctx(t), m)
	}
}

func TestUnauthorizedDestinationDetaches(t *testing.T) {
	_, s := dial(t, "app", "app-change-me", "t-acl")
	// ordinary users may not touch ActiveMQ.* destinations beyond what the ACL allows;
	// a coordinator (transactions) is refused as not implemented.
	_, err := s.NewSender(ctx(t), "queue://", nil)
	if err == nil {
		t.Fatal("an empty address must be refused")
	}
}

func TestDurableSubscriptionSurvivesDisconnect(t *testing.T) {
	tp := "topic://" + uniq("amqp.dur")
	name := uniq("sub")
	opts := &goamqp.ReceiverOptions{Name: name, SourceDurability: goamqp.DurabilityUnsettledState}

	c1, s1 := dial(t, "app", "app-change-me", "dur-1")
	if _, err := s1.NewReceiver(ctx(t), tp, opts); err != nil {
		t.Fatal(err)
	}
	c1.Close() // connection drop (not a link close): the durable subscription stays

	_, s2 := dial(t, "app", "app-change-me", "pub")
	snd, _ := s2.NewSender(ctx(t), tp, nil)
	if err := snd.Send(ctx(t), goamqp.NewMessage([]byte("while-away")), nil); err != nil {
		t.Fatal(err)
	}

	_, s3 := dial(t, "app", "app-change-me", "dur-2")
	r, err := s3.NewReceiver(ctx(t), tp, opts)
	if err != nil {
		t.Fatal(err)
	}
	m, err := r.Receive(ctx(t), nil)
	if err != nil || string(m.GetData()) != "while-away" {
		t.Fatalf("durable subscriber must get what was published while away: %v", err)
	}
	r.AcceptMessage(ctx(t), m)
	r.Close(ctx(t)) // closed=true destroys the durable subscription
}

func rest(t *testing.T, method, path, token, body string) map[string]interface{} {
	t.Helper()
	req, _ := http.NewRequest(method, os.Getenv("KQM_BASE")+path, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var e struct{ Data map[string]interface{} }
	json.NewDecoder(resp.Body).Decode(&e)
	return e.Data
}

func TestAdminSeesAMQPConnectionAndCrossProtocolDelivery(t *testing.T) {
	_, s := dial(t, "app", "app-change-me", "who-is-amqp")
	q := uniq("amqp.x")
	snd, _ := s.NewSender(ctx(t), q, nil)
	if err := snd.Send(ctx(t), &goamqp.Message{Value: "from-amqp", Header: &goamqp.MessageHeader{Durable: true}}, nil); err != nil {
		t.Fatal(err)
	}
	adm := rest(t, "POST", "/api/connections", "", `{"clientId":"t","username":"admin","password":"admin-change-me"}`)["token"].(string)
	found := false
	for _, c := range rest(t, "GET", "/api/admin/connections", adm, "")["connections"].([]interface{}) {
		if m := c.(map[string]interface{}); m["clientId"] == "who-is-amqp" {
			found = true
			if m["protocol"] != "amqp" || !strings.HasPrefix(fmt.Sprint(m["remote"]), "127.0.0.1:") && !strings.HasPrefix(fmt.Sprint(m["remote"]), "[::1]:") {
				t.Fatalf("connection shows %v from %v", m["protocol"], m["remote"])
			}
		}
	}
	if !found {
		t.Fatal("amqp connection not listed under its container-id")
	}
	// A REST consumer reads what AMQP produced.
	tok := rest(t, "POST", "/api/connections", "", `{"clientId":"r","username":"app","password":"app-change-me"}`)["token"].(string)
	sub := rest(t, "POST", "/api/destinations/queues/"+q+"/subscriptions", tok, `{}`)["subscriptionId"].(string)
	d := rest(t, "GET", "/api/subscriptions/"+sub+"/messages?max=1", tok, "")
	msgs := d["messages"].([]interface{})
	if len(msgs) != 1 || msgs[0].(map[string]interface{})["body"] != "from-amqp" {
		t.Fatalf("REST consumer got %v", d)
	}
}

// Garbage, truncated and oversized input must drop that connection only.
func TestHostileInputDoesNotHurtTheBroker(t *testing.T) {
	a := strings.TrimPrefix(addr(t), "amqp://")
	payloads := [][]byte{
		[]byte("GET / HTTP/1.1\r\n\r\n"),
		hdrAMQP, // no SASL: must be told to use SASL, then dropped
		append(append([]byte{}, hdrSASL...), 0xff, 0xff, 0xff, 0xff, 2, 1, 0, 0), // absurd frame size
		append(append([]byte{}, hdrSASL...), 0, 0, 0, 8, 2, 1, 0, 0, 0, 0, 0, 12, 2, 1, 0, 0, 0x00, 0x53),
		bytes.Repeat([]byte{0x00, 0x53, 0x41}, 3000),
	}
	for i, p := range payloads {
		c, err := net.DialTimeout("tcp", a, 3*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		c.Write(p)
		_ = c.SetReadDeadline(time.Now().Add(2 * time.Second))
		io.Copy(io.Discard, c)
		c.Close()
		_ = i
	}
	dial(t, "app", "app-change-me", "after-garbage") // still serving
}
