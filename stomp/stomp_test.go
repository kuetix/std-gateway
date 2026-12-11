package stomp

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"time"
)

// Frame codec tests run anywhere; the session tests need a running broker
// (make run) and are skipped without KQM_BASE (e.g. http://127.0.0.1:8161).

func TestCodecRoundTrip(t *testing.T) {
	// Without content-length the body ends at the first NUL, per the spec.
	f, err := ReadFrame(bufio.NewReader(strings.NewReader("SEND\n\nhi\x00there\x00")), true)
	if err != nil || string(f.Body) != "hi" {
		t.Fatalf("%v %q", err, f.Body)
	}
	b := Encode("SEND", [][2]string{{"destination", "/queue/a:b"}, {"x", "l1\nl2"}, {"content-length", "8"}}, []byte("hi\x00there"), true)
	f, err = ReadFrame(bufio.NewReader(strings.NewReader("\n\r\n"+string(b))), true)
	if err != nil {
		t.Fatal(err)
	}
	if f.Headers["destination"] != "/queue/a:b" || f.Headers["x"] != "l1\nl2" || string(f.Body) != "hi\x00there" {
		t.Fatalf("round trip lost data: %#v", f)
	}
}

func TestFirstHeaderWins(t *testing.T) {
	f, err := ReadFrame(bufio.NewReader(strings.NewReader("SEND\na:1\na:2\n\nx\x00")), true)
	if err != nil || f.Headers["a"] != "1" {
		t.Fatalf("%v %#v", err, f)
	}
}

func TestParseDestination(t *testing.T) {
	d, err := ParseDestination("/topic/news.*")
	if err != nil || d.Kind != "topic" || d.Name != "news.*" {
		t.Fatalf("%v %#v", err, d)
	}
	if _, err := ParseDestination("/temp-queue/x"); err == nil {
		t.Fatal("temp destinations are unsupported and must be refused")
	}
}

// ---- live broker

type cli struct {
	t *testing.T
	c net.Conn
	r *bufio.Reader
}

func dial(t *testing.T, login, pass string, extra ...string) (*cli, *Frame) {
	base := os.Getenv("KQM_BASE")
	if base == "" {
		t.Skip("KQM_BASE not set; start the broker with `make run`")
	}
	addr := os.Getenv("KQM_STOMP")
	if addr == "" {
		addr = "127.0.0.1:61613"
	}
	c, err := net.DialTimeout("tcp", addr, 3*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	x := &cli{t: t, c: c, r: bufio.NewReader(c)}
	h := [][2]string{{"accept-version", "1.2"}, {"login", login}, {"passcode", pass}}
	for i := 0; i+1 < len(extra); i += 2 {
		h = append(h, [2]string{extra[i], extra[i+1]})
	}
	x.send("CONNECT", h, "")
	return x, x.read()
}

func (x *cli) send(cmd string, h [][2]string, body string) {
	if _, err := x.c.Write(Encode(cmd, h, []byte(body), false)); err != nil {
		x.t.Fatal(err)
	}
}

func (x *cli) read() *Frame {
	_ = x.c.SetReadDeadline(time.Now().Add(8 * time.Second))
	f, err := ReadFrame(x.r, true)
	if err != nil {
		x.t.Fatalf("read: %v", err)
	}
	return f
}

func (x *cli) none(d time.Duration) {
	_ = x.c.SetReadDeadline(time.Now().Add(d))
	if f, err := ReadFrame(x.r, true); err == nil {
		x.t.Fatalf("unexpected frame %s %v", f.Command, f.Headers)
	}
}

func uniq(p string) string { return fmt.Sprintf("%s.%d", p, time.Now().UnixNano()%1e9) }

func connect(t *testing.T) *cli {
	x, f := dial(t, "app", "app-change-me")
	if f.Command != "CONNECTED" || f.Headers["version"] != "1.2" {
		t.Fatalf("got %s %v", f.Command, f.Headers)
	}
	return x
}

func TestBadCredentials(t *testing.T) {
	_, f := dial(t, "app", "wrong")
	if f.Command != "ERROR" {
		t.Fatalf("got %s", f.Command)
	}
}

func TestSendReceiveAutoAndReceipt(t *testing.T) {
	x := connect(t)
	q := "/queue/" + uniq("stomp.auto")
	x.send("SUBSCRIBE", [][2]string{{"id", "s1"}, {"destination", q}}, "")
	x.send("SEND", [][2]string{{"destination", q}, {"persistent", "true"}, {"receipt", "r1"}, {"color", "red"}}, "hello")
	if f := x.read(); f.Command != "RECEIPT" || f.Headers["receipt-id"] != "r1" {
		t.Fatalf("want receipt, got %s %v", f.Command, f.Headers)
	}
	m := x.read()
	if m.Command != "MESSAGE" || string(m.Body) != "hello" || m.Headers["subscription"] != "s1" || m.Headers["color"] != "red" || m.Headers["destination"] != q {
		t.Fatalf("bad message: %s %v %q", m.Command, m.Headers, m.Body)
	}
	x.send("DISCONNECT", [][2]string{{"receipt", "bye"}}, "")
	if f := x.read(); f.Command != "RECEIPT" {
		t.Fatalf("got %s", f.Command)
	}
}

func TestJSONBodyRoundTrips(t *testing.T) {
	x := connect(t)
	q := "/queue/" + uniq("stomp.json")
	x.send("SUBSCRIBE", [][2]string{{"id", "s"}, {"destination", q}}, "")
	x.send("SEND", [][2]string{{"destination", q}, {"content-type", "application/json"}}, `{"n":1}`)
	m := x.read()
	if m.Headers["content-type"] != "application/json" || strings.ReplaceAll(string(m.Body), " ", "") != `{"n":1}` {
		t.Fatalf("%v %q", m.Headers, m.Body)
	}
}

func TestClientAckAndNackRedelivery(t *testing.T) {
	x := connect(t)
	q := "/queue/" + uniq("stomp.ack")
	x.send("SUBSCRIBE", [][2]string{{"id", "s"}, {"destination", q}, {"ack", "client-individual"}}, "")
	x.send("SEND", [][2]string{{"destination", q}, {"persistent", "true"}}, "one")
	m := x.read()
	x.send("NACK", [][2]string{{"id", m.Headers["ack"]}}, "")
	m2 := x.read()
	if string(m2.Body) != "one" || m2.Headers["redelivered"] != "true" {
		t.Fatalf("nack must redeliver: %v", m2.Headers)
	}
	x.send("ACK", [][2]string{{"id", m2.Headers["ack"]}, {"receipt", "a"}}, "")
	if f := x.read(); f.Command != "RECEIPT" {
		t.Fatalf("got %s", f.Command)
	}
	x.none(700 * time.Millisecond) // acked: must not come back
}

func TestTopicFanOutWildcard(t *testing.T) {
	a, b := connect(t), connect(t)
	base := uniq("stomp.news")
	a.send("SUBSCRIBE", [][2]string{{"id", "a"}, {"destination", "/topic/" + base + ".sport"}}, "")
	b.send("SUBSCRIBE", [][2]string{{"id", "b"}, {"destination", "/topic/" + base + ".*"}}, "")
	time.Sleep(200 * time.Millisecond)
	a.send("SEND", [][2]string{{"destination", "/topic/" + base + ".sport"}}, "goal")
	a.send("SEND", [][2]string{{"destination", "/topic/" + base + ".tech"}}, "chip")
	if m := a.read(); string(m.Body) != "goal" {
		t.Fatalf("a got %q", m.Body)
	}
	got := []string{string(b.read().Body), string(b.read().Body)}
	if !(got[0] == "goal" && got[1] == "chip" || got[0] == "chip" && got[1] == "goal") {
		t.Fatalf("wildcard sub got %v", got)
	}
	a.none(500 * time.Millisecond) // exact sub must not see .tech
}

func TestTransactionCommitAbort(t *testing.T) {
	x := connect(t)
	q := "/queue/" + uniq("stomp.tx")
	x.send("SUBSCRIBE", [][2]string{{"id", "s"}, {"destination", q}}, "")
	x.send("BEGIN", [][2]string{{"transaction", "t1"}}, "")
	x.send("SEND", [][2]string{{"destination", q}, {"transaction", "t1"}, {"persistent", "true"}}, "staged")
	x.none(600 * time.Millisecond)
	x.send("COMMIT", [][2]string{{"transaction", "t1"}}, "")
	if m := x.read(); string(m.Body) != "staged" {
		t.Fatalf("got %q", m.Body)
	}
	x.send("BEGIN", [][2]string{{"transaction", "t2"}}, "")
	x.send("SEND", [][2]string{{"destination", q}, {"transaction", "t2"}, {"persistent", "true"}}, "gone")
	x.send("ABORT", [][2]string{{"transaction", "t2"}}, "")
	x.none(600 * time.Millisecond)
}

func TestUnsupportedDestinationIsError(t *testing.T) {
	x := connect(t)
	x.send("SEND", [][2]string{{"destination", "/temp-queue/x"}}, "")
	if f := x.read(); f.Command != "ERROR" {
		t.Fatalf("got %s", f.Command)
	}
}

func adminGet(t *testing.T, path string) map[string]interface{} {
	t.Helper()
	base := os.Getenv("KQM_BASE")
	post := func(url, tok, body string) map[string]interface{} {
		req, _ := http.NewRequest("POST", url, strings.NewReader(body))
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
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
	tok := post(base+"/api/connections", "", `{"clientId":"t","username":"admin","password":"admin-change-me"}`)["token"].(string)
	req, _ := http.NewRequest("GET", base+path, nil)
	req.Header.Set("Authorization", "Bearer "+tok)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var e struct{ Data map[string]interface{} }
	json.NewDecoder(resp.Body).Decode(&e)
	return e.Data
}

func TestConnectionShowsProtocolAndRealPeer(t *testing.T) {
	x, f := dial(t, "app", "app-change-me", "client-id", "who-am-i")
	if f.Command != "CONNECTED" {
		t.Fatal(f.Command)
	}
	local := x.c.LocalAddr().String()
	var found map[string]interface{}
	for _, c := range adminGet(t, "/api/admin/connections")["connections"].([]interface{}) {
		if m := c.(map[string]interface{}); m["clientId"] == "who-am-i" {
			found = m
		}
	}
	if found == nil {
		t.Fatal("stomp connection not listed")
	}
	if found["protocol"] != "stomp" || found["remote"] != local {
		t.Fatalf("want stomp from %s, got %v from %v", local, found["protocol"], found["remote"])
	}
}

func TestRestClientCannotForgeProtocol(t *testing.T) {
	base := os.Getenv("KQM_BASE")
	if base == "" {
		t.Skip("KQM_BASE not set")
	}
	req, _ := http.NewRequest("POST", base+"/api/connections", strings.NewReader(`{"clientId":"forger","username":"app","password":"app-change-me"}`))
	for k, v := range map[string]string{"X-Kqm-Protocol": "stomp", "X-Kqm-Remote": "6.6.6.6:1", "Kqmprotocol": "amqp", "Kqmremote": "6.6.6.6:2", "X-Kqm-Adapter": "guess"} {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	for _, c := range adminGet(t, "/api/admin/connections")["connections"].([]interface{}) {
		if m := c.(map[string]interface{}); m["clientId"] == "forger" {
			if m["protocol"] != "rest" || strings.HasPrefix(fmt.Sprint(m["remote"]), "6.6.6.6") {
				t.Fatalf("forged: %v", m)
			}
			return
		}
	}
	t.Fatal("forger connection not listed")
}

func putProtocol(t *testing.T, name string, on bool) {
	t.Helper()
	base := os.Getenv("KQM_BASE")
	req, _ := http.NewRequest("POST", base+"/api/connections", strings.NewReader(`{"clientId":"p","username":"admin","password":"admin-change-me"}`))
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	var e struct{ Data map[string]interface{} }
	json.NewDecoder(resp.Body).Decode(&e)
	resp.Body.Close()
	req, _ = http.NewRequest("PUT", base+"/api/admin/protocols/"+name, strings.NewReader(fmt.Sprintf(`{"enabled":%v}`, on)))
	req.Header.Set("Authorization", "Bearer "+e.Data["token"].(string))
	resp, err = http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != 200 {
		t.Fatalf("PUT protocol %s=%v: %v %v", name, on, err, resp)
	}
	resp.Body.Close()
}

func TestSwitchingStompOffDropsClientsAndRefusesNew(t *testing.T) {
	x := connect(t)
	putProtocol(t, "stomp", false)
	t.Cleanup(func() { putProtocol(t, "stomp", true) })
	_ = x.c.SetReadDeadline(time.Now().Add(3 * time.Second))
	if _, err := ReadFrame(x.r, true); err == nil {
		t.Fatal("an open STOMP connection must be dropped when the protocol is switched off")
	}
	if c, err := net.DialTimeout("tcp", "127.0.0.1:61613", time.Second); err == nil {
		c.Close()
		t.Fatal("port must be closed while switched off")
	}
	putProtocol(t, "stomp", true)
	connect(t) // serving again
}
