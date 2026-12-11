package ws

import (
	"bufio"
	"bytes"
	"context"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/coder/websocket"

	"github.com/kuetix/std-gateway/stomp"
)

// Live test: start the broker (make run in kqm), set KQM_BASE; KQM_WS defaults to ws://127.0.0.1:61614/stomp.

func dial(t *testing.T) *websocket.Conn {
	if os.Getenv("KQM_BASE") == "" {
		t.Skip("KQM_BASE not set; start the broker with `make run`")
	}
	url := os.Getenv("KQM_WS")
	if url == "" {
		url = "ws://127.0.0.1:61614/stomp"
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	c, _, err := websocket.Dial(ctx, url, &websocket.DialOptions{Subprotocols: []string{"v12.stomp"}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.CloseNow() })
	return c
}

func send(t *testing.T, c *websocket.Conn, cmd string, h [][2]string, body string) {
	if err := c.Write(context.Background(), websocket.MessageText, stomp.Encode(cmd, h, []byte(body), false)); err != nil {
		t.Fatal(err)
	}
}

func read(t *testing.T, c *websocket.Conn) *stomp.Frame {
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	defer cancel()
	_, b, err := c.Read(ctx)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	f, err := stomp.ReadFrame(bufio.NewReader(bytes.NewReader(b)), true)
	if err != nil {
		t.Fatal(err)
	}
	return f
}

func login(t *testing.T) *websocket.Conn {
	c := dial(t)
	if c.Subprotocol() != "v12.stomp" {
		t.Fatalf("negotiated %q", c.Subprotocol())
	}
	send(t, c, "CONNECT", [][2]string{{"accept-version", "1.2"}, {"login", "app"}, {"passcode", "app-change-me"}}, "")
	if f := read(t, c); f.Command != "CONNECTED" {
		t.Fatalf("%s %v", f.Command, f.Headers)
	}
	return c
}

func TestStompOverWebSocketPubSub(t *testing.T) {
	c := login(t)
	q := fmt.Sprintf("/queue/ws.%d", time.Now().UnixNano()%1e9)
	send(t, c, "SEND", [][2]string{{"destination", q}, {"persistent", "true"}}, "over a websocket")
	send(t, c, "SUBSCRIBE", [][2]string{{"id", "1"}, {"destination", q}, {"ack", "auto"}}, "")
	f := read(t, c)
	if f.Command != "MESSAGE" || string(f.Body) != "over a websocket" {
		t.Fatalf("%s %q", f.Command, f.Body)
	}
}

func TestBadLoginIsRefused(t *testing.T) {
	c := dial(t)
	send(t, c, "CONNECT", [][2]string{{"accept-version", "1.2"}, {"login", "app"}, {"passcode", "wrong"}}, "")
	if f := read(t, c); f.Command != "ERROR" {
		t.Fatalf("%s", f.Command)
	}
}
