// Package ws serves STOMP over WebSocket (ActiveMQ's ws:// transport): the same STOMP sessions as the
// TCP adapter, carried in WebSocket messages, so a browser (stomp.js and the like) can talk to the broker.
// Nothing is decided here: each session reaches the broker's workflows through its REST API.
package ws

import (
	"context"
	"net"
	"net/http"
	"sync"
	"time"

	"github.com/coder/websocket"

	"github.com/kuetix/std-gateway"
	"github.com/kuetix/std-gateway/stomp"
)

// Path is where the WebSocket endpoint lives (ActiveMQ uses the root; both work).
const Path = "/stomp"

// Server is a gateway.Listener: an HTTP server whose upgraded connections are STOMP sessions.
type Server struct {
	stomp *stomp.Server

	mu  sync.Mutex
	srv *http.Server
}

func NewServer(b *gateway.Client) *Server {
	s := stomp.NewServer(b)
	s.Protocol = "stomp-ws"
	return &Server{stomp: s}
}

func (s *Server) Listen(addr string) (net.Addr, error) {
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	s.stomp.Open()
	mux := http.NewServeMux()
	mux.HandleFunc(Path, s.handle)
	mux.HandleFunc("/", s.handle)
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	s.mu.Lock()
	s.srv = srv
	s.mu.Unlock()
	go func() { _ = srv.Serve(ln) }()
	return ln.Addr(), nil
}

func (s *Server) handle(w http.ResponseWriter, r *http.Request) {
	// Any Origin: a browser page must still log in (STOMP CONNECT with credentials), exactly as on the
	// TCP port, so the origin check would add nothing but a reason for a legitimate page to fail.
	c, err := websocket.Accept(w, r, &websocket.AcceptOptions{
		Subprotocols:       []string{"v12.stomp", "v11.stomp", "v10.stomp", "stomp"},
		InsecureSkipVerify: true,
	})
	if err != nil {
		return // Accept already answered
	}
	c.SetReadLimit(8 << 20)
	nc := websocket.NetConn(context.Background(), c, websocket.MessageText)
	s.stomp.Serve(&conn{Conn: nc, remote: remoteAddr(r)})
	_ = c.CloseNow()
}

// Close drops every session and stops listening.
func (s *Server) Close() {
	s.mu.Lock()
	srv := s.srv
	s.srv = nil
	s.mu.Unlock()
	s.stomp.Close() // sessions first: their sockets are hijacked, http.Server no longer owns them
	if srv != nil {
		_ = srv.Close()
	}
}

func (s *Server) Conns() int { return s.stomp.Conns() }

// conn reports the client's real address; the WebSocket's own is a placeholder.
type conn struct {
	net.Conn
	remote net.Addr
}

func (c *conn) RemoteAddr() net.Addr { return c.remote }

func remoteAddr(r *http.Request) net.Addr {
	a, err := net.ResolveTCPAddr("tcp", r.RemoteAddr)
	if err != nil {
		return &net.TCPAddr{}
	}
	return a
}
