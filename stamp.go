package gateway

import (
	"crypto/rand"
	"crypto/subtle"
	"encoding/hex"
	"net"
	"net/http"
	"sync"
)

// Peer describes who is really on the far end of a connection. Protocol
// adapters know it (they own the socket); REST requests carry it implicitly.
type Peer struct {
	Remote   string // ip:port
	Protocol string // stomp | openwire | amqp | rest
	Agent    string // client library / user agent, if any
}

// NewSecret returns a random per-process secret shared by the adapters and the
// stamping middleware.
func NewSecret() string {
	b := make([]byte, 16)
	_, _ = rand.Read(b)
	return hex.EncodeToString(b)
}

var (
	secretOnce sync.Once
	secret     string
)

// Secret is the process-wide adapter secret, created on first use. The
// listener transitions hand it to the adapters they start, and the application
// hands the same value to Stamp, so no value has to be threaded through main.
func Secret() string {
	secretOnce.Do(func() { secret = NewSecret() })
	return secret
}

// Stamp is HTTP middleware that decides the Kqmremote / Kqmprotocol / Kqmagent
// headers the WSL workflows record on a connection. A client-supplied value is
// NEVER trusted: for plain REST the broker overwrites them from the socket. Only
// a loopback request that proves it is one of our adapters (the shared secret)
// may state the real remote address of the protocol client it fronts.
func Stamp(secret string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			host, _, err := net.SplitHostPort(r.RemoteAddr)
			if err != nil {
				host = r.RemoteAddr
			}
			ip := net.ParseIP(host)
			trusted := secret != "" && ip != nil && ip.IsLoopback() &&
				subtle.ConstantTimeCompare([]byte(r.Header.Get("X-Kqm-Adapter")), []byte(secret)) == 1

			remote, proto, agent := r.RemoteAddr, "rest", r.Header.Get("User-Agent")
			if trusted {
				remote, proto, agent = r.Header.Get("X-Kqm-Remote"), r.Header.Get("X-Kqm-Protocol"), r.Header.Get("X-Kqm-Agent")
			}
			for _, h := range []string{"X-Kqm-Adapter", "X-Kqm-Remote", "X-Kqm-Protocol", "X-Kqm-Agent", "Kqmremote", "Kqmprotocol", "Kqmagent"} {
				r.Header.Del(h)
			}
			r.Header.Set("Kqmremote", remote)
			r.Header.Set("Kqmprotocol", proto)
			r.Header.Set("Kqmagent", agent)
			next.ServeHTTP(w, r)
		})
	}
}
