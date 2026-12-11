package gateway

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func stamped(t *testing.T, secret string, hdr map[string]string) http.Header {
	t.Helper()
	var got http.Header
	h := Stamp("s3cret")(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { got = r.Header.Clone() }))
	req := httptest.NewRequest("POST", "/api/connections", nil)
	req.RemoteAddr = "127.0.0.1:5555"
	req.Header.Set("User-Agent", "curl/8")
	for k, v := range hdr {
		req.Header.Set(k, v)
	}
	if secret != "" {
		req.Header.Set("X-Kqm-Adapter", secret)
	}
	h.ServeHTTP(httptest.NewRecorder(), req)
	return got
}

func TestStampRestUsesSocket(t *testing.T) {
	h := stamped(t, "", map[string]string{"Kqmremote": "6.6.6.6:1", "X-Kqm-Remote": "6.6.6.6:2", "Kqmprotocol": "amqp"})
	if h.Get("Kqmremote") != "127.0.0.1:5555" || h.Get("Kqmprotocol") != "rest" || h.Get("Kqmagent") != "curl/8" {
		t.Fatalf("forged headers leaked through: %v", h)
	}
}

func TestStampWrongSecretNotTrusted(t *testing.T) {
	h := stamped(t, "guess", map[string]string{"X-Kqm-Remote": "6.6.6.6:2", "X-Kqm-Protocol": "stomp"})
	if h.Get("Kqmremote") != "127.0.0.1:5555" || h.Get("Kqmprotocol") != "rest" {
		t.Fatalf("%v", h)
	}
}

func TestStampAdapterIsTrustedAndSecretStripped(t *testing.T) {
	h := stamped(t, "s3cret", map[string]string{"X-Kqm-Remote": "10.1.2.3:4000", "X-Kqm-Protocol": "stomp", "X-Kqm-Agent": "app-1"})
	if h.Get("Kqmremote") != "10.1.2.3:4000" || h.Get("Kqmprotocol") != "stomp" || h.Get("Kqmagent") != "app-1" {
		t.Fatalf("%v", h)
	}
	for k := range h {
		if strings.EqualFold(k, "X-Kqm-Adapter") {
			t.Fatal("secret must not reach workflows")
		}
	}
}

func TestStampNonLoopbackNeverTrusted(t *testing.T) {
	var got http.Header
	h := Stamp("s3cret")(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { got = r.Header.Clone() }))
	req := httptest.NewRequest("POST", "/", nil)
	req.RemoteAddr = "203.0.113.9:1234"
	req.Header.Set("X-Kqm-Adapter", "s3cret")
	req.Header.Set("X-Kqm-Remote", "1.1.1.1:1")
	h.ServeHTTP(httptest.NewRecorder(), req)
	if got.Get("Kqmremote") != "203.0.113.9:1234" {
		t.Fatalf("%v", got)
	}
}
