package transitions

import (
	"net"
	"testing"
	"time"

	gateway "github.com/kuetix/std-gateway"
)

func reset() { gateway.Default = gateway.NewRegistry() }

func resp(t *testing.T, r interface{}) map[string]interface{} {
	t.Helper()
	return r.(map[string]interface{})
}

func TestStartSwitchAndStop(t *testing.T) {
	reset()
	defer gateway.Default.CloseAll()
	l := &listenerTransitions{}
	if r := l.Announce(map[string]interface{}{"name": "rest", "address": ":8161"}); r.Error != nil {
		t.Fatal(r.Error)
	}
	r := l.Start(map[string]interface{}{"protocol": "stomp", "address": "127.0.0.1:0", "rest": "http://127.0.0.1:1"})
	if r.Error != nil || resp(t, r.Response)["enabled"] != true {
		t.Fatalf("%+v", r)
	}
	list := resp(t, l.List().Response)["protocols"].([]gateway.Info)
	if len(list) != 2 || list[0].Name != "rest" || list[1].Name != "stomp" || !list[1].Enabled {
		t.Fatalf("%+v", list)
	}
	if s := resp(t, l.Set("stomp", false).Response); s["ok"] != true {
		t.Fatalf("%+v", s)
	}
	if s := resp(t, l.Set("rest", false).Response); s["ok"] != false || s["error"] == nil {
		t.Fatalf("the REST API must refuse to be switched off: %+v", s)
	}
	if s := resp(t, l.Set("nope", true).Response); s["ok"] != false {
		t.Fatalf("%+v", s)
	}
	l.Stop()
}

func TestStoredFalseRegistersItSwitchedOff(t *testing.T) {
	reset()
	l := &listenerTransitions{}
	r := resp(t, l.Start(map[string]interface{}{"protocol": "amqp", "address": "127.0.0.1:0", "rest": "http://127.0.0.1:1", "stored": "false"}).Response)
	if r["enabled"] != false || r["started"] != false {
		t.Fatalf("%+v", r)
	}
	if p := gateway.Default.List()[0]; p.Enabled || !p.Toggleable {
		t.Fatalf("must be listed, off and switchable: %+v", p)
	}
}

func TestEmptyOrOffAddressSkipsAndBadInputIsAStepError(t *testing.T) {
	reset()
	l := &listenerTransitions{}
	for _, a := range []string{"", "off"} {
		if r := resp(t, l.Start(map[string]interface{}{"protocol": "stomp", "address": a}).Response); r["started"] != false {
			t.Fatalf("%q: %+v", a, r)
		}
	}
	if len(gateway.Default.List()) != 0 {
		t.Fatal("a skipped protocol must not be registered")
	}
	if r := l.Start(map[string]interface{}{"protocol": "ftp", "address": ":1", "rest": "http://x"}); r.Error == nil {
		t.Fatal("unknown protocol must fail the step")
	}
	if r := l.Start(map[string]interface{}{"protocol": "stomp", "address": ":1"}); r.Error == nil {
		t.Fatal("missing rest must fail the step")
	}
}

// A busy port must not stop the broker booting: it stays listed, switched off,
// with the reason.
func TestPortInUseIsReportedNotFatal(t *testing.T) {
	reset()
	hold, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer hold.Close()
	l := &listenerTransitions{}
	r := l.Start(map[string]interface{}{"protocol": "stomp", "address": hold.Addr().String(), "rest": "http://127.0.0.1:1"})
	if r.Error != nil {
		t.Fatalf("a busy port must not be a step error: %v", r.Error)
	}
	out := resp(t, r.Response)
	if out["enabled"] != false || out["error"] == nil {
		t.Fatalf("%+v", out)
	}
	_ = time.Second
}

func TestSecretIsStable(t *testing.T) {
	if gateway.Secret() == "" || gateway.Secret() != gateway.Secret() {
		t.Fatal("the process secret must be created once")
	}
}
