// Package transitions exposes the protocol gateway to WSL. A workflow declares
// which protocols the broker speaks (listener.Start), and the admin workflows
// list and switch them (listener.List, listener.Set). The frame codecs and
// session loops stay in Go: they are long-lived socket servers, not steps.
package transitions

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/kuetix/engine/engine/domain"
	"github.com/kuetix/engine/engine/domain/interfaces"
	"github.com/kuetix/engine/engine/workflow"
	gateway "github.com/kuetix/std-gateway"
	"github.com/kuetix/std-gateway/amqp"
	"github.com/kuetix/std-gateway/mqtt"
	"github.com/kuetix/std-gateway/stomp"
	"github.com/kuetix/std-gateway/ws"
)

type listenerTransitions struct{ workflow.BaseServiceTransition }

func NewListenerTransitions() interfaces.ServiceTransitions { return &listenerTransitions{} }

type m = map[string]interface{}

func ok(resp interface{}) (r domain.FlowStepResult) {
	r.Success, r.StatusCode, r.Response = true, http.StatusOK, resp
	return
}

func str(c map[string]interface{}, k string) string { s, _ := c[k].(string); return s }

// Announce lists a connector that cannot be switched off (the REST API), so
// the console shows every transport in one table.
//
// config: name, address.
func (t *listenerTransitions) Announce(config map[string]interface{}) domain.FlowStepResult {
	name, addr := str(config, "name"), str(config, "address")
	if name == "" {
		return domain.FlowStepResult{Error: fmt.Errorf("gateway: name is required"), StatusCode: http.StatusBadRequest}
	}
	gateway.Default.AddFixed(name, addr)
	return ok(m{"announced": name})
}

// Start registers and starts a protocol listener.
//
// config: protocol (stomp | amqp | ws | mqtt), address (":61613"; empty or "off" skips the
// protocol entirely), rest (the broker's REST base URL, which the adapter
// calls on loopback so auth, ACLs and routing stay in the broker's workflows),
// stored (the persisted on/off choice: the string "false" registers it
// switched off, anything else, including empty, starts it).
//
// Answers {started, enabled, address}. A port that is already taken is not a
// step error: the protocol stays registered and switched off with the reason
// in {error}, so one busy port cannot stop the broker from booting.
func (t *listenerTransitions) Start(config map[string]interface{}) domain.FlowStepResult {
	proto, addr, rest := strings.ToLower(str(config, "protocol")), str(config, "address"), str(config, "rest")
	if addr == "" || addr == "off" {
		return ok(m{"started": false, "enabled": false, "reason": "no address: protocol disabled"})
	}
	if rest == "" {
		return domain.FlowStepResult{Error: fmt.Errorf("gateway: rest (the broker's REST base URL) is required"), StatusCode: http.StatusBadRequest}
	}
	client := gateway.NewClient(rest)
	client.Secret = gateway.Secret()
	var l gateway.Listener
	switch proto {
	case "stomp":
		l = stomp.NewServer(client)
	case "amqp":
		l = amqp.NewServer(client)
	case "ws":
		l = ws.NewServer(client)
	case "mqtt":
		l = mqtt.NewServer(client)
	default:
		return domain.FlowStepResult{Error: fmt.Errorf("gateway: unknown protocol %q (stomp | amqp | ws | mqtt)", proto), StatusCode: http.StatusBadRequest}
	}
	on := str(config, "stored") != "false"
	err := gateway.Default.Add(proto, addr, l, on)
	out := m{"started": err == nil && on, "enabled": err == nil && on, "address": addr}
	if err != nil {
		out["error"] = err.Error()
	}
	return ok(out)
}

// List reports every transport connector: address, on/off, open connections.
func (t *listenerTransitions) List() domain.FlowStepResult {
	return ok(m{"protocols": gateway.Default.List()})
}

// Set switches a connector on or off; turning one off closes its open
// connections. A refusal (unknown name, the always-on REST API, a port in use)
// is {ok: false, error} and not a step error, so the workflow can answer with
// a proper status.
func (t *listenerTransitions) Set(name string, enabled bool) domain.FlowStepResult {
	info, err := gateway.Default.Set(name, enabled)
	out := m{"ok": err == nil, "protocol": info}
	if err != nil {
		out["error"] = err.Error()
	}
	return ok(out)
}

// Stop closes every listener and its connections (shutdown).
func (t *listenerTransitions) Stop() domain.FlowStepResult {
	gateway.Default.CloseAll()
	return ok(m{"stopped": true})
}
