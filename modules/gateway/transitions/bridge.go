package transitions

import (
	"fmt"
	"net/http"
	"strings"

	"github.com/kuetix/engine/engine/domain"
	"github.com/kuetix/engine/engine/domain/interfaces"
	"github.com/kuetix/engine/engine/workflow"
	gateway "github.com/kuetix/std-gateway"
	"github.com/kuetix/std-gateway/bridge"
)

type bridgeTransitions struct{ workflow.BaseServiceTransition }

func NewBridgeTransitions() interfaces.ServiceTransitions { return &bridgeTransitions{} }

// Start runs the static bridges declared in a JSON file (see package bridge for the format).
//
// config: file (path; empty or "off" means no bridges), rest (this broker's REST base URL, called on loopback).
// A missing or invalid file is a step error: a broker that was told to bridge must not boot without it.
func (t *bridgeTransitions) Start(config map[string]interface{}) domain.FlowStepResult {
	file, rest := str(config, "file"), str(config, "rest")
	if file == "" || file == "off" {
		return ok(m{"started": 0, "reason": "no bridges file"})
	}
	if rest == "" {
		return domain.FlowStepResult{Error: fmt.Errorf("bridge: rest (this broker's REST base URL) is required"), StatusCode: http.StatusBadRequest}
	}
	cfgs, err := bridge.Load(strings.TrimSpace(file))
	if err == nil {
		err = bridge.Default.Start(cfgs, rest, gateway.Secret())
	}
	if err != nil {
		return domain.FlowStepResult{Error: err, StatusCode: http.StatusBadRequest}
	}
	return ok(m{"started": len(cfgs)})
}

// List reports every bridge: state, counters, last error.
func (t *bridgeTransitions) List() domain.FlowStepResult {
	return ok(m{"bridges": bridge.Default.List()})
}

// Stop stops every bridge (shutdown).
func (t *bridgeTransitions) Stop() domain.FlowStepResult {
	bridge.Default.Close()
	return ok(m{"stopped": true})
}
