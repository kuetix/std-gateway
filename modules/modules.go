package modules

import (
	di "github.com/kuetix/container"
	StdCoreModule "github.com/kuetix/std-core/modules"
	gateway "github.com/kuetix/std-gateway"
	"github.com/kuetix/std-gateway/bridge"
)

func init() {
	di.Boot()
}

func Enable() {
	StdCoreModule.Enable()
}

// Shutdown closes every protocol listener and its open connections; call it
// before the process exits.
func Shutdown() error {
	bridge.Default.Close() // before the listeners: it calls this broker's REST API
	gateway.Default.CloseAll()
	return nil
}
