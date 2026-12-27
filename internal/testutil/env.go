package testutil

import (
	"os"
	"strings"
)

// ambientEnv names the non-MSGBUS_ variables the bridge and its clients read at start-up.
var ambientEnv = []string{
	"BRIDGE_AUTH_FILE", "BRIDGE_AUTH_DIR", "BRIDGE_ADDR", "BRIDGE_CORS_ORIGINS", "BRIDGE_WEB_DIR", "NATS_URL",
}

// ClearTestEnv removes every MSGBUS_* variable and the bridge's ambient settings from the
// process environment, so a test binary behaves the same in a shell that is logged in to a
// real bus. Call it first in a package TestMain; t.Setenv in individual tests still works.
func ClearTestEnv() {
	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); strings.HasPrefix(name, "MSGBUS_") {
			_ = os.Unsetenv(name)
		}
	}
	for _, name := range ambientEnv {
		_ = os.Unsetenv(name)
	}
}
