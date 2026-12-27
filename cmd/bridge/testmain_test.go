package main

import (
	"os"
	"testing"

	"github.com/gucliti/nervebus/internal/testutil"
)

// fullHubScale is read before ClearTestEnv wipes MSGBUS_*, so MSGBUS_SCALE=1 still selects
// the full 40 x 50 hub scale run.
var fullHubScale = os.Getenv("MSGBUS_SCALE") == "1"

func TestMain(m *testing.M) {
	testutil.ClearTestEnv()
	code := m.Run()
	testutil.CleanupTestArtifacts()
	testutil.LeakCheckedExit(code)
}
