package client

import (
	"testing"

	"github.com/gucliti/nervebus/internal/testutil"
)

func TestMain(m *testing.M) {
	testutil.ClearTestEnv()
	testutil.LeakCheckedExit(m.Run())
}
