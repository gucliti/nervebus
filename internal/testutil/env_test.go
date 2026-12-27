package testutil

import (
	"os"
	"testing"
)

func TestClearTestEnv(t *testing.T) {
	for _, name := range append([]string{"MSGBUS_TOKEN", "MSGBUS_URL", "MSGBUS_ANYTHING_ELSE"}, ambientEnv...) {
		t.Setenv(name, "x")
	}
	t.Setenv("NATS_SERVER_BIN", "/keep/me")
	ClearTestEnv()
	for _, name := range append([]string{"MSGBUS_TOKEN", "MSGBUS_URL", "MSGBUS_ANYTHING_ELSE"}, ambientEnv...) {
		if v, ok := os.LookupEnv(name); ok {
			t.Fatalf("%s still set to %q", name, v)
		}
	}
	if os.Getenv("NATS_SERVER_BIN") != "/keep/me" {
		t.Fatal("unrelated variables must survive")
	}
}
