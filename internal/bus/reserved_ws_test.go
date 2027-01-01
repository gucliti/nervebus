package bus

import (
	"os"
	"regexp"
	"slices"
	"testing"
)

// A workspace named like a mail subject root would be routed as mail, so ws and to_ws refuse
// inbox, bcast and direct (exact match); longer names are fine.
func TestReservedWorkspaceTokens(t *testing.T) {
	t.Parallel()
	for _, ws := range []string{"inbox", "bcast", "direct"} {
		if !IsReservedWorkspace(ws) {
			t.Errorf("%q must be reserved", ws)
		}
		for field, mutate := range map[string]func(*Envelope){
			"ws":    func(e *Envelope) { e.WS = ws },
			"to_ws": func(e *Envelope) { e.ToWS = ws },
		} {
			e := Envelope{Team: "t", ToTeam: "t", WS: "w1", ToWS: "w2", From: "a", To: "b", Kind: KindRequest, Delivery: DeliveryDirect}
			mutate(&e)
			if _, err := e.Subject(); err == nil {
				t.Errorf("%s=%q must be rejected", field, ws)
			}
		}
	}
	for _, ws := range []string{"bcast-1", "direct2", "Inbox", "web_ui"} {
		if IsReservedWorkspace(ws) {
			t.Errorf("%q must stay valid", ws)
		}
	}
}

// TestReservedWorkspaceParityWithWebForm keeps the console's client-side mirror list in sync
// with the Go mail-subject tokens so the form cannot drift back into accepting them.
func TestReservedWorkspaceParityWithWebForm(t *testing.T) {
	t.Parallel()
	raw, err := os.ReadFile("../../web/src/principalForm.ts")
	if err != nil {
		t.Fatalf("read web principalForm.ts: %v", err)
	}
	m := regexp.MustCompile(`RESERVED_WORKSPACES\s*=\s*\[([^\]]*)\]`).FindSubmatch(raw)
	if m == nil {
		t.Fatal("web/src/principalForm.ts must declare RESERVED_WORKSPACES = [...]")
	}
	var webTokens []string
	for _, q := range regexp.MustCompile(`['"]([^'"]+)['"]`).FindAllSubmatch(m[1], -1) {
		webTokens = append(webTokens, string(q[1]))
	}
	goTokens := []string{ReservedInboxToken, ReservedBcastToken, ReservedDirectToken}
	slices.Sort(webTokens)
	slices.Sort(goTokens)
	if !slices.Equal(webTokens, goTokens) {
		t.Fatalf("web RESERVED_WORKSPACES = %v, internal/bus reserved tokens = %v", webTokens, goTokens)
	}
}
