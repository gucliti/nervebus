package bus

import "testing"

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
