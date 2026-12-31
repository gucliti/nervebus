package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/testutil"
)

// The CLI side of testdata/client_contract.json, the one contract every client runs.
// Pi runs the same file in integrations/pi/nervebus.test.mjs.

type routeOverride map[string]string

type contractCase struct {
	Name      string         `json:"name"`
	AppliesTo []string       `json:"applies_to"`
	Override  routeOverride  `json:"override"`
	From      map[string]any `json:"from"`
	Incoming  map[string]any `json:"incoming"`
	Expect    map[string]any `json:"expect"`
	Status    int            `json:"status"`
	Body      string         `json:"body"`
	Contains  []string       `json:"contains"`
	Absent    []string       `json:"absent"`
}

type clientContract struct {
	Sender  map[string]string `json:"sender"`
	Partial []contractCase    `json:"partial_direct_overrides"`
	Self    struct {
		Refused []contractCase `json:"refused"`
		Allowed []contractCase `json:"allowed"`
	} `json:"self_direct_reply"`
	Routing  []contractCase `json:"reply_routing"`
	NoReply  contractCase   `json:"no_reply_refusal"`
	HTTPErrs []contractCase `json:"http_error_decode"`
}

// The test bridge answers whoami as me-team/mw/me.
var cliCaller = strings.NewReplacer("$CALLER_TEAM", "me-team", "$CALLER_WS", "mw", "$CALLER_AGENT", "me")

func loadContract(t *testing.T) (c clientContract) {
	t.Helper()
	testutil.LoadRepoJSON(t, "testdata/client_contract.json", cliCaller, &c)
	return c
}

func (c clientContract) incoming(cs contractCase) string {
	env := map[string]any{"id": "evt_ct_in", "kind": "request", "delivery": "direct", "trace_id": "trc_ct", "corr_id": "corr_ct", "hop": 1,
		"team": c.Sender["team"], "ws": c.Sender["ws"], "from": c.Sender["agent"]}
	if cs.From != nil {
		env["team"], env["ws"], env["from"] = cs.From["team"], cs.From["ws"], cs.From["agent"]
	}
	for k, v := range cs.Incoming {
		env[k] = v
	}
	raw, _ := json.Marshal(env)
	return string(raw)
}

func (o routeOverride) flags() []string {
	var out []string
	for _, p := range [][2]string{{"delivery", "-delivery"}, {"to_team", "-to-team"}, {"to_ws", "-to-ws"}, {"to", "-to"}} {
		if v := o[p[0]]; v != "" {
			out = append(out, p[1], v)
		}
	}
	return out
}

func appliesToCLI(cs contractCase) bool {
	if len(cs.AppliesTo) == 0 {
		return true
	}
	for _, a := range cs.AppliesTo {
		if a == "cli" {
			return true
		}
	}
	return false
}

func TestClientContractRefusals(t *testing.T) {
	c := loadContract(t)
	for _, cs := range c.Partial {
		if _, published, err := routeReply(t, c.incoming(cs), cs.Override.flags()...); err == nil || published {
			t.Errorf("partial override %q must be refused with no publish: err=%v published=%v", cs.Name, err, published)
		}
	}
	for _, cs := range c.Self.Refused {
		if !appliesToCLI(cs) {
			continue
		}
		if _, published, err := routeReply(t, c.incoming(cs), cs.Override.flags()...); err == nil || published {
			t.Errorf("self reply %q must be refused with no publish: err=%v published=%v", cs.Name, err, published)
		}
	}
	for _, cs := range c.Self.Allowed {
		if _, published, err := routeReply(t, c.incoming(cs), cs.Override.flags()...); err != nil || !published {
			t.Errorf("reply %q must be allowed: err=%v published=%v", cs.Name, err, published)
		}
	}
	if _, published, err := routeReply(t, c.incoming(c.NoReply)); err == nil || published {
		t.Errorf("a no_reply message must not be answered: err=%v published=%v", err, published)
	}
}

func TestClientContractRouting(t *testing.T) {
	c := loadContract(t)
	for _, cs := range c.Routing {
		got, published, err := routeReply(t, c.incoming(cs))
		if err != nil || !published {
			t.Errorf("%s: %v published=%v", cs.Name, err, published)
			continue
		}
		have := map[string]any{"delivery": got.Delivery, "to_team": got.ToTeam, "to_ws": got.ToWS, "to": got.To, "hop": float64(got.Hop), "corr_id": got.CorrID}
		for k, want := range cs.Expect {
			if have[k] != want {
				t.Errorf("%s: %s = %v, want %v", cs.Name, k, have[k], want)
			}
		}
		if got.ParentID != "evt_ct_in" {
			t.Errorf("%s: parent_id = %q", cs.Name, got.ParentID)
		}
	}
}

func TestClientContractErrorDecode(t *testing.T) {
	c := loadContract(t)
	for _, cs := range c.HTTPErrs {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/whoami" {
				_, _ = w.Write([]byte(`{"role":"agent","name":"me","team":"me-team","allowed_workspaces":["mw"],"default_ws":"mw"}`))
				return
			}
			w.WriteHeader(cs.Status)
			_, _ = w.Write([]byte(cs.Body))
		}))
		clearReplyEnv(t)
		err := cmdSendFrom(context.Background(), []string{"-url", srv.URL, "-token-file", "", "-delivery", "queue", "-to-team", "t", "hi"}, strings.NewReader(""))
		srv.Close()
		if err == nil {
			t.Errorf("%s: the send must fail", cs.Name)
			continue
		}
		for _, want := range cs.Contains {
			if !strings.Contains(err.Error(), want) {
				t.Errorf("%s: %q lacks %q", cs.Name, err, want)
			}
		}
		for _, bad := range cs.Absent {
			if strings.Contains(err.Error(), bad) {
				t.Errorf("%s: %q must not contain %q", cs.Name, err, bad)
			}
		}
	}
}
