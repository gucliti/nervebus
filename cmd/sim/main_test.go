package main

import (
	"testing"
	"time"
)

func TestBuildCycleSteps(t *testing.T) {
	steps := buildCycleSteps(1, time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC))
	if len(steps) < 20 {
		t.Fatalf("expected at least 20 steps, got %d", len(steps))
	}

	wsAgents := map[string]map[string]bool{
		"web_ui":   {},
		"core_api": {},
	}
	subjects := map[string]bool{}

	for i, env := range steps {
		subj, err := env.Subject()
		if err != nil {
			t.Fatalf("step %d invalid: %v", i, err)
		}
		subjects[subj] = true
		wsAgents[env.WS][env.From] = true
	}

	if len(wsAgents["web_ui"]) != 3 || len(wsAgents["core_api"]) != 3 {
		t.Fatalf("expected 3 agents per workspace, got web_ui=%d core_api=%d", len(wsAgents["web_ui"]), len(wsAgents["core_api"]))
	}
	for _, want := range []string{
		"agents.inbox.platform-team.request",
		"agents.inbox.frontend-squad.response",
		"agents.web_ui.review.pi_frontend.openapi_spec",
	} {
		if !subjects[want] {
			t.Fatalf("missing expected subject %q", want)
		}
	}
}
