package bus

import (
	"encoding/json"
	"testing"
	"time"
)

func TestEnvelopeSubjectRouting(t *testing.T) {
	tests := []struct {
		name    string
		env     Envelope
		want    string
		wantErr bool
	}{
		{
			name: "state event always uses sender ws",
			env: Envelope{
				Team:   "frontend-squad",
				ToTeam: "platform-team",
				WS:     "web_ui",
				ToWS:   "core_api",
				From:   "pi_frontend",
				Kind:   KindEvent,
				State:  StateWorking,
			},
			want: "agents.web_ui.evt.pi_frontend.working",
		},
		{
			name: "L2 pending_review stays in sender ws",
			env: Envelope{
				Team:         "frontend-squad",
				ToTeam:       "platform-team",
				WS:           "web_ui",
				From:         "pi_frontend",
				Kind:         KindArtifact,
				ArtifactType: "openapi_spec",
				State:        StatePendingReview,
			},
			want: "agents.web_ui.review.pi_frontend.openapi_spec",
		},
		{
			name: "cross-team approved artifact routes to target team inbox",
			env: Envelope{
				Team:         "frontend-squad",
				ToTeam:       "platform-team",
				WS:           "web_ui",
				From:         "pi_frontend",
				ApprovedBy:   "human",
				Kind:         KindArtifact,
				ArtifactType: "openapi_spec",
			},
			want: "agents.inbox.platform-team.openapi_spec",
		},
		{
			name: "cross-team response without artifact_type uses kind as topic",
			env: Envelope{
				Team:   "platform-team",
				ToTeam: "frontend-squad",
				WS:     "core_api",
				From:   "pi_api",
				Kind:   KindResponse,
				CorrID: "evt_123",
			},
			want: "agents.inbox.frontend-squad.response",
		},
		{
			name: "intra-team cross-ws P2P routes to to_ws",
			env: Envelope{
				Team: "frontend-squad",
				WS:   "web_ui",
				ToWS: "core_api",
				From: "pi_frontend",
				To:   "pi_api",
				Kind: KindRequest,
			},
			want: "agents.core_api.msg.pi_frontend.pi_api",
		},
		{
			name: "workspace broadcast via star",
			env: Envelope{
				WS:   "web_ui",
				From: "pi_frontend",
				To:   "*",
				Kind: KindArtifact,
			},
			want: "agents.web_ui.ws.artifact",
		},
		{
			name: "L2 rejected response routes to agent P2P",
			env: Envelope{
				Team:   "frontend-squad",
				WS:     "web_ui",
				From:   "human",
				To:     "pi_frontend",
				Kind:   KindResponse,
				State:  StateRejected,
				CorrID: "evt_draft_1",
			},
			want: "agents.web_ui.msg.human.pi_frontend",
		},
		{
			name: "reject reserved inbox ws",
			env: Envelope{
				WS:   "inbox",
				From: "pi_a",
				To:   "pi_b",
				Kind: KindRequest,
			},
			wantErr: true,
		},
		{
			name: "reject subject injection with dot",
			env: Envelope{
				WS:   "web.ui",
				From: "pi_a",
				To:   "pi_b",
				Kind: KindRequest,
			},
			wantErr: true,
		},
		{
			name: "reject subject injection with wildcard",
			env: Envelope{
				WS:   "web_ui",
				From: "pi_*",
				To:   "pi_b",
				Kind: KindRequest,
			},
			wantErr: true,
		},
		{
			name: "reject event without state",
			env: Envelope{
				WS:   "web_ui",
				From: "pi_a",
				Kind: KindEvent,
			},
			wantErr: true,
		},
		{
			name: "reject intra-team request without to",
			env: Envelope{
				WS:   "web_ui",
				From: "pi_a",
				Kind: KindRequest,
			},
			wantErr: true,
		},
		{
			name: "reject pending_review draft without cross-team target",
			env: Envelope{
				Team:  "frontend-squad",
				WS:    "web_ui",
				From:  "pi_frontend",
				Kind:  KindArtifact,
				State: StatePendingReview,
			},
			wantErr: true,
		},
		{
			name: "reject cross-team without sender team",
			env: Envelope{
				ToTeam: "platform-team",
				WS:     "web_ui",
				From:   "pi_a",
				Kind:   KindArtifact,
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got, err := tc.env.Subject()
			if tc.wantErr {
				if err == nil {
					t.Fatalf("expected error, got subject %q", got)
				}
				return
			}
			if err != nil {
				t.Fatalf("unexpected error: %v", err)
			}
			if got != tc.want {
				t.Fatalf("Subject() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestRefUnmarshal(t *testing.T) {
	raw := `["https://example.com/a.md", {"uri":"https://example.com/b.yaml","content_type":"application/yaml","sha256":"abc","title":"Spec"}]`
	var refs []Ref
	if err := json.Unmarshal([]byte(raw), &refs); err != nil {
		t.Fatalf("unmarshal refs: %v", err)
	}
	if len(refs) != 2 || refs[0].URI != "https://example.com/a.md" || refs[1].Title != "Spec" {
		t.Fatalf("unexpected refs: %+v", refs)
	}
}

func TestFillDefaults(t *testing.T) {
	var e Envelope
	now := time.Date(2026, 12, 16, 11, 30, 0, 120000000, time.UTC)
	e.FillDefaults(now)
	if len(e.ID) != 20 || e.ID[:4] != "evt_" {
		t.Fatalf("unexpected generated id: %q", e.ID)
	}
	if e.TS != "2026-12-16T11:30:00.120Z" {
		t.Fatalf("unexpected ts: %q", e.TS)
	}
}
