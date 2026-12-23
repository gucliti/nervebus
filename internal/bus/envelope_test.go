package bus

import (
	"encoding/json"
	"os"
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
			name: "offline state event routes under sender ws",
			env: Envelope{
				Team:  "frontend-squad",
				WS:    "web_ui",
				From:  "pi_frontend",
				Kind:  KindEvent,
				State: StateOffline,
			},
			want: "agents.web_ui.evt.pi_frontend.offline",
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
	if e.SchemaVersion != CurrentSchemaVersion {
		t.Fatalf("SchemaVersion = %d, want %d", e.SchemaVersion, CurrentSchemaVersion)
	}
}

func TestSchemaVersionDefault(t *testing.T) {
	e := Envelope{SchemaVersion: 2}
	e.FillDefaults(time.Date(2026, 12, 22, 0, 0, 0, 0, time.UTC))
	if e.SchemaVersion != 2 {
		t.Fatalf("SchemaVersion = %d, want 2", e.SchemaVersion)
	}
}

func TestValidateVersionAndHops(t *testing.T) {
	tests := []struct {
		name    string
		env     Envelope
		wantErr bool
	}{
		{
			name: "zero version and hops are valid",
			env: Envelope{
				WS:   "ws_a",
				From: "agent_a",
				To:   "agent_b",
				Kind: KindRequest,
			},
		},
		{
			name: "positive version and hops are valid",
			env: Envelope{
				SchemaVersion: CurrentSchemaVersion,
				WS:            "ws_a",
				From:          "agent_a",
				To:            "agent_b",
				Kind:          KindRequest,
				Hop:           1,
				MaxHops:       DefaultMaxHops,
			},
		},
		{
			name: "negative schema_version rejected",
			env: Envelope{
				SchemaVersion: -1,
				WS:            "ws_a",
				From:          "agent_a",
				To:            "agent_b",
				Kind:          KindRequest,
			},
			wantErr: true,
		},
		{
			name: "negative hop rejected",
			env: Envelope{
				WS:   "ws_a",
				From: "agent_a",
				To:   "agent_b",
				Kind: KindRequest,
				Hop:  -1,
			},
			wantErr: true,
		},
		{
			name: "negative max_hops rejected",
			env: Envelope{
				WS:      "ws_a",
				From:    "agent_a",
				To:      "agent_b",
				Kind:    KindRequest,
				MaxHops: -1,
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.env.Validate()
			if tc.wantErr && err == nil {
				t.Fatal("expected validation error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected validation error: %v", err)
			}
		})
	}
}

func TestValidateReplyTo(t *testing.T) {
	validReplyTo := func() *ReplyTo {
		return &ReplyTo{Team: "team-a", WS: "ws_a", Agent: "agent_a", CorrID: "c_chain_1"}
	}
	base := func() Envelope {
		return Envelope{
			Team:   "team-b",
			ToTeam: "team-c",
			WS:     "ws_b",
			From:   "agent_b",
			To:     "agent_c",
			Kind:   KindRequest,
			Hop:    1,
		}
	}

	tests := []struct {
		name    string
		mutate  func(*Envelope)
		wantErr bool
	}{
		{
			name:   "nil reply_to valid",
			mutate: func(e *Envelope) { e.ReplyTo = nil },
		},
		{
			name:   "complete reply_to valid",
			mutate: func(e *Envelope) { e.ReplyTo = validReplyTo() },
		},
		{
			name: "black-box team and corr_id valid",
			mutate: func(e *Envelope) {
				e.ReplyTo = &ReplyTo{Team: "team-a", CorrID: "c_chain_1"}
			},
		},
		{
			name: "agent only valid",
			mutate: func(e *Envelope) {
				e.ReplyTo = &ReplyTo{Agent: "agent_a"}
			},
		},
		{
			name: "optional ws omitted valid",
			mutate: func(e *Envelope) {
				r := validReplyTo()
				r.WS = ""
				e.ReplyTo = r
			},
		},
		{
			name: "optional corr_id omitted valid",
			mutate: func(e *Envelope) {
				r := validReplyTo()
				r.CorrID = ""
				e.ReplyTo = r
			},
		},
		{
			name: "team and agent both empty rejected",
			mutate: func(e *Envelope) {
				r := validReplyTo()
				r.Team = ""
				r.Agent = ""
				e.ReplyTo = r
			},
			wantErr: true,
		},
		{
			name: "reserved inbox ws rejected",
			mutate: func(e *Envelope) {
				r := validReplyTo()
				r.WS = ReservedInboxToken
				e.ReplyTo = r
			},
			wantErr: true,
		},
		{
			name: "invalid token rejected",
			mutate: func(e *Envelope) {
				r := validReplyTo()
				r.Agent = "agent.a"
				e.ReplyTo = r
			},
			wantErr: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			e := base()
			if tc.mutate != nil {
				tc.mutate(&e)
			}
			err := e.Validate()
			if tc.wantErr && err == nil {
				t.Fatal("expected validation error, got nil")
			}
			if !tc.wantErr && err != nil {
				t.Fatalf("unexpected validation error: %v", err)
			}
		})
	}
}

func TestEnvelopeContractFixture(t *testing.T) {
	data, err := os.ReadFile("testdata/envelope_contract.json")
	if err != nil {
		t.Fatalf("read contract fixture: %v", err)
	}
	var envelopes []Envelope
	if err := json.Unmarshal(data, &envelopes); err != nil {
		t.Fatalf("unmarshal contract fixture: %v", err)
	}
	if len(envelopes) < 7 {
		t.Fatalf("fixture has %d envelopes, want >= 7", len(envelopes))
	}
	for i, e := range envelopes {
		if err := e.Validate(); err != nil {
			t.Fatalf("fixture envelope[%d] invalid: %v", i, err)
		}
		if e.SchemaVersion != CurrentSchemaVersion {
			t.Fatalf("fixture envelope[%d] schema_version = %d, want %d", i, e.SchemaVersion, CurrentSchemaVersion)
		}
	}

	origin, forwarded, response := envelopes[0], envelopes[1], envelopes[2]
	if origin.CorrID != "c_chain_1" || origin.Hop != 0 || origin.MaxHops != 4 {
		t.Fatalf("unexpected origin envelope: %+v", origin)
	}
	if origin.ReplyTo == nil || origin.ReplyTo.Team != "team-a" || origin.ReplyTo.WS != "ws_a" ||
		origin.ReplyTo.Agent != "agent_a" || origin.ReplyTo.CorrID != "c_chain_1" {
		t.Fatalf("unexpected origin reply_to: %+v", origin.ReplyTo)
	}
	if forwarded.CorrID != "c_bc" || forwarded.Hop != 1 || forwarded.MaxHops != 4 {
		t.Fatalf("unexpected forwarded envelope: %+v", forwarded)
	}
	if forwarded.ReplyTo == nil || *forwarded.ReplyTo != *origin.ReplyTo {
		t.Fatalf("forwarded reply_to = %+v, want %+v", forwarded.ReplyTo, origin.ReplyTo)
	}
	if response.Kind != KindResponse || response.CorrID != "c_chain_1" || response.Hop != 2 || response.MaxHops != 4 {
		t.Fatalf("unexpected response envelope: %+v", response)
	}
	assertExpandedContractFixtures(t, envelopes[3:])
}

func assertExpandedContractFixtures(t *testing.T, extra []Envelope) {
	t.Helper()
	pendingArt, approvedArt, rejectedResp, hbEvent := extra[0], extra[1], extra[2], extra[3]
	if pendingArt.Kind != KindArtifact || pendingArt.State != StatePendingReview || len(pendingArt.Refs) != 1 ||
		pendingArt.Refs[0].ContentType != "application/yaml" || pendingArt.Refs[0].SHA256 == "" {
		t.Fatalf("unexpected pending artifact fixture: %+v", pendingArt)
	}
	if approvedArt.ApprovedBy != "human_ops" || approvedArt.DraftID != "evt_art_pending_1" {
		t.Fatalf("unexpected approved artifact fixture: %+v", approvedArt)
	}
	if rejectedResp.State != StateRejected || rejectedResp.RejectedBy != "human_ops" {
		t.Fatalf("unexpected rejected decision fixture: %+v", rejectedResp)
	}
	if hbEvent.Kind != KindEvent || hbEvent.EventType != EventTypeHeartbeat || !hbEvent.IsHeartbeat() {
		t.Fatalf("unexpected heartbeat event fixture: %+v", hbEvent)
	}
	if len(extra) < 5 {
		t.Fatalf("fixture has %d expanded envelopes, want >= 5", len(extra))
	}
	expReq := extra[4]
	if expReq.Kind != KindRequest || expReq.ExpiresAt != "2026-12-23T15:00:00Z" || expReq.IsExpired(time.Date(2026, 12, 23, 16, 0, 0, 0, time.UTC)) != true {
		t.Fatalf("unexpected expires_at request fixture: %+v", expReq)
	}
	if expReq.IsExpired(time.Date(2026, 12, 23, 14, 0, 0, 0, time.UTC)) {
		t.Fatalf("expires_at fixture should not be expired before its deadline")
	}
}

func TestEnvelopeIDValidation(t *testing.T) {
	base := Envelope{WS: "web_ui", From: "pi_a", Kind: KindEvent, State: StateIdle}
	for _, bad := range []string{"bad id", "a/b", "a.b", "evt_too_long_" + string(make([]byte, 64))} {
		e := base
		e.ID = bad
		if err := e.Validate(); err == nil {
			t.Fatalf("expected error for invalid id %q", bad)
		}
	}
	okEnv := base
	okEnv.ID = GenerateID()
	if err := okEnv.Validate(); err != nil {
		t.Fatalf("expected generated id %q to be valid: %v", okEnv.ID, err)
	}
}

func TestEnvelopeExpiresAtValidation(t *testing.T) {
	base := Envelope{WS: "web_ui", From: "pi_a", Kind: KindRequest, To: "pi_b"}

	// Empty expires_at is valid (opt-in field).
	if err := base.Validate(); err != nil {
		t.Fatalf("expected empty expires_at to be valid: %v", err)
	}

	// Valid RFC3339 is accepted.
	ok := base
	ok.ExpiresAt = "2026-12-24T00:00:00Z"
	if err := ok.Validate(); err != nil {
		t.Fatalf("expected valid RFC3339 expires_at to pass: %v", err)
	}

	// Non-RFC3339 is rejected.
	for _, bad := range []string{"not-a-date", "2026-13-99T99:99:99Z", "2026/12/24"} {
		e := base
		e.ExpiresAt = bad
		if err := e.Validate(); err == nil {
			t.Fatalf("expected error for invalid expires_at %q", bad)
		}
	}
}

func TestEnvelopeIsExpired(t *testing.T) {
	now := time.Date(2026, 12, 23, 12, 0, 0, 0, time.UTC)

	// No deadline never expires.
	if (&Envelope{}).IsExpired(now) {
		t.Fatal("expected empty expires_at to never be expired")
	}

	// Unparseable deadline is treated as not expired (defensive).
	if (&Envelope{ExpiresAt: "garbage"}).IsExpired(now) {
		t.Fatal("expected unparseable expires_at to be treated as not expired")
	}

	// Past deadline is expired.
	if !(&Envelope{ExpiresAt: "2026-12-23T11:59:00Z"}).IsExpired(now) {
		t.Fatal("expected past expires_at to be expired")
	}

	// Future deadline is not expired.
	if (&Envelope{ExpiresAt: "2026-12-23T12:01:00Z"}).IsExpired(now) {
		t.Fatal("expected future expires_at to not be expired")
	}
}

func TestEnvelopeEventType(t *testing.T) {
	valid := []struct{ et, state string }{
		{EventTypeJoin, StateIdle},
		{EventTypeJoin, StateWorking},
		{EventTypeRejoin, StateWorking},
		{EventTypeHeartbeat, StateIdle},
		{EventTypeLeave, StateOffline},
	}
	for _, tc := range valid {
		e := Envelope{WS: "web_ui", From: "pi_a", Kind: KindEvent, EventType: tc.et, State: tc.state}
		if err := e.Validate(); err != nil {
			t.Fatalf("expected %s+%s valid: %v", tc.et, tc.state, err)
		}
		if got := e.IsHeartbeat(); got != (tc.et == EventTypeHeartbeat) {
			t.Fatalf("IsHeartbeat(%s) = %v", tc.et, got)
		}
	}
	invalid := []Envelope{
		{WS: "web_ui", From: "pi_a", Kind: KindEvent, EventType: "bogus", State: StateIdle},
		{WS: "web_ui", From: "pi_a", Kind: KindEvent, EventType: EventTypeHeartbeat, State: StateError},
		{WS: "web_ui", From: "pi_a", Kind: KindEvent, EventType: EventTypeJoin, State: StateOffline},
		{WS: "web_ui", From: "pi_a", Kind: KindEvent, EventType: EventTypeLeave, State: StateIdle},
		{WS: "web_ui", From: "pi_a", To: "pi_b", Kind: KindRequest, EventType: EventTypeJoin},
	}
	for _, e := range invalid {
		if err := e.Validate(); err == nil {
			t.Fatalf("expected error for invalid envelope %+v", e)
		}
	}
	legacy := Envelope{WS: "web_ui", From: "pi_a", Kind: KindEvent, State: StateIdle, Summary: "runner idle heartbeat"}
	if !legacy.IsHeartbeat() {
		t.Fatal("expected legacy idle heartbeat summary fallback to match")
	}
}
