package bus

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"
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
				Delivery:     DeliveryQueue,
			},
			want: "agents.web_ui.review.pi_frontend.openapi_spec",
		},
		{
			name: "queue routes to target team inbox",
			env: Envelope{
				Team: "frontend-squad", ToTeam: "platform-team", WS: "web_ui", From: "pi_frontend",
				ApprovedBy: "human", Kind: KindArtifact, ArtifactType: "openapi_spec", Delivery: DeliveryQueue,
			},
			want: "agents.inbox.platform-team.openapi_spec",
		},
		{
			name: "queue response without artifact_type uses kind as topic",
			env: Envelope{
				Team: "platform-team", ToTeam: "frontend-squad", WS: "core_api", From: "pi_api",
				Kind: KindResponse, CorrID: "evt_123", Delivery: DeliveryQueue,
			},
			want: "agents.inbox.frontend-squad.response",
		},
		{
			name: "intra-team direct routes to to_ws",
			env: Envelope{
				Team: "frontend-squad", ToTeam: "frontend-squad", WS: "web_ui", ToWS: "core_api",
				From: "pi_frontend", To: "pi_api", Kind: KindRequest, Delivery: DeliveryDirect,
			},
			want: "agents.direct.frontend-squad.core_api.pi_api.request",
		},
		{
			name: "team broadcast",
			env: Envelope{
				Team: "frontend-squad", ToTeam: "frontend-squad", WS: "web_ui", From: "pi_frontend",
				Kind: KindArtifact, Delivery: DeliveryBroadcast,
			},
			want: "agents.bcast.frontend-squad.artifact",
		},
		{
			name: "L1 rejected response is direct to the submitter",
			env: Envelope{
				Team: "frontend-squad", ToTeam: "frontend-squad", WS: "web_ui", ToWS: "web_ui",
				From: "human", To: "pi_frontend", Kind: KindResponse, State: StateRejected,
				CorrID: "evt_draft_1", Delivery: DeliveryDirect,
			},
			want: "agents.direct.frontend-squad.web_ui.pi_frontend.response",
		},
		{
			name: "missing delivery is rejected",
			env: Envelope{
				Team: "frontend-squad", ToTeam: "platform-team", WS: "web_ui", From: "pi_frontend", Kind: KindRequest,
			},
			wantErr: true,
		},
		{
			name: "reject reserved inbox ws",
			env: Envelope{
				WS:       "inbox",
				From:     "pi_a",
				To:       "pi_b",
				Kind:     KindRequest,
				Delivery: DeliveryDirect,
				ToTeam:   "t",
				Team:     "t",
				ToWS:     "inbox",
			},
			wantErr: true,
		},
		{
			name: "reject subject injection with dot",
			env: Envelope{
				WS:       "web.ui",
				From:     "pi_a",
				To:       "pi_b",
				Kind:     KindRequest,
				Delivery: DeliveryDirect,
				ToTeam:   "t",
				Team:     "t",
				ToWS:     "web.ui",
			},
			wantErr: true,
		},
		{
			name: "reject subject injection with wildcard",
			env: Envelope{
				WS:       "web_ui",
				From:     "pi_*",
				To:       "pi_b",
				Kind:     KindRequest,
				Delivery: DeliveryDirect,
				ToTeam:   "t",
				Team:     "t",
				ToWS:     "web_ui",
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
			name: "reject direct without to",
			env: Envelope{
				WS:       "web_ui",
				ToWS:     "web_ui",
				From:     "pi_a",
				Kind:     KindRequest,
				Delivery: DeliveryDirect,
				ToTeam:   "t",
				Team:     "t",
			},
			wantErr: true,
		},
		{
			name: "reject pending_review draft without cross-team target",
			env: Envelope{
				Team:     "frontend-squad",
				WS:       "web_ui",
				From:     "pi_frontend",
				Kind:     KindArtifact,
				State:    StatePendingReview,
				Delivery: DeliveryQueue,
				ToTeam:   "frontend-squad",
			},
			wantErr: true,
		},
		{
			name: "reject cross-team without sender team",
			env: Envelope{
				ToTeam:   "platform-team",
				WS:       "web_ui",
				From:     "pi_a",
				Kind:     KindArtifact,
				Delivery: DeliveryQueue,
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

func TestValidateRefURI(t *testing.T) {
	for _, uri := range []string{
		"https://intranet.local/spec.yaml",
		"http://127.0.0.1:8080/report.md",
		"file:///tmp/out.json",
		"s3://bucket/path/to/obj",
		"gs://bucket/path/to/obj",
	} {
		env := Envelope{WS: "ws_a", From: "a", To: "b", Kind: KindArtifact, Refs: []Ref{{URI: uri}}, Delivery: DeliveryDirect, ToTeam: "t", Team: "t", ToWS: "ws_a"}
		if err := env.Validate(); err != nil {
			t.Fatalf("expected valid ref %q, got %v", uri, err)
		}
	}
	for _, uri := range []string{
		"",
		"javascript:alert(1)",
		"JaVaScRiPt:alert(1)",
		"data:text/html,<script>alert(1)</script>",
		"vbscript:msgbox(1)",
		"//evil.example/x",
		"https://example.com/bad\nline",
		"https://example.com/has space",
		"https://example.com/nb\u00a0sp",
		"https://example.com/em\u2003sp",
		"https:///no-host",
		"http://",
		"s3:///bucket-less",
		"gs:///no-host",
	} {
		env := Envelope{WS: "ws_a", From: "a", To: "b", Kind: KindArtifact, Refs: []Ref{{URI: uri}}, Delivery: DeliveryDirect, ToTeam: "t", Team: "t", ToWS: "ws_a"}
		if err := env.Validate(); err == nil {
			t.Fatalf("expected invalid ref %q to be rejected", uri)
		}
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
	set := Envelope{SchemaVersion: 2}
	set.FillDefaults(now)
	if set.SchemaVersion != 2 {
		t.Fatalf("FillDefaults overwrote an explicit SchemaVersion: %d, want 2", set.SchemaVersion)
	}
}

func TestValidateVersionAndHops(t *testing.T) {
	base := Envelope{Team: "t", WS: "ws_a", From: "agent_a", Kind: KindRequest, Delivery: DeliveryDirect, ToTeam: "t", ToWS: "ws_a", To: "agent_b"}
	with := func(mut func(*Envelope)) Envelope { e := base; mut(&e); return e }
	tests := []struct {
		name    string
		env     Envelope
		wantErr bool
	}{
		{"zero version and hops are valid", base, false},
		{"positive version and hops are valid", with(func(e *Envelope) { e.SchemaVersion, e.Hop, e.MaxHops = CurrentSchemaVersion, 1, DefaultMaxHops }), false},
		{"schema_version 1 rejected", with(func(e *Envelope) { e.SchemaVersion = 1 }), true},
		{"negative schema_version rejected", with(func(e *Envelope) { e.SchemaVersion = -1 }), true},
		{"negative hop rejected", with(func(e *Envelope) { e.Hop = -1 }), true},
		{"negative max_hops rejected", with(func(e *Envelope) { e.MaxHops = -1 }), true},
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

func TestValidateMaxHopsLimit(t *testing.T) {
	ok := Envelope{WS: "ws_a", From: "agent_a", To: "agent_b", Kind: KindRequest, MaxHops: MaxAllowedHops, Delivery: DeliveryDirect, Team: "t", ToTeam: "t", ToWS: "ws_a"}
	if err := ok.Validate(); err != nil {
		t.Fatalf("expected max_hops=%d valid, got %v", MaxAllowedHops, err)
	}
	over := ok
	over.MaxHops = MaxAllowedHops + 1
	if err := over.Validate(); err == nil {
		t.Fatalf("expected max_hops=%d rejected", over.MaxHops)
	}
}

func TestValidateParentID(t *testing.T) {
	for _, tc := range []struct {
		parent  string
		wantErr bool
	}{
		{"evt_parent", false},
		{"evt_child", true},
		{"bad/parent", true},
	} {
		env := Envelope{ID: "evt_child", ParentID: tc.parent, WS: "ws_a", From: "a", To: "b", Kind: KindRequest, Delivery: DeliveryDirect, Team: "t", ToTeam: "t", ToWS: "ws_a"}
		if err := env.Validate(); (err != nil) != tc.wantErr {
			t.Fatalf("parent_id=%q: got err=%v, wantErr=%v", tc.parent, err, tc.wantErr)
		}
	}
}

func TestValidateReplyTo(t *testing.T) {
	validReplyTo := func() *ReplyTo {
		return &ReplyTo{Team: "team-a", WS: "ws_a", Agent: "agent_a", CorrID: "c_chain_1", Mode: DeliveryDirect}
	}
	base := func() Envelope {
		return Envelope{
			Team:     "team-b",
			ToTeam:   "team-c",
			WS:       "ws_b",
			From:     "agent_b",
			To:       "agent_c",
			Kind:     KindRequest,
			Hop:      1,
			Delivery: DeliveryDirect,
			ToWS:     "ws_b",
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
				e.ReplyTo = &ReplyTo{Team: "team-a", CorrID: "c_chain_1", Mode: DeliveryQueue}
			},
		},
		{
			name: "missing mode rejected",
			mutate: func(e *Envelope) {
				r := validReplyTo()
				r.Mode = ""
				e.ReplyTo = r
			},
			wantErr: true,
		},
		{
			name: "direct without ws rejected",
			mutate: func(e *Envelope) {
				r := validReplyTo()
				r.WS = ""
				e.ReplyTo = r
			},
			wantErr: true,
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

func TestValidateTextFields(t *testing.T) {
	base := Envelope{WS: "web_ui", From: "pi_a", Kind: KindEvent, State: StateIdle}
	ok := func(name string, mutate func(*Envelope)) {
		e := base
		mutate(&e)
		if err := e.Validate(); err != nil {
			t.Fatalf("%s: expected valid, got %v", name, err)
		}
	}
	bad := func(name string, mutate func(*Envelope)) {
		e := base
		mutate(&e)
		if err := e.Validate(); err == nil {
			t.Fatalf("%s: expected rejection", name)
		}
	}
	long := strings.Repeat("x", 128)
	ok("128-byte ids", func(e *Envelope) { e.TraceID, e.CorrID = long, long })
	ok("non-token id kept", func(e *Envelope) { e.TraceID, e.CorrID = "trc/1:a.b", "corr#1" })
	ok("summary tab newline cr", func(e *Envelope) { e.Summary = "a\tb\nc\r\nd \u00e9 \u4e2d" })
	bad("trace_id 129 bytes", func(e *Envelope) { e.TraceID = long + "x" })
	bad("corr_id 129 bytes", func(e *Envelope) { e.CorrID = long + "x" })
	bad("trace_id space", func(e *Envelope) { e.TraceID = "a b" })
	bad("corr_id newline", func(e *Envelope) { e.CorrID = "a\nb" })
	bad("corr_id nbsp", func(e *Envelope) { e.CorrID = "a\u00a0b" })
	bad("trace_id NUL", func(e *Envelope) { e.TraceID = "a\x00b" })
	ok("summary near-miss runes", func(e *Envelope) { e.Summary = "\u00a0\u00a1\u2028 \u200b\u200d \U0001F600" })
	for i := 0; i < 20; i++ { // map order would make this flaky
		e := base
		e.TraceID, e.CorrID = "bad trace", "bad corr"
		if err := e.Validate(); err == nil || !strings.Contains(err.Error(), "trace_id") {
			t.Fatalf("dual-invalid ids must report trace_id first, got %v", err)
		}
	}
	for _, r := range []rune{0x00, 0x01, 0x08, 0x0b, 0x0c, 0x1b, 0x1f, 0x7f, 0x80, 0x85, 0x9f, 0x061c, 0x200e, 0x200f, 0x202a, 0x202e, 0x2066, 0x2069} {
		bad(fmt.Sprintf("summary U+%04X", r), func(e *Envelope) { e.Summary = "x" + string(r) + "y" })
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
	base := Envelope{WS: "web_ui", From: "pi_a", Kind: KindRequest, To: "pi_b", Delivery: DeliveryDirect, Team: "t", ToTeam: "t", ToWS: "web_ui"}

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

// A heartbeat with no state is a keepalive. Only a heartbeat may omit state, and a heartbeat
// still refuses a state it cannot present.
func TestEnvelopeKeepaliveHeartbeat(t *testing.T) {
	ok := Envelope{WS: "web_ui", From: "pi_a", Kind: KindEvent, EventType: EventTypeHeartbeat}
	if err := ok.Validate(); err != nil {
		t.Fatalf("keepalive heartbeat must be valid: %v", err)
	}
	if !ok.IsHeartbeat() {
		t.Fatal("keepalive heartbeat must still count as a heartbeat")
	}
	invalid := []Envelope{
		{WS: "web_ui", From: "pi_a", Kind: KindEvent, EventType: EventTypeHeartbeat, State: StateError},
		{WS: "web_ui", From: "pi_a", Kind: KindEvent, EventType: EventTypeHeartbeat, State: StateOffline},
		{WS: "web_ui", From: "pi_a", Kind: KindEvent, EventType: EventTypeHeartbeat, State: StateBlocked},
		{WS: "web_ui", From: "pi_a", Kind: KindEvent, EventType: EventTypeJoin},
		{WS: "web_ui", From: "pi_a", Kind: KindEvent, EventType: EventTypeRejoin},
		{WS: "web_ui", From: "pi_a", Kind: KindEvent, EventType: EventTypeLeave},
		{WS: "web_ui", From: "pi_a", Kind: KindEvent},
	}
	for _, e := range invalid {
		if err := e.Validate(); err == nil {
			t.Fatalf("expected error for %+v", e)
		}
	}
}

func TestDeliverySubjects(t *testing.T) {
	t.Parallel()
	base := Envelope{Team: "a", WS: "w1", From: "x", Kind: KindRequest}
	cases := []struct {
		name    string
		mut     func(e *Envelope)
		want    string
		wantErr bool
	}{
		{"queue same team", func(e *Envelope) { e.Delivery, e.ToTeam = DeliveryQueue, "a" }, "agents.inbox.a.request", false},
		{"queue cross team", func(e *Envelope) { e.Delivery, e.ToTeam = DeliveryQueue, "b" }, "agents.inbox.b.request", false},
		{"broadcast", func(e *Envelope) { e.Delivery, e.ToTeam = DeliveryBroadcast, "b" }, "agents.bcast.b.request", false},
		{"direct", func(e *Envelope) { e.Delivery, e.ToTeam, e.ToWS, e.To = DeliveryDirect, "b", "w2", "y" }, "agents.direct.b.w2.y.request", false},
		{"direct needs to_ws", func(e *Envelope) { e.Delivery, e.ToTeam, e.To = DeliveryDirect, "b", "y" }, "", true},
		{"direct rejects wildcard", func(e *Envelope) { e.Delivery, e.ToTeam, e.ToWS, e.To = DeliveryDirect, "b", "w2", "*" }, "", true},
		{"queue rejects to", func(e *Envelope) { e.Delivery, e.ToTeam, e.To = DeliveryQueue, "b", "y" }, "", true},
		{"broadcast rejects to", func(e *Envelope) { e.Delivery, e.ToTeam, e.To = DeliveryBroadcast, "b", "y" }, "", true},
		{"queue rejects to_ws", func(e *Envelope) { e.Delivery, e.ToTeam, e.ToWS = DeliveryQueue, "b", "w2" }, "", true},
		{"broadcast rejects to_ws", func(e *Envelope) { e.Delivery, e.ToTeam, e.ToWS = DeliveryBroadcast, "b", "w2" }, "", true},
		{"needs to_team", func(e *Envelope) { e.Delivery = DeliveryQueue }, "", true},
		{"unknown mode", func(e *Envelope) { e.Delivery, e.ToTeam = "fanout", "b" }, "", true},
		{"no delivery is rejected", func(e *Envelope) { e.ToTeam, e.To = "b", "y" }, "", true},
		{"intra-team direct to own team", func(e *Envelope) { e.Delivery, e.ToTeam, e.ToWS, e.To = DeliveryDirect, "a", "w1", "y" }, "agents.direct.a.w1.y.request", false},
	}
	for _, tc := range cases {
		e := base
		tc.mut(&e)
		got, err := e.Subject()
		if (err != nil) != tc.wantErr || got != tc.want {
			t.Errorf("%s: subject=%q err=%v, want %q wantErr=%v", tc.name, got, err, tc.want, tc.wantErr)
		}
	}
	ev := Envelope{Team: "a", WS: "w1", From: "x", Kind: KindEvent, State: StateIdle, Delivery: DeliveryQueue, ToTeam: "b"}
	if err := ev.Validate(); err == nil {
		t.Error("delivery on kind=event must be rejected")
	}
}

func TestReplyToModeValidation(t *testing.T) {
	t.Parallel()
	mk := func(rt ReplyTo) error {
		e := Envelope{Team: "a", WS: "w", From: "x", Kind: KindRequest, ToTeam: "b", Delivery: DeliveryQueue, ReplyTo: &rt}
		return e.Validate()
	}
	ok := []ReplyTo{{Team: "a", Mode: "queue"}, {Team: "a", WS: "w", Agent: "x", Mode: "direct"}}
	bad := []ReplyTo{{Team: "a"}, {Team: "a", Mode: "queue", Agent: "x"}, {Team: "a", Agent: "x", Mode: "direct"}, {Team: "a", WS: "w", Mode: "direct"}, {Team: "a", Mode: "fanout"}}
	for _, rt := range ok {
		if err := mk(rt); err != nil {
			t.Errorf("%+v must be valid: %v", rt, err)
		}
	}
	for _, rt := range bad {
		if mk(rt) == nil {
			t.Errorf("%+v must be rejected", rt)
		}
	}
}

func TestNoReplyExclusive(t *testing.T) {
	base := Envelope{Team: "a", ToTeam: "a", WS: "w", From: "p", Kind: KindRequest, Delivery: DeliveryQueue, Summary: "s"}
	for name, tc := range map[string]struct {
		noReply, replyRequired bool
		ok                     bool
	}{
		"neither":  {ok: true},
		"no_reply": {noReply: true, ok: true},
		"required": {replyRequired: true, ok: true},
		"both":     {noReply: true, replyRequired: true},
	} {
		e := base
		e.NoReply, e.ReplyRequired = tc.noReply, tc.replyRequired
		err := e.Validate()
		if tc.ok && err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !tc.ok && (err == nil || !strings.Contains(err.Error(), "mutually exclusive")) {
			t.Fatalf("%s: want mutually exclusive error, got %v", name, err)
		}
	}
	raw, _ := json.Marshal(Envelope{NoReply: true})
	if !strings.Contains(string(raw), `"no_reply":true`) {
		t.Fatalf("no_reply must serialize: %s", raw)
	}
}
