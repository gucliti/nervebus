package main

import (
	"bytes"
	"encoding/json"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/bus"

	"github.com/nats-io/nats.go/jetstream"
)

func TestComputeStartPolicy(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		state       jetstream.StreamState
		hasSinceSeq bool
		sinceSeq    uint64
		lastN       uint64
		wantPolicy  jetstream.DeliverPolicy
		wantSeq     uint64
	}{
		{
			name:       "empty stream uses DeliverAllPolicy",
			state:      jetstream.StreamState{Msgs: 0, FirstSeq: 0, LastSeq: 0},
			wantPolicy: jetstream.DeliverAllPolicy,
			wantSeq:    0,
		},
		{
			name:       "last_n larger than LastSeq avoids uint64 underflow",
			state:      jetstream.StreamState{Msgs: 5, FirstSeq: 1, LastSeq: 5},
			lastN:      200,
			wantPolicy: jetstream.DeliverByStartSequencePolicy,
			wantSeq:    1,
		},
		{
			name:       "last_n slices tail properly",
			state:      jetstream.StreamState{Msgs: 500, FirstSeq: 101, LastSeq: 600},
			lastN:      50,
			wantPolicy: jetstream.DeliverByStartSequencePolicy,
			wantSeq:    551,
		},
		{
			name:        "since_seq resumes at since_seq + 1",
			state:       jetstream.StreamState{Msgs: 100, FirstSeq: 1, LastSeq: 100},
			hasSinceSeq: true,
			sinceSeq:    42,
			wantPolicy:  jetstream.DeliverByStartSequencePolicy,
			wantSeq:     43,
		},
		{
			name:        "since_seq equal to LastSeq waits for next seq",
			state:       jetstream.StreamState{Msgs: 100, FirstSeq: 1, LastSeq: 100},
			hasSinceSeq: true,
			sinceSeq:    100,
			wantPolicy:  jetstream.DeliverByStartSequencePolicy,
			wantSeq:     101,
		},
		{
			name:        "since_seq older than FirstSeq clamps to FirstSeq",
			state:       jetstream.StreamState{Msgs: 50, FirstSeq: 51, LastSeq: 100},
			hasSinceSeq: true,
			sinceSeq:    10,
			wantPolicy:  jetstream.DeliverByStartSequencePolicy,
			wantSeq:     51,
		},
		{
			name:        "since_seq greater than LastSeq (stream reset) falls back to last_n",
			state:       jetstream.StreamState{Msgs: 12, FirstSeq: 1, LastSeq: 12},
			hasSinceSeq: true,
			sinceSeq:    500,
			lastN:       200,
			wantPolicy:  jetstream.DeliverByStartSequencePolicy,
			wantSeq:     1,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotPol, gotSeq := computeStartPolicy(tc.state, tc.hasSinceSeq, tc.sinceSeq, tc.lastN)
			if gotPol != tc.wantPolicy || gotSeq != tc.wantSeq {
				t.Fatalf("got (%v, %d), want (%v, %d)", gotPol, gotSeq, tc.wantPolicy, tc.wantSeq)
			}
		})
	}
}

func TestAckTokenAndOwner(t *testing.T) {
	t.Parallel()
	cTeam := teamInboxConsumerName("platform_team", "worker_1")
	kind, owner, ok := parseConsumerOwner(cTeam)
	if !ok || kind != "team" || owner != "platform_team" {
		t.Fatalf("team consumer parse failed: kind=%q owner=%q ok=%v (raw=%q)", kind, owner, ok, cTeam)
	}

	cAgent := agentInboxConsumerName("web_ui", "pi_frontend")
	kind, owner, ok = parseConsumerOwner(cAgent)
	if !ok || kind != "ws" || owner != "web_ui" {
		t.Fatalf("agent consumer parse failed: kind=%q owner=%q ok=%v (raw=%q)", kind, owner, ok, cAgent)
	}

	reply := "$JS.ACK.AGENTS_STREAM." + cTeam + ".1.42.1.1700000000.0"
	tok := encodeAckToken(reply)
	gotSubj, gotCons, err := decodeAndValidateAckSubject(tok)
	if err != nil || gotSubj != reply || gotCons != cTeam {
		t.Fatalf("decodeAck failed: subj=%q cons=%q err=%v", gotSubj, gotCons, err)
	}

	// Forged non-ACK subject must fail.
	badTok := encodeAckToken("agents.inbox.other.artifact")
	if _, _, err := decodeAndValidateAckSubject(badTok); err == nil {
		t.Fatalf("expected error for forged ack subject")
	}
}

func TestAuthBoundaries(t *testing.T) {
	t.Parallel()
	tokens := map[string]Principal{
		"tok-fe": {Token: "tok-fe", Name: "fe-agent", Team: "frontend-squad", AllowedWorkspaces: []string{"web_ui"}, Role: RoleAgent},
		"tok-op": {Token: "tok-op", Name: "human_alice", Team: "frontend-squad", AllowedWorkspaces: []string{"*"}, Role: RoleOperator},
	}
	store := newAuthStore(tokens)

	fe := tokens["tok-fe"]
	op := tokens["tok-op"]

	// Agent cannot directly publish cross-team artifact without pending_review (L2 gate enforced).
	bypassArtifact := &bus.Envelope{
		Team: "frontend-squad", ToTeam: "platform-team", WS: "web_ui", From: "pi_fe", Kind: bus.KindArtifact,
	}
	if err := store.AuthorizePublish(&fe, bypassArtifact); err == nil {
		t.Fatalf("expected direct cross-team artifact from agent rejected")
	}

	// Agent CAN submit cross-team artifact as pending_review.
	draftArtifact := &bus.Envelope{
		Team: "frontend-squad", ToTeam: "platform-team", WS: "web_ui", From: "pi_fe", Kind: bus.KindArtifact, State: bus.StatePendingReview,
	}
	if err := store.AuthorizePublish(&fe, draftArtifact); err != nil {
		t.Fatalf("expected pending_review draft allowed, got: %v", err)
	}

	// Agent CAN send cross-team request/response directly without L2 approval.
	xTeamReq := &bus.Envelope{
		Team: "frontend-squad", ToTeam: "platform-team", WS: "web_ui", From: "pi_fe", Kind: bus.KindRequest,
	}
	if err := store.AuthorizePublish(&fe, xTeamReq); err != nil {
		t.Fatalf("expected cross-team request allowed, got: %v", err)
	}

	// Agent cannot spoof human sender identity.
	spoofHuman := &bus.Envelope{
		Team: "frontend-squad", WS: "web_ui", From: "human_ops", To: "pi_qa", Kind: bus.KindResponse,
	}
	if err := store.AuthorizePublish(&fe, spoofHuman); err == nil {
		t.Fatalf("expected agent human spoofing rejected")
	}

	// Agent cannot spoof another team.
	spoofTeam := &bus.Envelope{
		Team: "platform-team", WS: "web_ui", From: "pi_fe", To: "pi_a", Kind: bus.KindRequest,
	}
	if err := store.AuthorizePublish(&fe, spoofTeam); err == nil {
		t.Fatalf("expected team spoof rejected")
	}

	// Generic POST /api/events rejects approved_by for both agents and operators
	// (single authoritative review path is /api/reviews/{draftId}/approve|reject).
	approved := &bus.Envelope{
		Team: "frontend-squad", ToTeam: "platform-team", WS: "web_ui", From: "pi_fe", ApprovedBy: "fake_name", Kind: bus.KindArtifact,
	}
	if err := store.AuthorizePublish(&fe, approved); err == nil {
		t.Fatalf("expected agent approved_by rejected")
	}
	if err := store.AuthorizePublish(&op, approved); err == nil {
		t.Fatalf("expected operator approved_by rejected on /api/events")
	}

	// Cookie auth must NOT authenticate requests (CSRF hardening).
	cookieReq := httptest.NewRequest(http.MethodPost, "/api/events", nil)
	cookieReq.AddCookie(&http.Cookie{Name: "msgbus_token", Value: "tok-fe"})
	if _, ok := store.Authenticate(cookieReq); ok {
		t.Fatalf("expected cookie authentication rejected")
	}

	// Agent cannot forge operator rejection decisions (state or rejected_by).
	forgedReject := &bus.Envelope{
		Team: "frontend-squad", WS: "web_ui", From: "pi_fe", To: "pi_qa", Kind: bus.KindResponse, State: bus.StateRejected, CorrID: "evt_draft",
	}
	if err := store.AuthorizePublish(&fe, forgedReject); err == nil {
		t.Fatalf("expected agent forged rejection rejected")
	}
	forgedRejectActor := &bus.Envelope{
		Team: "frontend-squad", WS: "web_ui", From: "pi_fe", To: "pi_qa", Kind: bus.KindResponse, RejectedBy: "human_alice", CorrID: "evt_draft",
	}
	if err := store.AuthorizePublish(&fe, forgedRejectActor); err == nil {
		t.Fatalf("expected agent rejected_by rejected")
	}

	// Agent cannot read another team's inbox.
	if err := store.AuthorizeInbox(&fe, "platform-team", ""); err == nil {
		t.Fatalf("expected cross-team inbox read rejected")
	}
	if err := store.AuthorizeInbox(&fe, "frontend-squad", ""); err != nil {
		t.Fatalf("expected own team inbox read allowed, got: %v", err)
	}
}

func TestCORSAndContentType(t *testing.T) {
	t.Parallel()
	allowed := parseCORSOrigins("http://127.0.0.1:5173, http://localhost:5173")
	h := corsMiddleware(allowed, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !isJSONContentType(r) {
			w.WriteHeader(http.StatusUnsupportedMediaType)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))

	// Evil origin with text/plain must not get ACAO header and must get 415.
	req := httptest.NewRequest(http.MethodPost, "/api/events", nil)
	req.Header.Set("Origin", "https://evil.example")
	req.Header.Set("Content-Type", "text/plain")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusUnsupportedMediaType {
		t.Fatalf("expected 415 for text/plain, got %d", rec.Code)
	}
	if got := rec.Header().Get("Access-Control-Allow-Origin"); got != "" {
		t.Fatalf("expected empty ACAO for disallowed origin, got %q", got)
	}

	// Allowed origin with application/json passes.
	req2 := httptest.NewRequest(http.MethodPost, "/api/events", nil)
	req2.Header.Set("Origin", "http://127.0.0.1:5173")
	req2.Header.Set("Content-Type", "application/json; charset=utf-8")
	rec2 := httptest.NewRecorder()
	h.ServeHTTP(rec2, req2)
	if rec2.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec2.Code)
	}
	if got := rec2.Header().Get("Access-Control-Allow-Origin"); got != "http://127.0.0.1:5173" {
		t.Fatalf("unexpected ACAO: %q", got)
	}
}

func TestHealthcheckURLAndProbe(t *testing.T) {
	t.Parallel()
	cases := map[string]string{
		":8081":               "http://127.0.0.1:8081/healthz",
		"0.0.0.0:8081":        "http://127.0.0.1:8081/healthz",
		"[::]:8081":           "http://127.0.0.1:8081/healthz",
		"127.0.0.1:18081":     "http://127.0.0.1:18081/healthz",
		"http://127.0.0.1:80": "http://127.0.0.1:80/healthz",
	}
	for in, want := range cases {
		if got := healthcheckURL(in); got != want {
			t.Fatalf("healthcheckURL(%q) = %q, want %q", in, got, want)
		}
	}

	okSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/healthz" {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer okSrv.Close()
	if err := runHealthcheck(okSrv.URL); err != nil {
		t.Fatalf("expected healthy probe to pass, got %v", err)
	}

	badSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
	}))
	defer badSrv.Close()
	if err := runHealthcheck(badSrv.URL); err == nil {
		t.Fatalf("expected unhealthy probe to fail")
	}
}

func callWhoAmI(t *testing.T, h http.Handler, token string) map[string]any {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/whoami", nil)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	rr := httptest.NewRecorder()
	h.ServeHTTP(rr, req)
	if rr.Code != http.StatusOK {
		t.Fatalf("/api/whoami(%q) = %d, want 200", token, rr.Code)
	}
	if got := rr.Header().Get("Cache-Control"); got != "no-store" {
		t.Fatalf("expected Cache-Control=no-store, got %q", got)
	}
	var out map[string]any
	if err := json.Unmarshal(rr.Body.Bytes(), &out); err != nil {
		t.Fatalf("decode whoami: %v", err)
	}
	return out
}

func TestWhoAmIHandler(t *testing.T) {
	t.Parallel()
	store := newAuthStore(map[string]Principal{
		"tok-fe":    {Token: "tok-fe", Name: "fe-agent", Team: "frontend-squad", AllowedWorkspaces: []string{"web_ui"}, Role: RoleAgent},
		"tok-multi": {Token: "tok-multi", Name: "multi-agent", Team: "platform-team", AllowedWorkspaces: []string{"core_api", "billing_api"}, Role: RoleAgent},
		"tok-op":    {Token: "tok-op", Name: "human_alice", Team: "frontend-squad", AllowedWorkspaces: []string{"*"}, Role: RoleOperator},
	})
	h := (&Server{auth: store}).newHandler(nil)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/whoami", nil))
	if rec.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated /api/whoami = %d, want 401", rec.Code)
	}

	fe := callWhoAmI(t, h, "tok-fe")
	if fe["auth_enabled"] != true || fe["role"] != RoleAgent || fe["team"] != "frontend-squad" || fe["default_ws"] != "web_ui" {
		t.Fatalf("unexpected fe whoami: %+v", fe)
	}
	if got := callWhoAmI(t, h, "tok-multi")["default_ws"]; got != "" {
		t.Fatalf("expected empty default_ws for multi-workspace token, got %q", got)
	}
	op := callWhoAmI(t, h, "tok-op")
	if op["role"] != RoleOperator || op["default_ws"] != "" || op["name"] != "human_alice" {
		t.Fatalf("unexpected operator whoami: %+v", op)
	}

	open := callWhoAmI(t, (&Server{auth: NewDisabledAuth()}).newHandler(nil), "")
	if open["auth_enabled"] != false || open["role"] != RoleOperator {
		t.Fatalf("unexpected no-auth whoami: %+v", open)
	}
}

func TestLogPresenceEvent(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	origOut := log.Writer()
	log.SetOutput(&buf)
	defer log.SetOutput(origOut)

	// Heartbeat and duplicate must stay silent.
	logPresenceEvent(&bus.Envelope{Team: "t1", WS: "w1", From: "a1", Kind: bus.KindEvent, EventType: bus.EventTypeHeartbeat, State: bus.StateIdle, Summary: "SECRET_HB"}, 1, false)
	logPresenceEvent(&bus.Envelope{Team: "t1", WS: "w1", From: "a1", Kind: bus.KindEvent, EventType: bus.EventTypeJoin, State: bus.StateIdle, Summary: "SECRET_DUP"}, 2, true)
	if buf.Len() != 0 {
		t.Fatalf("expected no log for heartbeat/duplicate, got: %s", buf.String())
	}

	// Structured join logs action without raw untrusted summary.
	logPresenceEvent(&bus.Envelope{Team: "t1", WS: "w1", From: "a1", Kind: bus.KindEvent, EventType: bus.EventTypeJoin, State: bus.StateIdle, Summary: "RAW_INJECTION\nFAKE_LINE"}, 3, false)
	out := buf.String()
	if !strings.Contains(out, "bridge: agent join team=t1 ws=w1 agent=a1 state=idle seq=3") {
		t.Fatalf("unexpected structured join log: %s", out)
	}
	if strings.Contains(out, "RAW_INJECTION") || strings.Contains(out, "FAKE_LINE") {
		t.Fatalf("raw summary must not be logged: %s", out)
	}

	// Legacy summary fallback still logs rejoin.
	buf.Reset()
	logPresenceEvent(&bus.Envelope{Team: "t1", WS: "w1", From: "a1", Kind: bus.KindEvent, State: bus.StateIdle, Summary: "pi interactive session reconnected"}, 4, false)
	if !strings.Contains(buf.String(), "bridge: agent rejoin") {
		t.Fatalf("expected legacy rejoin log, got: %s", buf.String())
	}
}
