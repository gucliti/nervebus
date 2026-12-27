package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go/jetstream"
)

func getDelivery(t *testing.T, st *hubTestStack, tok, id string) (int, api.DeliveryResponse, http.Header) {
	t.Helper()
	resp := doJSONReq(t, http.MethodGet, st.ts.URL+"/api/delivery/"+id, tok, "")
	defer func() { _ = resp.Body.Close() }()
	var out api.DeliveryResponse
	if resp.StatusCode == http.StatusOK {
		if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
			t.Fatal(err)
		}
	}
	return resp.StatusCode, out, resp.Header
}

func deliveryStack(t *testing.T, durable string) *hubTestStack {
	t.Helper()
	tokens, agents := makeHubTokens([]string{"team-a", "team-b"}, 1)
	tokens["tok-obs-b"] = Principal{Token: "tok-obs-b", Name: "watch_b", Role: RoleObserver, AllowedTeams: []string{"team-b"}, AllowedWorkspaces: []string{"*"}}
	return startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: durable})
}

// TestDeliveryQueueReceipt: a queue message is unowned until an agent holds it, owned (and in
// flight) while it waits for the ack, and acked only after the agent's ack went through.
func TestDeliveryQueueReceipt(t *testing.T) {
	t.Parallel()
	st := deliveryStack(t, "dlv-queue")
	s := openHubStream(t, st.ts.URL, st.agents[0].token)
	publishMail(t, st, bus.DeliveryQueue, "evt_dq1")
	if f := nextHubFrame(t, s, 5*time.Second); f.ID != "evt_dq1" {
		t.Fatalf("frame %+v", f)
	}
	code, got, h := getDelivery(t, st, "tok-op", "evt_dq1")
	if code != http.StatusOK || h.Get("Cache-Control") != "no-store" {
		t.Fatalf("receipt: %d cache=%q", code, h.Get("Cache-Control"))
	}
	if got.Delivery != "queue" || got.AckModel != "hub_ack" || got.Status != "owned" || got.Basis != "ledger" || got.Redacted {
		t.Fatalf("owned receipt %+v", got)
	}
	if got.Owner == nil || got.Owner.Agent != "a0" || got.Owner.Team != "team-a" || got.Target != nil {
		t.Fatalf("owner %+v", got.Owner)
	}
	if got.Live == nil || !got.Live.InFlight || got.Live.Attempts < 1 {
		t.Fatalf("an unacked delivery on a connected agent must be live: %+v", got.Live)
	}
	if _, err := s.st.Ack(context.Background(), []string{"evt_dq1"}); err != nil {
		t.Fatal(err)
	}
	testutil.WaitUntil(t, 5*time.Second, "queue receipt acked", func() bool {
		_, r, _ := getDelivery(t, st, "tok-op", "evt_dq1")
		return r.Status == "acked"
	})
	_, r, _ := getDelivery(t, st, "tok-op", "evt_dq1")
	if r.Owner == nil || r.Owner.Agent != "a0" || r.Live != nil || r.Basis != "ledger" {
		t.Fatalf("acked receipt %+v", r)
	}
}

// TestDeliveryUnowned: a queue message with no agent online is indexed but owned by nobody.
func TestDeliveryUnowned(t *testing.T) {
	t.Parallel()
	st := deliveryStack(t, "dlv-unowned")
	publishMail(t, st, bus.DeliveryQueue, "evt_du1")
	testutil.WaitUntil(t, 5*time.Second, "indexed", func() bool {
		c, _, _ := getDelivery(t, st, "tok-op", "evt_du1")
		return c == http.StatusOK
	})
	_, r, _ := getDelivery(t, st, "tok-op", "evt_du1")
	if r.Status != "unowned" || r.Basis != "published" || r.Owner != nil {
		t.Fatalf("unowned receipt %+v", r)
	}
}

// TestDeliveryDirectReceipt: direct mail is unacked until the agent acks it; the target comes
// from the address and the owner is always null.
func TestDeliveryDirectReceipt(t *testing.T) {
	t.Parallel()
	st := deliveryStack(t, "dlv-direct")
	s := openHubStream(t, st.ts.URL, st.agents[0].token)
	publishMail(t, st, bus.DeliveryDirect, "evt_dd1")
	nextHubFrame(t, s, 5*time.Second)
	_, r, _ := getDelivery(t, st, "tok-op", "evt_dd1")
	if r.Delivery != "direct" || r.Status != "unacked" || r.Owner != nil || r.Target == nil || r.Target.Agent != "a0" || r.Live == nil {
		t.Fatalf("unacked direct %+v", r)
	}
	if _, err := s.st.Ack(context.Background(), []string{"evt_dd1"}); err != nil {
		t.Fatal(err)
	}
	testutil.WaitUntil(t, 5*time.Second, "direct acked", func() bool {
		_, r, _ := getDelivery(t, st, "tok-op", "evt_dd1")
		return r.Status == "acked"
	})
}

func TestDeliveryBroadcastNoAck(t *testing.T) {
	t.Parallel()
	st := deliveryStack(t, "dlv-bcast")
	s := openHubStream(t, st.ts.URL, st.agents[0].token)
	publishMail(t, st, bus.DeliveryBroadcast, "evt_db1")
	nextHubFrame(t, s, 5*time.Second)
	_, r, _ := getDelivery(t, st, "tok-op", "evt_db1")
	if r.Delivery != "broadcast" || r.AckModel != "none" || r.Status != "no_ack" || r.Basis != "published" || r.Owner != nil || r.Target != nil {
		t.Fatalf("broadcast receipt %+v", r)
	}
}

// TestDeliveryScopeAndErrors: every id the caller may not see answers one uniform 404, an
// owner outside the caller's scope is redacted, and bad ids, admins and no-auth are refused.
func TestDeliveryScopeAndErrors(t *testing.T) {
	t.Parallel()
	st := deliveryStack(t, "dlv-scope")
	sB := openHubStream(t, st.ts.URL, st.agents[1].token)
	cross := &bus.Envelope{ID: "evt_dx1", Team: "team-a", ToTeam: "team-b", WS: "ws", From: "a0", Kind: bus.KindRequest, Delivery: bus.DeliveryQueue, Summary: "x"}
	if _, _, err := bus.PublishEnvelope(context.Background(), st.srv.js, cross); err != nil {
		t.Fatal(err)
	}
	nextHubFrame(t, sB, 5*time.Second)

	// The sender sees the receipt, but the owner is in another team: redacted.
	code, r, _ := getDelivery(t, st, st.agents[0].token, "evt_dx1")
	if code != http.StatusOK || r.Owner != nil || !r.Redacted || r.Status != "owned" {
		t.Fatalf("sender view: %d %+v", code, r)
	}
	// The addressee's own team sees its owner.
	if _, r, _ = getDelivery(t, st, "tok-op", "evt_dx1"); r.Owner == nil || r.Redacted {
		t.Fatalf("operator view %+v", r)
	}
	// An observer of team-b sees it too (addressed to team-b); an agent of an unrelated scope does not.
	if c, _, _ := getDelivery(t, st, "tok-obs-b", "evt_dx1"); c != http.StatusOK {
		t.Fatalf("observer of the addressee = %d", c)
	}
	publishMail(t, st, bus.DeliveryQueue, "evt_dpriv")
	testutil.WaitUntil(t, 5*time.Second, "indexed", func() bool { c, _, _ := getDelivery(t, st, "tok-op", "evt_dpriv"); return c == 200 })
	for name, tc := range map[string]struct {
		tok, id string
		want    int
	}{
		"out of scope agent": {st.agents[1].token, "evt_dpriv", 404},
		"out of scope obs":   {"tok-obs-b", "evt_dpriv", 404},
		"unknown id":         {"tok-op", "evt_none", 404},
		"malformed id":       {"tok-op", "bad%20id", 400},
		"no token":           {"", "evt_dx1", 401},
		"bad token":          {"tok-bad", "evt_dx1", 401},
	} {
		if c, _, _ := getDelivery(t, st, tc.tok, tc.id); c != tc.want {
			t.Errorf("%s: %d, want %d", name, c, tc.want)
		}
	}
	a, _, _ := getDelivery(t, st, "tok-op", "evt_dpriv")
	b, _, _ := getDelivery(t, st, st.agents[1].token, "evt_dpriv")
	if a != 200 || b != 404 {
		t.Fatalf("scope: %d %d", a, b)
	}
}

// TestDeliveryNotIndexed: heartbeats and review drafts are not deliveries.
func TestDeliveryNotIndexed(t *testing.T) {
	t.Parallel()
	st := deliveryStack(t, "dlv-skip")
	for id, env := range map[string]*bus.Envelope{
		"evt_ev1":  {ID: "evt_ev1", Team: "team-a", WS: "ws", From: "a0", Kind: bus.KindEvent, EventType: bus.EventTypeHeartbeat, State: bus.StateIdle},
		"evt_art1": {ID: "evt_art1", Team: "team-a", ToTeam: "team-b", WS: "ws", From: "a0", Kind: bus.KindArtifact, State: bus.StatePendingReview, Delivery: bus.DeliveryQueue, Summary: "d"},
	} {
		if _, _, err := bus.PublishEnvelope(context.Background(), st.srv.js, env); err != nil {
			t.Fatal(id, err)
		}
	}
	publishMail(t, st, bus.DeliveryQueue, "evt_after")
	testutil.WaitUntil(t, 5*time.Second, "later mail indexed", func() bool { c, _, _ := getDelivery(t, st, "tok-op", "evt_after"); return c == 200 })
	for _, id := range []string{"evt_ev1", "evt_art1"} {
		if c, _, _ := getDelivery(t, st, "tok-op", id); c != http.StatusNotFound {
			t.Errorf("%s indexed: %d", id, c)
		}
	}
}

func TestDeliveryNoAuthAdmin(t *testing.T) {
	t.Parallel()
	s := &Server{auth: NewDisabledAuth()}
	rec := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodGet, "/api/delivery/evt_x", nil)
	req.SetPathValue("eventID", "evt_x")
	s.handleDelivery(rec, req, &Principal{Role: RoleOperator})
	if rec.Code != http.StatusForbidden {
		t.Fatalf("no-auth = %d", rec.Code)
	}
	if err := (&AuthStore{enabled: true}).AuthorizeRead(&Principal{Role: RoleAdmin}); err == nil {
		t.Fatal("admin must not read delivery receipts")
	}
}

func TestDeliveryIndexBounds(t *testing.T) {
	t.Parallel()
	now := time.Now()
	x := newDeliveryIndex(3, time.Hour)
	x.now = func() time.Time { return now }
	for i := 0; i < 5; i++ {
		x.add(&deliveryRec{id: fmt.Sprintf("e%d", i), seq: uint64(i)})
	}
	for i, want := range []bool{false, false, true, true, true} {
		if _, ok := x.lookup(fmt.Sprintf("e%d", i)); ok != want {
			t.Fatalf("e%d present=%v want %v (FIFO eviction)", i, ok, want)
		}
	}
	x.add(&deliveryRec{id: "e4", seq: 40}) // a redelivery updates in place, evicts nothing
	if r, ok := x.lookup("e2"); !ok || r.seq != 2 {
		t.Fatal("redelivery evicted an older entry")
	}
	if r, _ := x.lookup("e4"); r.seq != 40 {
		t.Fatalf("redelivery not refreshed: %+v", r)
	}
	now = now.Add(2 * time.Hour)
	if _, ok := x.lookup("e3"); ok {
		t.Fatal("entry outlived the TTL")
	}
	var nilIdx *deliveryIndex
	nilIdx.add(&deliveryRec{id: "x"})
	nilIdx.markAcked("x")
	if _, ok := nilIdx.lookup("x"); ok {
		t.Fatal("nil index found something")
	}
}

// TestDeliverySeededAtPublish: the publish path records the delivery before it returns, so a
// receipt exists at once with no agent online and before the hub has seen the message. The
// publish function is stubbed, so the hub provably never routes these ids.
func TestDeliverySeededAtPublish(t *testing.T) {
	t.Parallel()
	st := deliveryStack(t, "dlv-seed")
	fake := func(_ context.Context, _ jetstream.JetStream, e *bus.Envelope) (string, *jetstream.PubAck, error) {
		return "agents.fake", &jetstream.PubAck{Sequence: 900}, nil
	}
	for _, tc := range []struct {
		id, delivery, status, basis string
	}{
		{"evt_seed_q", bus.DeliveryQueue, "unowned", "published"},
		{"evt_seed_d", bus.DeliveryDirect, "unacked", "published"},
		{"evt_seed_b", bus.DeliveryBroadcast, "no_ack", "published"},
	} {
		env := hubMail(tc.id, tc.delivery)
		if _, _, err := st.srv.publishPreparedEnvelope(context.Background(), env, fake); err != nil {
			t.Fatal(err)
		}
		code, r, _ := getDelivery(t, st, "tok-op", tc.id)
		if code != http.StatusOK || r.Status != tc.status || r.Basis != tc.basis || r.Seq != 900 {
			t.Errorf("%s: %d %+v", tc.id, code, r)
		}
	}
	// Drafts and heartbeats are never seeded.
	draft := hubMail("evt_seed_draft", bus.DeliveryQueue)
	draft.Kind, draft.State, draft.ToTeam = bus.KindArtifact, bus.StatePendingReview, "team-b"
	if _, _, err := st.srv.publishPreparedEnvelope(context.Background(), draft, fake); err != nil {
		t.Fatal(err)
	}
	if c, _, _ := getDelivery(t, st, "tok-op", "evt_seed_draft"); c != http.StatusNotFound {
		t.Fatalf("draft seeded: %d", c)
	}
}

// TestDeliverySeedKeep: a seed arriving after the hub acked the message does not
// reset it to unowned.
func TestDeliverySeedKeep(t *testing.T) {
	t.Parallel()
	x := newDeliveryIndex(8, time.Hour)
	x.add(&deliveryRec{id: "e1", kind: 'q', seq: 5})
	x.markAcked("e1")
	x.setOwner("e1", "team-a.ws.a0")
	x.seed(&deliveryRec{id: "e1", kind: 'q', seq: 5})
	if r, _ := x.lookup("e1"); !r.acked || r.owner != "team-a.ws.a0" {
		t.Fatalf("seed overwrote hub state: %+v", r)
	}
	x.add(&deliveryRec{id: "e1", kind: 'q', seq: 5}) // a hub refresh keeps them too
	if r, _ := x.lookup("e1"); !r.acked || r.owner != "team-a.ws.a0" {
		t.Fatalf("refresh dropped hub state: %+v", r)
	}
}

// TestDeliveryPostThenGet: a receipt is readable right after POST /api/events and
// right after an approve, with no agent online and without waiting for the hub.
func TestDeliveryPostThenGet(t *testing.T) {
	t.Parallel()
	st := deliveryStack(t, "dlv-http")
	body := `{"id":"evt_http_q","team":"team-a","to_team":"team-a","ws":"ws","from":"human_op","kind":"request","summary":"x","delivery":"queue"}`
	resp := doJSONReq(t, http.MethodPost, st.ts.URL+"/api/events", "tok-op", body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("post: %d", resp.StatusCode)
	}
	if c, r, _ := getDelivery(t, st, "tok-op", "evt_http_q"); c != http.StatusOK || r.Status != "unowned" {
		t.Fatalf("after post: %d %+v", c, r)
	}
	draft := `{"id":"evt_http_art","team":"team-a","to_team":"team-b","ws":"ws","from":"a0","kind":"artifact","state":"pending_review","summary":"x","delivery":"queue"}`
	resp = doJSONReq(t, http.MethodPost, st.ts.URL+"/api/events", st.agents[0].token, draft)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("draft: %d", resp.StatusCode)
	}
	if c, _, _ := getDelivery(t, st, "tok-op", "evt_http_art"); c != http.StatusNotFound {
		t.Fatalf("a pending draft has a receipt: %d", c)
	}
	resp = doJSONReq(t, http.MethodPost, st.ts.URL+"/api/reviews/evt_http_art/approve", "tok-op", `{}`)
	var out struct {
		ID string `json:"id"`
	}
	_ = json.NewDecoder(resp.Body).Decode(&out)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted || out.ID == "" {
		t.Fatalf("approve: %d %+v", resp.StatusCode, out)
	}
	if c, r, _ := getDelivery(t, st, "tok-op", out.ID); c != http.StatusOK || r.Status != "unowned" {
		t.Fatalf("after approve: %d %+v", c, r)
	}
}

// TestDeliveryKeepsLastOwner: after the owner acks, the receipt still names it to a caller
// whose scope covers it and redacts it for one whose scope does not.
func TestDeliveryKeepsLastOwner(t *testing.T) {
	t.Parallel()
	st := deliveryStack(t, "dlv-owner")
	sB := openHubStream(t, st.ts.URL, st.agents[1].token)
	cross := &bus.Envelope{ID: "evt_do1", Team: "team-a", ToTeam: "team-b", WS: "ws", From: "a0", Kind: bus.KindRequest, Delivery: bus.DeliveryQueue, Summary: "x"}
	if _, _, err := bus.PublishEnvelope(context.Background(), st.srv.js, cross); err != nil {
		t.Fatal(err)
	}
	nextHubFrame(t, sB, 5*time.Second)
	if _, err := sB.st.Ack(context.Background(), []string{"evt_do1"}); err != nil {
		t.Fatal(err)
	}
	testutil.WaitUntil(t, 5*time.Second, "acked", func() bool { _, r, _ := getDelivery(t, st, "tok-op", "evt_do1"); return r.Status == "acked" })
	_, r, _ := getDelivery(t, st, "tok-op", "evt_do1")
	if r.Owner == nil || r.Owner.Team != "team-b" || r.Redacted || r.Live != nil {
		t.Fatalf("operator view of an acked message: %+v", r)
	}
	if _, r, _ = getDelivery(t, st, st.agents[0].token, "evt_do1"); r.Owner != nil || !r.Redacted || r.Status != "acked" {
		t.Fatalf("sender view of an acked message: %+v", r)
	}
}

// TestDeliveryReadOnly: reading the stream (SSE, as wait and the Board do) never
// acks, owns or joins anything: receipts stay unowned/unacked, no hub session appears and no
// consumer is created.
func TestDeliveryReadOnly(t *testing.T) {
	t.Parallel()
	st := deliveryStack(t, "dlv-sse")
	req, _ := http.NewRequest(http.MethodGet, st.ts.URL+"/api/stream?last_n=1", nil)
	req.Header.Set("Authorization", "Bearer tok-op")
	resp, err := http.DefaultClient.Do(req)
	if err != nil || resp.StatusCode != http.StatusOK {
		t.Fatalf("open stream: %v", err)
	}
	t.Cleanup(func() { _ = resp.Body.Close() })
	seen := make(chan string, 64)
	go func() {
		sc := bufio.NewScanner(resp.Body)
		for sc.Scan() {
			seen <- sc.Text()
		}
	}()
	consumers := func() int {
		info, err := st.srv.stream.Info(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		return info.State.Consumers
	}
	waitSSETracked(t, st.srv, 1)
	before := consumers()
	publishMail(t, st, bus.DeliveryQueue, "evt_ro_q")
	publishMail(t, st, bus.DeliveryDirect, "evt_ro_d")
	for got := 0; got < 2; {
		select {
		case l := <-seen:
			if strings.Contains(l, "evt_ro_q") || strings.Contains(l, "evt_ro_d") {
				got++
			}
		case <-time.After(5 * time.Second):
			t.Fatal("stream never delivered the mail")
		}
	}
	testutil.WaitUntil(t, 5*time.Second, "indexed", func() bool {
		a, _, _ := getDelivery(t, st, "tok-op", "evt_ro_q")
		b, _, _ := getDelivery(t, st, "tok-op", "evt_ro_d")
		return a == http.StatusOK && b == http.StatusOK
	})
	_, q, _ := getDelivery(t, st, "tok-op", "evt_ro_q")
	_, d, _ := getDelivery(t, st, "tok-op", "evt_ro_d")
	if q.Status != "unowned" || d.Status != "unacked" || q.Live != nil || d.Live != nil {
		t.Fatalf("reading changed delivery state: %+v %+v", q, d)
	}
	st.hub.mu.RLock()
	joined := 0
	for _, a := range st.hub.agents {
		a.mu.Lock()
		if a.connected {
			joined++
		}
		a.mu.Unlock()
	}
	st.hub.mu.RUnlock()
	if joined != 0 || consumers() != before {
		t.Fatalf("reading created hub state: connected=%d consumers %d -> %d", joined, before, consumers())
	}
}
