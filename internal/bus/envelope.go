package bus

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strings"
	"time"
	"unicode"
)

const (
	KindRequest  = "request"
	KindResponse = "response"
	KindEvent    = "event"
	KindArtifact = "artifact"

	StateIdle          = "idle"
	StateWorking       = "working"
	StateBlocked       = "blocked"
	StateDone          = "done"
	StateError         = "error"
	StateOffline       = "offline"
	StatePendingReview = "pending_review"
	StateRejected      = "rejected"

	EventTypeJoin      = "join"
	EventTypeRejoin    = "rejoin"
	EventTypeHeartbeat = "heartbeat"
	EventTypeLeave     = "leave"

	ReservedInboxToken = "inbox"
	// Mail subjects are agents.<inbox|bcast|direct>.<...> while state events and review drafts
	// are agents.<ws>.<...>, so a workspace with one of these names would be routed as mail.
	ReservedBcastToken  = "bcast"
	ReservedDirectToken = "direct"

	// Delivery modes (additive; empty keeps the legacy subject inference).
	DeliveryQueue     = "queue"     // team work queue: one message, one agent of to_team
	DeliveryBroadcast = "broadcast" // every agent of to_team, per-agent consumers
	DeliveryDirect    = "direct"    // one logical agent addressed by to_team+to_ws+to

	CurrentSchemaVersion = 2
	ProtocolVersion      = 1 // Bridge HTTP API version (distinct from envelope schema_version)
	DefaultMaxHops       = 8

	// TeamQueueConsumer is the default durable consumer name of a team work queue. Pi, DSH and
	// `nervebus run` all default to it so one queue message reaches exactly one of them. The
	// bridge already scopes consumer names by team, so the name needs no team suffix.
	TeamQueueConsumer = "team"
	MaxAllowedHops    = 64
)

var tokenRe = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

// Ref points to an external artifact/resource.
// UnmarshalJSON accepts either a structured object or a plain URI string.
type Ref struct {
	URI         string `json:"uri"`
	ContentType string `json:"content_type,omitempty"`
	SHA256      string `json:"sha256,omitempty"`
	Title       string `json:"title,omitempty"`
}

func (r *Ref) UnmarshalJSON(data []byte) error {
	var s string
	if err := json.Unmarshal(data, &s); err == nil {
		r.URI = s
		return nil
	}
	type alias Ref
	var a alias
	if err := json.Unmarshal(data, &a); err != nil {
		return err
	}
	*r = Ref(a)
	return nil
}

// ReplyTo names the origin that should receive the final response when a
// request is relayed across multiple hops.
type ReplyTo struct {
	Team   string `json:"team,omitempty"`
	WS     string `json:"ws,omitempty"`
	Agent  string `json:"agent,omitempty"`
	CorrID string `json:"corr_id,omitempty"`
	// Mode selects how the reply is delivered: "queue" (team work queue, requires team) or
	// "direct" (team+ws+agent, all three required). Required.
	Mode string `json:"mode,omitempty"`
}

// Envelope is the canonical message structure on AGENTS_STREAM.
type Envelope struct {
	ID            string          `json:"id,omitempty"`
	TS            string          `json:"ts,omitempty"`
	SchemaVersion int             `json:"schema_version,omitempty"`
	TraceID       string          `json:"trace_id,omitempty"`
	CorrID        string          `json:"corr_id,omitempty"`
	ParentID      string          `json:"parent_id,omitempty"`
	DraftID       string          `json:"draft_id,omitempty"`
	Team          string          `json:"team,omitempty"`
	ToTeam        string          `json:"to_team,omitempty"`
	WS            string          `json:"ws"`
	ToWS          string          `json:"to_ws,omitempty"`
	From          string          `json:"from"`
	To            string          `json:"to,omitempty"`
	Kind          string          `json:"kind"`
	EventType     string          `json:"event_type,omitempty"`
	ArtifactType  string          `json:"artifact_type,omitempty"`
	State         string          `json:"state,omitempty"`
	ApprovedBy    string          `json:"approved_by,omitempty"`
	RejectedBy    string          `json:"rejected_by,omitempty"`
	Summary       string          `json:"summary,omitempty"`
	Payload       json.RawMessage `json:"payload,omitempty"`
	Refs          []Ref           `json:"refs,omitempty"`
	ReplyTo       *ReplyTo        `json:"reply_to,omitempty"`
	Delivery      string          `json:"delivery,omitempty"`
	ReplyRequired bool            `json:"reply_required,omitempty"`
	NoReply       bool            `json:"no_reply,omitempty"`
	Hop           int             `json:"hop,omitempty"`
	MaxHops       int             `json:"max_hops,omitempty"`
	PresenceGen   uint64          `json:"presence_gen,omitempty"`
	ExpiresAt     string          `json:"expires_at,omitempty"`
}

func IsValidToken(s string) bool {
	return tokenRe.MatchString(s)
}

// IsReservedWorkspace reports a workspace name that collides with the mail subject
// namespace (exact, case-sensitive match).
func IsReservedWorkspace(ws string) bool {
	return ws == ReservedInboxToken || ws == ReservedBcastToken || ws == ReservedDirectToken
}

// GenerateID returns a new random event ID in the format evt_<16 hex>.
func GenerateID() string {
	var b [8]byte
	if _, err := rand.Read(b[:]); err != nil {
		return fmt.Sprintf("evt_%016x", time.Now().UnixNano())
	}
	return "evt_" + hex.EncodeToString(b[:])
}

// FillDefaults populates missing id, ts, and schema_version fields.
func (e *Envelope) FillDefaults(now time.Time) {
	if e.ID == "" {
		e.ID = GenerateID()
	}
	if e.TS == "" {
		e.TS = now.UTC().Format("2006-01-02T15:04:05.000Z")
	}
	if e.SchemaVersion == 0 {
		e.SchemaVersion = CurrentSchemaVersion
	}
}

// IsCrossTeam reports whether the envelope targets a different team's inbox.
func (e *Envelope) IsCrossTeam() bool {
	return e.ToTeam != "" && e.ToTeam != e.Team
}

// IsExpired reports whether the optional expires_at deadline (RFC3339) has passed.
// An empty expires_at never expires (client-evaluated, opt-in).
func (e Envelope) IsExpired(now time.Time) bool {
	if e.ExpiresAt == "" {
		return false
	}
	t, err := time.Parse(time.RFC3339, e.ExpiresAt)
	if err != nil {
		return false
	}
	return now.After(t)
}

// Validate checks envelope fields against the envelope rules.
func (e *Envelope) Validate() error {
	if err := e.validateVersionAndHops(); err != nil {
		return err
	}
	if err := e.validateReplyTo(); err != nil {
		return err
	}
	if err := e.validateTokens(); err != nil {
		return err
	}
	if err := e.validateText(); err != nil {
		return err
	}
	if err := e.validateKindAndState(); err != nil {
		return err
	}
	if err := e.validateReviewRules(); err != nil {
		return err
	}
	if err := ValidatePayload(e.Payload); err != nil {
		return err
	}
	return e.validateRefsAndTS()
}

func validateWorkspaceToken(field, val string, required bool) error {
	if val == "" {
		if required {
			return fmt.Errorf("%s is required", field)
		}
		return nil
	}
	if !IsValidToken(val) {
		return fmt.Errorf("invalid %s token %q", field, val)
	}
	if IsReservedWorkspace(val) {
		return fmt.Errorf("%s cannot be reserved token %q", field, val)
	}
	return nil
}

func validateOptionalToken(field, val string) error {
	if val != "" && !IsValidToken(val) {
		return fmt.Errorf("invalid %s token %q", field, val)
	}
	return nil
}

func (e *Envelope) validateVersionAndHops() error {
	// 0 means "not set yet" (FillDefaults assigns the current version); anything older than
	// the current schema is rejected: schema 2 requires explicit delivery and reply_to.mode.
	if e.SchemaVersion < 0 || (e.SchemaVersion != 0 && e.SchemaVersion < CurrentSchemaVersion) {
		return fmt.Errorf("unsupported schema_version %d (current %d)", e.SchemaVersion, CurrentSchemaVersion)
	}
	if e.Hop < 0 {
		return fmt.Errorf("invalid hop %d", e.Hop)
	}
	if e.MaxHops < 0 || e.MaxHops > MaxAllowedHops {
		return fmt.Errorf("invalid max_hops %d (must be 0..%d)", e.MaxHops, MaxAllowedHops)
	}
	if e.ID != "" && e.ParentID != "" && e.ParentID == e.ID {
		return fmt.Errorf("parent_id %q cannot equal id", e.ParentID)
	}
	return nil
}

// EffectiveMaxHops resolves the hop budget an envelope is actually held to:
// an omitted max_hops means DefaultMaxHops, and any value above MaxAllowedHops
// (a pre-cap legacy stream entry) clamps to MaxAllowedHops. This is the single
// source of truth shared by ApplyParentHopBudget's parent clamp and the bridge's
// relay gate, so both agree on the boundary.
func EffectiveMaxHops(env *Envelope) int {
	if env == nil {
		return DefaultMaxHops
	}
	maxHops := env.MaxHops
	if maxHops <= 0 {
		maxHops = DefaultMaxHops
	}
	if maxHops > MaxAllowedHops {
		maxHops = MaxAllowedHops
	}
	return maxHops
}

// ApplyParentHopBudget derives a monotonic hop count and clamps max_hops
// against a known parent envelope's hop metadata. Non-waking kind=event
// envelopes keep parent_id for causality without inflating hop counts.
func ApplyParentHopBudget(env *Envelope, parentHop, parentMaxHops int) {
	if env == nil || env.Kind == KindEvent {
		return
	}
	derivedHop := parentHop + 1
	if env.Hop < derivedHop {
		env.Hop = derivedHop
	}
	// The parent's budget is itself resolved through EffectiveMaxHops so a legacy
	// parent with max_hops=0 or >MaxAllowedHops clamps exactly like a live one.
	effectiveParentMax := EffectiveMaxHops(&Envelope{MaxHops: parentMaxHops})
	if env.MaxHops <= 0 || env.MaxHops > effectiveParentMax {
		env.MaxHops = effectiveParentMax
	}
}

func (e *Envelope) validateReplyTo() error {
	if e.ReplyTo == nil {
		return nil
	}
	if e.ReplyTo.Team == "" && e.ReplyTo.Agent == "" {
		return errors.New("reply_to requires at least one of team or agent")
	}
	if err := validateOptionalToken("reply_to.team", e.ReplyTo.Team); err != nil {
		return err
	}
	if err := validateWorkspaceToken("reply_to.ws", e.ReplyTo.WS, false); err != nil {
		return err
	}
	if err := validateOptionalToken("reply_to.agent", e.ReplyTo.Agent); err != nil {
		return err
	}
	if err := validateOptionalToken("reply_to.corr_id", e.ReplyTo.CorrID); err != nil {
		return err
	}
	return e.validateReplyMode()
}

func (e *Envelope) validateReplyMode() error {
	rt := e.ReplyTo
	switch rt.Mode {
	case "":
		return errors.New("reply_to.mode is required (queue|direct)")
	case DeliveryQueue:
		if rt.Team == "" || rt.Agent != "" {
			return errors.New("reply_to.mode=queue requires team and no agent")
		}
	case DeliveryDirect:
		if rt.Team == "" || rt.WS == "" || rt.Agent == "" {
			return errors.New("reply_to.mode=direct requires team, ws and agent")
		}
	default:
		return fmt.Errorf("invalid reply_to.mode %q (must be queue|direct)", rt.Mode)
	}
	return nil
}

func (e *Envelope) validateTokens() error {
	if err := validateOptionalToken("id", e.ID); err != nil {
		return err
	}
	if err := validateOptionalToken("parent_id", e.ParentID); err != nil {
		return err
	}
	if err := validateWorkspaceToken("ws", e.WS, true); err != nil {
		return err
	}
	if err := validateWorkspaceToken("to_ws", e.ToWS, false); err != nil {
		return err
	}
	if err := validateOptionalToken("team", e.Team); err != nil {
		return err
	}
	if err := validateOptionalToken("to_team", e.ToTeam); err != nil {
		return err
	}
	if e.ToTeam != "" && e.ToTeam != e.Team && e.Team == "" {
		return errors.New("team is required when to_team is set")
	}
	if e.ExpiresAt != "" {
		if _, err := time.Parse(time.RFC3339, e.ExpiresAt); err != nil {
			return fmt.Errorf("invalid expires_at %q (must be RFC3339)", e.ExpiresAt)
		}
	}
	if e.From == "" {
		return errors.New("from is required")
	}
	if err := validateOptionalToken("from", e.From); err != nil {
		return err
	}
	if e.To != "*" {
		if err := validateOptionalToken("to", e.To); err != nil {
			return err
		}
	}
	if err := validateOptionalToken("artifact_type", e.ArtifactType); err != nil {
		return err
	}
	return validateOptionalToken("approved_by", e.ApprovedBy)
}

// IsHeartbeat reports whether the envelope is a periodic liveness heartbeat.
// Checks structured event_type first, with a legacy summary fallback for older clients.
func (e *Envelope) IsHeartbeat() bool {
	if e.Kind != KindEvent {
		return false
	}
	if e.EventType != "" {
		return e.EventType == EventTypeHeartbeat
	}
	return (e.State == StateIdle && e.Summary == "runner idle heartbeat") ||
		(e.State == StateWorking && e.Summary == "runner working heartbeat")
}

func validateEventTypeState(eventType, state string) error {
	switch eventType {
	case EventTypeHeartbeat:
		// An empty state is a keepalive-only heartbeat: it renews the lease and leaves the
		// presented state and summary as they are.
		if state != "" && state != StateIdle && state != StateWorking {
			return fmt.Errorf("event_type=heartbeat requires state idle or working (or empty for a keepalive), got %q", state)
		}
	case EventTypeJoin, EventTypeRejoin:
		if state != StateIdle && state != StateWorking {
			return fmt.Errorf("event_type=%s requires state idle or working, got %q", eventType, state)
		}
	case EventTypeLeave:
		if state != StateOffline {
			return fmt.Errorf("event_type=leave requires state offline, got %q", state)
		}
	default:
		return fmt.Errorf("invalid event_type %q (must be join|rejoin|heartbeat|leave)", eventType)
	}
	return nil
}

// validateDelivery checks the explicit delivery mode and its addressing fields.
func (e *Envelope) validateDelivery() error {
	if e.Kind == KindEvent {
		if e.Delivery != "" {
			return fmt.Errorf("delivery is not allowed for kind=event")
		}
		return nil
	}
	if e.Delivery == "" {
		return fmt.Errorf("delivery is required for kind=%s (queue|broadcast|direct)", e.Kind)
	}
	if e.ToTeam == "" {
		return fmt.Errorf("delivery=%s requires to_team", e.Delivery)
	}
	switch e.Delivery {
	case DeliveryQueue, DeliveryBroadcast:
		return e.rejectDirectAddressing()
	case DeliveryDirect:
		if e.To == "" || e.To == "*" || e.To == "broadcast" {
			return fmt.Errorf("delivery=direct requires a concrete to agent")
		}
		if e.ToWS == "" {
			return fmt.Errorf("delivery=direct requires to_ws (agent identity is team+ws+agent)")
		}
	default:
		return fmt.Errorf("invalid delivery %q (must be queue|broadcast|direct)", e.Delivery)
	}
	return nil
}

// rejectDirectAddressing refuses an agent or workspace target on team-level delivery.
func (e *Envelope) rejectDirectAddressing() error {
	if e.To != "" {
		return fmt.Errorf("delivery=%s does not allow to (use delivery=direct to address an agent)", e.Delivery)
	}
	if e.ToWS != "" {
		return fmt.Errorf("delivery=%s does not allow to_ws (use delivery=direct to address a workspace)", e.Delivery)
	}
	return nil
}

func (e *Envelope) validateKindAndState() error {
	if err := e.validateDelivery(); err != nil {
		return err
	}
	if e.NoReply && e.ReplyRequired {
		return errors.New("no_reply and reply_required are mutually exclusive")
	}
	if e.EventType != "" {
		if e.Kind != KindEvent {
			return fmt.Errorf("event_type is only allowed for kind=event, got %q", e.Kind)
		}
		if err := validateEventTypeState(e.EventType, e.State); err != nil {
			return err
		}
	}
	switch e.Kind {
	case KindEvent:
		if e.State == "" && e.EventType == EventTypeHeartbeat {
			return nil
		}
		if !isAgentState(e.State) {
			return fmt.Errorf("kind=event requires valid state (idle|working|blocked|done|error|offline), got %q", e.State)
		}
		return nil
	case KindArtifact:
		if e.State != "" && e.State != StatePendingReview {
			return fmt.Errorf("kind=artifact only allows empty state or %q, got %q", StatePendingReview, e.State)
		}
		return nil
	case KindRequest, KindResponse:
		if e.Kind == KindRequest && e.State != "" {
			return fmt.Errorf("kind=request does not allow state %q", e.State)
		}
		if e.Kind == KindResponse && e.State != "" && e.State != StateRejected {
			return fmt.Errorf("kind=response only allows empty state or %q, got %q", StateRejected, e.State)
		}
		return nil
	default:
		return fmt.Errorf("invalid kind %q (must be request|response|event|artifact)", e.Kind)
	}
}

func (e *Envelope) validateReviewRules() error {
	if err := validateOptionalToken("draft_id", e.DraftID); err != nil {
		return err
	}
	if err := validateOptionalToken("rejected_by", e.RejectedBy); err != nil {
		return err
	}
	if e.State == StatePendingReview && !e.IsCrossTeam() {
		return fmt.Errorf("state=%q requires a cross-team to_team target", StatePendingReview)
	}
	return nil
}

func isAgentState(s string) bool {
	switch s {
	case StateIdle, StateWorking, StateBlocked, StateDone, StateError, StateOffline:
		return true
	default:
		return false
	}
}

func validateRefURI(raw string) error {
	if raw == "" {
		return errors.New("uri is required")
	}
	if strings.IndexFunc(raw, isSpaceOrControl) >= 0 {
		return fmt.Errorf("invalid uri %q (must not contain whitespace or control characters)", raw)
	}
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid uri %q: %w", raw, err)
	}
	switch strings.ToLower(u.Scheme) {
	case "file":
		return nil
	case "http", "https", "s3", "gs":
		if u.Hostname() == "" {
			return fmt.Errorf("invalid uri %q (host is required)", raw)
		}
		return nil
	default:
		return fmt.Errorf("invalid uri scheme %q (allowed: http, https, file, s3, gs)", u.Scheme)
	}
}

func isSpaceOrControl(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }

// maxThreadIDLen caps trace_id and corr_id. They stay free-form (not tokenRe) so existing
// IDs remain valid, but never carry whitespace or control characters.
const maxThreadIDLen = 128

func validateThreadID(field, val string) error {
	if len(val) > maxThreadIDLen {
		return fmt.Errorf("%s exceeds %d bytes", field, maxThreadIDLen)
	}
	if strings.IndexFunc(val, isSpaceOrControl) >= 0 {
		return fmt.Errorf("%s must not contain whitespace or control characters", field)
	}
	return nil
}

// isHiddenTextRune reports characters that hide or reorder text in a terminal or UI: C0
// controls other than tab, newline and carriage return, DEL, the C1 controls, and the bidi
// marks, embeddings, overrides and isolates.
func isHiddenTextRune(r rune) bool {
	switch {
	case r == '\t' || r == '\n' || r == '\r':
		return false
	case r < 0x20, r >= 0x7F && r <= 0x9F:
		return true
	case r == 0x061C, r == 0x200E, r == 0x200F:
		return true
	case r >= 0x202A && r <= 0x202E, r >= 0x2066 && r <= 0x2069:
		return true
	}
	return false
}

func (e *Envelope) validateText() error {
	// Slice, not map: with both IDs invalid the error must always name trace_id first.
	for _, id := range []struct{ field, val string }{{"trace_id", e.TraceID}, {"corr_id", e.CorrID}} {
		if err := validateThreadID(id.field, id.val); err != nil {
			return err
		}
	}
	if strings.IndexFunc(e.Summary, isHiddenTextRune) >= 0 {
		return errors.New("summary must not contain NUL, ESC, other control or bidi characters")
	}
	return nil
}

func (e *Envelope) validateRefsAndTS() error {
	for i, ref := range e.Refs {
		if err := validateRefURI(ref.URI); err != nil {
			return fmt.Errorf("refs[%d].uri: %w", i, err)
		}
	}
	if e.TS != "" {
		if _, err := time.Parse(time.RFC3339Nano, e.TS); err != nil {
			return fmt.Errorf("invalid ts %q (must be RFC3339)", e.TS)
		}
	}
	return nil
}

// Subject computes the NATS subject using the 5-level priority rules.
func (e *Envelope) Subject() (string, error) {
	if err := e.Validate(); err != nil {
		return "", err
	}

	topic := e.Kind
	if e.ArtifactType != "" {
		topic = e.ArtifactType
	}

	// 1. State event (always sender's ws)
	if e.Kind == KindEvent {
		return fmt.Sprintf("agents.%s.evt.%s.%s", e.WS, e.From, e.State), nil
	}

	// 2. L2 outbound review draft (stays in sender's ws, not delivered to to_team yet)
	if e.Kind == KindArtifact && e.State == StatePendingReview {
		return fmt.Sprintf("agents.%s.review.%s.%s", e.WS, e.From, topic), nil
	}

	// 3. Delivery modes; validation guarantees exactly one applies.
	switch e.Delivery {
	case DeliveryQueue:
		return fmt.Sprintf("agents.inbox.%s.%s", e.ToTeam, topic), nil
	case DeliveryBroadcast:
		return fmt.Sprintf("agents.bcast.%s.%s", e.ToTeam, topic), nil
	default:
		return fmt.Sprintf("agents.direct.%s.%s.%s.%s", e.ToTeam, e.ToWS, e.To, topic), nil
	}
}
