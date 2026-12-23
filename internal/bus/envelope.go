package bus

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"time"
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

	CurrentSchemaVersion = 1
	ProtocolVersion      = 1 // Bridge HTTP API version (distinct from envelope schema_version)
	DefaultMaxHops       = 8
)

var tokenRe = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,64}$`)

// Ref points to an external artifact/resource (ADR-0007).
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
// request is relayed across multiple hops (ADR-0013).
type ReplyTo struct {
	Team   string `json:"team,omitempty"`
	WS     string `json:"ws,omitempty"`
	Agent  string `json:"agent,omitempty"`
	CorrID string `json:"corr_id,omitempty"`
}

// Envelope is the canonical message structure on AGENTS_STREAM (ADR-0002, ADR-0007, ADR-0008, ADR-0013).
type Envelope struct {
	ID            string          `json:"id,omitempty"`
	TS            string          `json:"ts,omitempty"`
	SchemaVersion int             `json:"schema_version,omitempty"`
	TraceID       string          `json:"trace_id,omitempty"`
	CorrID        string          `json:"corr_id,omitempty"`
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
	Hop           int             `json:"hop,omitempty"`
	MaxHops       int             `json:"max_hops,omitempty"`
	ExpiresAt     string          `json:"expires_at,omitempty"`
}

func IsValidToken(s string) bool {
	return tokenRe.MatchString(s)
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

// DestWS returns the target workspace (to_ws if set, else ws).
func (e *Envelope) DestWS() string {
	if e.ToWS != "" {
		return e.ToWS
	}
	return e.WS
}

// Validate checks envelope fields against ADR-0002 / ADR-0007 / ADR-0008 / ADR-0013 rules.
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
	if err := e.validateKindAndState(); err != nil {
		return err
	}
	if err := e.validateReviewRules(); err != nil {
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
	if val == ReservedInboxToken {
		return fmt.Errorf("%s cannot be reserved token %q", field, ReservedInboxToken)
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
	if e.SchemaVersion < 0 {
		return fmt.Errorf("invalid schema_version %d", e.SchemaVersion)
	}
	if e.Hop < 0 {
		return fmt.Errorf("invalid hop %d", e.Hop)
	}
	if e.MaxHops < 0 {
		return fmt.Errorf("invalid max_hops %d", e.MaxHops)
	}
	return nil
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
	return validateOptionalToken("reply_to.corr_id", e.ReplyTo.CorrID)
}

func (e *Envelope) validateTokens() error {
	if err := validateOptionalToken("id", e.ID); err != nil {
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
	case EventTypeJoin, EventTypeRejoin, EventTypeHeartbeat:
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

func (e *Envelope) validateKindAndState() error {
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
		if !e.IsCrossTeam() && e.To == "" {
			return fmt.Errorf("to is required for intra-team %s", e.Kind)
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

func (e *Envelope) validateRefsAndTS() error {
	for i, ref := range e.Refs {
		if ref.URI == "" {
			return fmt.Errorf("refs[%d].uri is required", i)
		}
	}
	if e.TS != "" {
		if _, err := time.Parse(time.RFC3339Nano, e.TS); err != nil {
			return fmt.Errorf("invalid ts %q (must be RFC3339)", e.TS)
		}
	}
	return nil
}

// Subject computes the NATS subject using the 5-level priority rules (ADR-0002).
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

	// 3. Cross-team inbox delivery (decoupled from target team's internal agents)
	if e.IsCrossTeam() {
		return fmt.Sprintf("agents.inbox.%s.%s", e.ToTeam, topic), nil
	}

	destWS := e.DestWS()

	// 4. Workspace broadcast
	if e.To == "" || e.To == "*" || e.To == "broadcast" {
		return fmt.Sprintf("agents.%s.ws.%s", destWS, e.Kind), nil
	}

	// 5. Intra-team P2P message
	return fmt.Sprintf("agents.%s.msg.%s.%s", destWS, e.From, e.To), nil
}
