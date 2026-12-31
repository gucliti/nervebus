// Package api defines the HTTP JSON wire DTOs shared between bus-bridge and Go clients.
package api

import (
	"encoding/json"

	"github.com/gucliti/nervebus/internal/bus"
)

// ErrorResponse is the standard JSON error payload returned by bridge endpoints.
type ErrorResponse struct {
	Error string `json:"error"`
}

// PublishResponse is returned by POST /api/events.
type PublishResponse struct {
	ID        string `json:"id"`
	Subject   string `json:"subject"`
	Seq       uint64 `json:"seq"`
	Duplicate bool   `json:"duplicate"`
}

// WhoAmIResponse describes the caller token identity returned by GET /api/whoami.
type WhoAmIResponse struct {
	AuthEnabled        bool     `json:"auth_enabled"`
	BridgeVersion      string   `json:"bridge_version,omitempty"`
	ProtocolVersion    int      `json:"protocol_version,omitempty"`
	Capabilities       []string `json:"capabilities,omitempty"`
	Role               string   `json:"role"`
	Name               string   `json:"name"`
	Team               string   `json:"team"`
	AllowedTeams       []string `json:"allowed_teams,omitempty"`
	AllowedWorkspaces  []string `json:"allowed_workspaces"`
	AllowedTargetTeams []string `json:"allowed_target_teams,omitempty"`
	DefaultWS          string   `json:"default_ws"`
	AuthSource         string   `json:"auth_source,omitempty"` // file | kv | none
}

// HealthResponse is returned by GET /healthz.
type HealthResponse struct {
	OK              bool     `json:"ok"`
	BridgeVersion   string   `json:"bridge_version,omitempty"`
	ProtocolVersion int      `json:"protocol_version,omitempty"`
	NATS            string   `json:"nats,omitempty"`
	Stream          string   `json:"stream,omitempty"`
	Msgs            *uint64  `json:"msgs,omitempty"`
	LastSeq         *uint64  `json:"last_seq,omitempty"`
	ReviewKV        string   `json:"review_kv,omitempty"`
	Capabilities    []string `json:"capabilities,omitempty"`
	AuthSource      string   `json:"auth_source,omitempty"` // file | kv | none
	// StreamEpoch is the JetStream stream creation time: it changes when AGENTS_STREAM
	// is deleted and recreated, even if last_seq later grows past an old cursor.
	StreamEpoch string `json:"stream_epoch,omitempty"`
}

// DeliveryItem represents a single delivered hub frame handed to the runner's dispatch path.
type DeliveryItem struct {
	Seq          uint64          `json:"seq"`
	Subject      string          `json:"subject"`
	NumDelivered uint64          `json:"num_delivered,omitempty"`
	AckToken     string          `json:"ack_token,omitempty"`
	Envelope     json.RawMessage `json:"envelope"`
}

// PresenceEntry describes one agent snapshot entry in GET /api/presence.
type PresenceEntry struct {
	Team    string `json:"team"`
	WS      string `json:"ws"`
	Agent   string `json:"agent"`
	State   string `json:"state"`
	Summary string `json:"summary,omitempty"`
	TS      string `json:"ts"`
}

// PresenceResponse is returned by GET /api/presence.
type PresenceResponse struct {
	ServerTS   string          `json:"server_ts"`
	TTLSeconds int             `json:"ttl_seconds"`
	Agents     []PresenceEntry `json:"agents"`
}

// ReviewItem describes one L2 outbound review draft and its decision state.
type ReviewItem struct {
	DraftID       string        `json:"draft_id"`
	Draft         bus.Envelope  `json:"draft"`
	Status        string        `json:"status"`
	DecisionEvent *bus.Envelope `json:"decision_event,omitempty"`
	WithdrawnBy   string        `json:"withdrawn_by,omitempty"`
	WithdrawnAt   string        `json:"withdrawn_at,omitempty"`
	// Expired is set by GET /api/reviews on a pending draft past its expires_at; approve is
	// refused (409) while reject and withdraw stay allowed.
	Expired bool `json:"expired,omitempty"`
}

// WithdrawReviewResponse is returned by DELETE /api/reviews/{draftId}.
type WithdrawReviewResponse struct {
	OK          bool   `json:"ok"`
	DraftID     string `json:"draft_id"`
	Status      string `json:"status"`
	WithdrawnBy string `json:"withdrawn_by"`
	WithdrawnAt string `json:"withdrawn_at"`
}

// ReviewsResponse is returned by GET /api/reviews.
type ReviewsResponse struct {
	Reviews []*ReviewItem `json:"reviews"`
}

// RejectReviewRequest is accepted by POST /api/reviews/{draftId}/reject.
type RejectReviewRequest struct {
	Feedback string `json:"feedback"`
}

// ReviewDecisionResponse is returned by POST /api/reviews/{draftId}/approve|reject.
type ReviewDecisionResponse struct {
	ID         string `json:"id"`
	DraftID    string `json:"draft_id"`
	Subject    string `json:"subject"`
	Seq        uint64 `json:"seq"`
	Duplicate  bool   `json:"duplicate"`
	ApprovedBy string `json:"approved_by,omitempty"`
	RejectedBy string `json:"rejected_by,omitempty"`
}

// SSEEnvelope is the envelope payload emitted on GET /api/stream with server receive time.
type SSEEnvelope struct {
	bus.Envelope
	ReceivedAt string `json:"received_at,omitempty"`
	// Seq is populated only by GET /api/history (SSE keeps the id line as the cursor).
	Seq uint64 `json:"seq,omitempty"`
}

// HistoryResponse is returned by GET /api/history. Events are ascending by seq.
type HistoryResponse struct {
	Events         []SSEEnvelope `json:"events"`
	WindowFirstSeq uint64        `json:"window_first_seq"`
	WindowLastSeq  uint64        `json:"window_last_seq"`
	HasMore        bool          `json:"has_more"`
	Truncated      bool          `json:"truncated"`
}

// StreamResetEvent is emitted as SSE `event: reset` when a cursor falls outside stream bounds.
type StreamResetEvent struct {
	Reason         string `json:"reason"`
	RequestedSince uint64 `json:"requested_since"`
	FirstSeq       uint64 `json:"first_seq"`
	LastSeq        uint64 `json:"last_seq"`
}

// AdminEntry describes one principal for the admin API. It never carries the token; ID is
// a stable non-secret handle derived from it.
type AdminEntry struct {
	ID                 string   `json:"id"`
	Role               string   `json:"role"`
	Name               string   `json:"name"`
	Team               string   `json:"team,omitempty"`
	AllowedTeams       []string `json:"allowed_teams,omitempty"`
	AllowedWorkspaces  []string `json:"allowed_workspaces,omitempty"`
	AllowedTargetTeams []string `json:"allowed_target_teams,omitempty"`
}

// AdminEntriesResponse is returned by GET /api/admin/entries.
type AdminEntriesResponse struct {
	AuthSource string       `json:"auth_source"`
	Entries    []AdminEntry `json:"entries"`
}

// AdminEntryRequest is the body of POST /api/admin/entries. The server generates the token.
type AdminEntryRequest struct {
	Role               string   `json:"role"`
	Name               string   `json:"name"`
	Team               string   `json:"team,omitempty"`
	AllowedTeams       []string `json:"allowed_teams,omitempty"`
	AllowedWorkspaces  []string `json:"allowed_workspaces,omitempty"`
	AllowedTargetTeams []string `json:"allowed_target_teams,omitempty"`
}

// AdminEntryCreated is returned once by POST /api/admin/entries and carries the only copy of the token.
type AdminEntryCreated struct {
	AdminEntry
	Token string `json:"token"`
}

// AdminEnrollment describes a pending invitation. It never carries the code or its hash.
type AdminEnrollment struct {
	ID                 string   `json:"id"`
	Role               string   `json:"role"`
	Name               string   `json:"name"`
	Team               string   `json:"team,omitempty"`
	AllowedTeams       []string `json:"allowed_teams,omitempty"`
	AllowedWorkspaces  []string `json:"allowed_workspaces,omitempty"`
	AllowedTargetTeams []string `json:"allowed_target_teams,omitempty"`
	CreatedBy          string   `json:"created_by"`
	ExpiresAt          string   `json:"expires_at"`
}

// AdminEnrollmentsResponse is returned by GET /api/admin/enrollments.
type AdminEnrollmentsResponse struct {
	Enrollments []AdminEnrollment `json:"enrollments"`
}

// AdminEnrollmentRequest is the body of POST /api/admin/enrollments.
type AdminEnrollmentRequest struct {
	Role               string   `json:"role"`
	Name               string   `json:"name"`
	Team               string   `json:"team,omitempty"`
	AllowedTeams       []string `json:"allowed_teams,omitempty"`
	AllowedWorkspaces  []string `json:"allowed_workspaces,omitempty"`
	AllowedTargetTeams []string `json:"allowed_target_teams,omitempty"`
	TTLSeconds         int      `json:"ttl_seconds,omitempty"`
}

// AdminEnrollmentCreated is returned once by POST /api/admin/enrollments and carries the only copy of the code.
type AdminEnrollmentCreated struct {
	AdminEnrollment
	Code string `json:"code"`
}

// EnrollResponse is returned once by POST /api/enroll with the new credential.
type EnrollResponse struct {
	Token              string   `json:"token"`
	Role               string   `json:"role"`
	Name               string   `json:"name"`
	Team               string   `json:"team,omitempty"`
	AllowedTeams       []string `json:"allowed_teams,omitempty"`
	AllowedWorkspaces  []string `json:"allowed_workspaces,omitempty"`
	AllowedTargetTeams []string `json:"allowed_target_teams,omitempty"`
	DefaultWS          string   `json:"default_ws,omitempty"`
}

// DeliveryOwner names the agent a queue message is assigned to.
type DeliveryOwner struct {
	Team  string `json:"team"`
	WS    string `json:"ws"`
	Agent string `json:"agent"`
}

// DeliveryLive is set only while the message sits in a connected agent's pending set.
type DeliveryLive struct {
	InFlight bool   `json:"in_flight"`
	Attempts uint64 `json:"attempts"`
}

// DeliveryResponse is returned by GET /api/delivery/{eventID}: a read-only snapshot of what
// the hub knows about one delivery. It carries no payload, summary, token or raw hub state.
type DeliveryResponse struct {
	ID         string         `json:"id"`
	Seq        uint64         `json:"seq"`
	Delivery   string         `json:"delivery"`  // queue | direct | broadcast
	AckModel   string         `json:"ack_model"` // hub_ack | none
	Status     string         `json:"status"`
	Basis      string         `json:"basis"` // published | ledger | checkpoint | live | none
	Owner      *DeliveryOwner `json:"owner"`
	Target     *DeliveryOwner `json:"target"`
	Redacted   bool           `json:"redacted"`
	Live       *DeliveryLive  `json:"live,omitempty"`
	ObservedAt string         `json:"observed_at"`
}
