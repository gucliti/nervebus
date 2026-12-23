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
	AuthEnabled       bool     `json:"auth_enabled"`
	BridgeVersion     string   `json:"bridge_version,omitempty"`
	ProtocolVersion   int      `json:"protocol_version,omitempty"`
	Capabilities      []string `json:"capabilities,omitempty"`
	Role              string   `json:"role"`
	Name              string   `json:"name"`
	Team              string   `json:"team"`
	AllowedTeams      []string `json:"allowed_teams,omitempty"`
	AllowedWorkspaces []string `json:"allowed_workspaces"`
	DefaultWS         string   `json:"default_ws"`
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
	PresenceStream  string   `json:"presence_stream,omitempty"`
	ReviewKV        string   `json:"review_kv,omitempty"`
	Capabilities    []string `json:"capabilities,omitempty"`
}

// InboxItem represents a single pulled message from GET /api/inbox.
type InboxItem struct {
	Seq          uint64          `json:"seq"`
	Subject      string          `json:"subject"`
	NumDelivered uint64          `json:"num_delivered,omitempty"`
	AckToken     string          `json:"ack_token,omitempty"`
	Envelope     json.RawMessage `json:"envelope"`
}

// InboxResponse is returned by GET /api/inbox.
type InboxResponse struct {
	Consumer   string      `json:"consumer"`
	MaxDeliver int         `json:"max_deliver"`
	Warning    string      `json:"warning,omitempty"`
	Messages   []InboxItem `json:"messages"`
}

// InboxAckRequest is accepted by POST /api/inbox/ack.
type InboxAckRequest struct {
	AckToken string `json:"ack_token"`
	Action   string `json:"action,omitempty"`
}

// InboxAckResponse is returned by POST /api/inbox/ack.
type InboxAckResponse struct {
	OK       bool   `json:"ok"`
	Action   string `json:"action"`
	Consumer string `json:"consumer"`
}

// ConsumerSummary describes one managed durable consumer in GET /api/consumers.
type ConsumerSummary struct {
	Name              string `json:"name"`
	Kind              string `json:"kind"`
	Owner             string `json:"owner"`
	FilterSubject     string `json:"filter_subject"`
	NumPending        uint64 `json:"num_pending"`
	NumAckPending     int    `json:"num_ack_pending"`
	NumRedelivered    uint64 `json:"num_redelivered"`
	DeliverPolicy     string `json:"deliver_policy"`
	InactiveThreshold string `json:"inactive_threshold,omitempty"`
}

// ConsumersResponse is returned by GET /api/consumers.
type ConsumersResponse struct {
	Consumers          []ConsumerSummary `json:"consumers"`
	MaxPerOwner        int               `json:"max_per_owner"`
	StreamMaxConsumers int               `json:"stream_max_consumers"`
}

// DeleteConsumerResponse is returned by DELETE /api/consumers/{name}.
type DeleteConsumerResponse struct {
	OK      bool   `json:"ok"`
	Deleted string `json:"deleted"`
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
}

// StreamResetEvent is emitted as SSE `event: reset` when a cursor falls outside stream bounds.
type StreamResetEvent struct {
	Reason         string `json:"reason"`
	RequestedSince uint64 `json:"requested_since"`
	FirstSeq       uint64 `json:"first_seq"`
	LastSeq        uint64 `json:"last_seq"`
}
