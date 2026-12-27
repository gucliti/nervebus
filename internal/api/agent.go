package api

import "encoding/json"

// AgentFrame is one NDJSON frame on the hub's per-agent delivery stream. replay marks a
// checkpoint replay and reassigned marks a queue ownership reroute (the only order-exempt
// delivery); both fields are always present in the wire frame. NumDelivered is optional
// and lets the v2 runner apply the same retry budget as the legacy consumer path.
type AgentFrame struct {
	Seq          uint64          `json:"seq"`
	Kind         string          `json:"kind"`
	ID           string          `json:"id"`
	Sent         string          `json:"sent"`
	Replay       bool            `json:"replay"`
	Reassigned   bool            `json:"reassigned"`
	NumDelivered uint64          `json:"num_delivered,omitempty"`
	Envelope     json.RawMessage `json:"env"`
}

// AgentAckBatch is the JSON array body of POST /hub/ack. The response is the subset of
// IDs the hub accepted (already-applied or unknown IDs are omitted).
type AgentAckBatch []string
