package api

import (
	"bytes"
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

type apiContractSuite struct {
	Error          ErrorResponse          `json:"error"`
	Publish        PublishResponse        `json:"publish"`
	WhoAmI         WhoAmIResponse         `json:"whoami"`
	Health         HealthResponse         `json:"health"`
	Presence       PresenceResponse       `json:"presence"`
	Reviews        ReviewsResponse        `json:"reviews"`
	RejectReq      RejectReviewRequest    `json:"reject_req"`
	ReviewApprove  ReviewDecisionResponse `json:"review_approve"`
	ReviewReject   ReviewDecisionResponse `json:"review_reject"`
	StreamReset    StreamResetEvent       `json:"stream_reset"`
	SSEEnvelope    SSEEnvelope            `json:"sse_envelope"`
	History        HistoryResponse        `json:"history"`
}

func TestAPIContractRoundTrip(t *testing.T) {
	rawBytes, err := os.ReadFile("testdata/api_contract.json")
	if err != nil {
		t.Fatalf("read api_contract.json: %v", err)
	}
	var suite apiContractSuite
	dec := json.NewDecoder(bytes.NewReader(rawBytes))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&suite); err != nil {
		t.Fatalf("strict decode api_contract.json: %v", err)
	}

	var wantGeneric, gotGeneric map[string]any
	if err := json.Unmarshal(rawBytes, &wantGeneric); err != nil {
		t.Fatalf("unmarshal want generic: %v", err)
	}
	reencoded, err := json.Marshal(suite)
	if err != nil {
		t.Fatalf("marshal suite: %v", err)
	}
	if err := json.Unmarshal(reencoded, &gotGeneric); err != nil {
		t.Fatalf("unmarshal got generic: %v", err)
	}
	if !reflect.DeepEqual(gotGeneric, wantGeneric) {
		t.Fatalf("round-trip mismatch:\n got=%v\nwant=%v", gotGeneric, wantGeneric)
	}

	if suite.SSEEnvelope.ReceivedAt == "" {
		t.Fatalf("expected non-empty received_at on sse_envelope fixture")
	}
}
