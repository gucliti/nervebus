package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/gucliti/nervebus/internal/bus"
)

// idConflictError means an envelope or draft id already belongs to another owner (or a
// terminal draft). Handlers map it to 409; it is never reported as a 202 duplicate.
type idConflictError struct {
	id     string
	reason string
}

func (e *idConflictError) Error() string { return fmt.Sprintf("id %s conflict: %s", e.id, e.reason) }

// corruptRecordError marks an unreadable draft.<id>/dec.<id> KV record.
type corruptRecordError struct {
	id  string
	err error
}

func (e *corruptRecordError) Error() string {
	return fmt.Sprintf("corrupt review record %s: %v", e.id, e.err)
}
func (e *corruptRecordError) Unwrap() error { return e.err }

// sameOwner reports whether a and b were published by the same (team, ws, from).
func sameOwner(a, b *bus.Envelope) bool {
	return a.Team == b.Team && a.WS == b.WS && a.From == b.From
}

// checkDuplicateOwner runs after a JetStream duplicate ack: the original message at seq must
// have the same owner as env, otherwise another principal is squatting on the Msg-Id.
// An unreadable original (evicted, no stream) cannot be compared and stays a plain duplicate.
func (s *Server) checkDuplicateOwner(ctx context.Context, env *bus.Envelope, seq uint64) error {
	if s.stream == nil {
		return nil
	}
	raw, err := s.stream.GetMsg(ctx, seq)
	if err != nil {
		return nil
	}
	var orig bus.Envelope
	if json.Unmarshal(raw.Data, &orig) != nil {
		return nil
	}
	if !sameOwner(&orig, env) {
		return &idConflictError{id: env.ID, reason: "id already used by another sender"}
	}
	if env.State == bus.StatePendingReview && orig.State != bus.StatePendingReview {
		return &idConflictError{id: env.ID, reason: "id already used by a non-draft message"}
	}
	return nil
}

// writeReviewLoadError reports a failed draft load: one clear 500 for corrupt records
// (naming the draft id), 503 for transient KV errors.
func writeReviewLoadError(w http.ResponseWriter, draftID string, err error) {
	var ce *corruptRecordError
	if errors.As(err, &ce) {
		writeJSONError(w, http.StatusInternalServerError, fmt.Sprintf("review record %s is corrupt", draftID))
		return
	}
	writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("load draft failed: %v", err))
}
