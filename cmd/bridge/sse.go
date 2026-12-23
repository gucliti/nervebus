package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"strconv"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	defaultLastN    uint64 = 200
	maxLastN        uint64 = 2000
	heartbeatPeriod        = 15 * time.Second
)

func detectStreamGap(state jetstream.StreamState, hasSinceSeq bool, sinceSeq uint64) *api.StreamResetEvent {
	if !hasSinceSeq || state.Msgs == 0 {
		return nil
	}
	if sinceSeq > state.LastSeq {
		return &api.StreamResetEvent{
			Reason:         "reset",
			RequestedSince: sinceSeq,
			FirstSeq:       state.FirstSeq,
			LastSeq:        state.LastSeq,
		}
	}
	if state.FirstSeq > 0 && sinceSeq < state.FirstSeq-1 {
		return &api.StreamResetEvent{
			Reason:         "evicted",
			RequestedSince: sinceSeq,
			FirstSeq:       state.FirstSeq,
			LastSeq:        state.LastSeq,
		}
	}
	return nil
}

// computeStartPolicy computes an overflow-safe, empty-stream-safe, and reset-safe
// JetStream deliver policy (ADR-0003).
func computeStartPolicy(state jetstream.StreamState, hasSinceSeq bool, sinceSeq uint64, lastN uint64) (jetstream.DeliverPolicy, uint64) {
	if lastN == 0 {
		lastN = defaultLastN
	}
	if lastN > maxLastN {
		lastN = maxLastN
	}

	if state.Msgs == 0 {
		return jetstream.DeliverAllPolicy, 0
	}

	if hasSinceSeq && sinceSeq <= state.LastSeq {
		startSeq := sinceSeq + 1
		if startSeq < state.FirstSeq {
			startSeq = state.FirstSeq
		}
		return jetstream.DeliverByStartSequencePolicy, startSeq
	}

	// Either last_n mode OR sinceSeq > state.LastSeq (stream was wiped/recreated).
	var startSeq uint64
	if state.LastSeq >= lastN {
		startSeq = state.LastSeq - lastN + 1
	} else {
		startSeq = state.FirstSeq
	}
	if startSeq < state.FirstSeq {
		startSeq = state.FirstSeq
	}
	return jetstream.DeliverByStartSequencePolicy, startSeq
}

func parseStreamCursor(r *http.Request) (hasSinceSeq bool, sinceSeq uint64, lastN uint64, err error) {
	lastN = defaultLastN

	if raw := r.Header.Get("Last-Event-ID"); raw != "" {
		v, perr := strconv.ParseUint(raw, 10, 64)
		if perr != nil {
			return false, 0, lastN, fmt.Errorf("invalid Last-Event-ID %q", raw)
		}
		return true, v, lastN, nil
	}

	q := r.URL.Query()
	if q.Has("since_seq") {
		raw := q.Get("since_seq")
		v, perr := strconv.ParseUint(raw, 10, 64)
		if perr != nil {
			return false, 0, lastN, fmt.Errorf("invalid since_seq %q", raw)
		}
		return true, v, lastN, nil
	}

	if q.Has("last_n") {
		raw := q.Get("last_n")
		v, perr := strconv.ParseUint(raw, 10, 64)
		if perr != nil || v == 0 {
			return false, 0, lastN, fmt.Errorf("invalid last_n %q", raw)
		}
		if v > maxLastN {
			v = maxLastN
		}
		lastN = v
	}

	return false, 0, lastN, nil
}

func (s *Server) openStreamIterator(ctx context.Context, hasSinceSeq bool, sinceSeq, lastN uint64) (jetstream.MessagesContext, *api.StreamResetEvent, error) {
	info, err := s.stream.Info(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("jetstream unavailable")
	}

	gap := detectStreamGap(info.State, hasSinceSeq, sinceSeq)
	policy, startSeq := computeStartPolicy(info.State, hasSinceSeq, sinceSeq, lastN)
	cons, err := s.stream.OrderedConsumer(ctx, jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{bus.StreamSubject},
		DeliverPolicy:  policy,
		OptStartSeq:    startSeq,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("ordered consumer error: %v", err)
	}

	iter, err := cons.Messages()
	if err != nil {
		return nil, nil, fmt.Errorf("consumer messages error: %v", err)
	}
	return iter, gap, nil
}

type pulledMsg struct {
	msg jetstream.Msg
	err error
}

func startStreamReader(ctx context.Context, iter jetstream.MessagesContext) <-chan pulledMsg {
	ch := make(chan pulledMsg, 1)
	go func() {
		defer close(ch)
		for {
			msg, err := iter.Next()
			select {
			case ch <- pulledMsg{msg: msg, err: err}:
				if err != nil {
					return
				}
			case <-ctx.Done():
				return
			}
		}
	}()
	return ch
}

func resetIdleTimer(timer *time.Timer) {
	if !timer.Stop() {
		select {
		case <-timer.C:
		default:
		}
	}
	timer.Reset(heartbeatPeriod)
}

func writeSSEResetFrame(w http.ResponseWriter, flusher http.Flusher, gap *api.StreamResetEvent) error {
	if gap == nil {
		return nil
	}
	raw, err := json.Marshal(gap)
	if err != nil {
		return nil
	}
	// Omit SSE id: line and JSON id field so legacy parsers ignore reset frames without corrupting cursors.
	if _, err := fmt.Fprintf(w, "event: reset\ndata: %s\n\n", raw); err != nil {
		return err
	}
	flusher.Flush()
	return nil
}

func writeSSEFrame(w http.ResponseWriter, flusher http.Flusher, msg jetstream.Msg, teamFilter map[string]bool) (written bool, err error) {
	seq, payload, ok := sanitizeSSEEnvelope(msg, teamFilter)
	if !ok {
		return false, nil
	}
	if _, err := fmt.Fprintf(w, "id: %d\nevent: msg\ndata: %s\n\n", seq, payload); err != nil {
		return false, err
	}
	flusher.Flush()
	return true, nil
}

func pumpSSEStream(ctx context.Context, w http.ResponseWriter, flusher http.Flusher, msgCh <-chan pulledMsg, teamFilter map[string]bool) {
	timer := time.NewTimer(heartbeatPeriod)
	defer timer.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if _, err := w.Write([]byte(": ping\n\n")); err != nil {
				return
			}
			flusher.Flush()
			timer.Reset(heartbeatPeriod)
		case item, open := <-msgCh:
			if !open || item.err != nil {
				return
			}
			written, err := writeSSEFrame(w, flusher, item.msg, teamFilter)
			if err != nil {
				return
			}
			if written {
				resetIdleTimer(timer)
			}
		}
	}
}

func (s *Server) handleStream(w http.ResponseWriter, r *http.Request, principal *Principal) {
	teamFilter := s.auth.StreamTeamFilterSet(principal)

	hasSinceSeq, sinceSeq, lastN, err := parseStreamCursor(r)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeJSONError(w, http.StatusInternalServerError, "streaming unsupported")
		return
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	go func() {
		select {
		case <-s.shutdownCtx.Done():
			cancel()
		case <-ctx.Done():
		}
	}()

	iter, gap, err := s.openStreamIterator(ctx, hasSinceSeq, sinceSeq, lastN)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, err.Error())
		return
	}
	defer iter.Stop()
	defer s.metrics.trackSSE()()

	rc := http.NewResponseController(w)
	_ = rc.SetWriteDeadline(time.Time{})

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	if _, err := w.Write([]byte(": connected\n\n")); err != nil {
		return
	}
	flusher.Flush()
	if err := writeSSEResetFrame(w, flusher, gap); err != nil {
		return
	}

	pumpSSEStream(ctx, w, flusher, startStreamReader(ctx, iter), teamFilter)
}

func sanitizeEnvelope(msg jetstream.Msg, teamFilter map[string]bool) (seq uint64, env bus.Envelope, receivedAt time.Time, ok bool) {
	meta, err := msg.Metadata()
	if err != nil {
		log.Printf("sse: skip msg without metadata: %v", err)
		return 0, env, time.Time{}, false
	}
	seq = meta.Sequence.Stream

	if err := json.Unmarshal(msg.Data(), &env); err != nil {
		log.Printf("sse: skip malformed json seq=%d subject=%s err=%v", seq, msg.Subject(), err)
		return 0, env, time.Time{}, false
	}

	receivedAt = meta.Timestamp
	if receivedAt.IsZero() {
		receivedAt = time.Now().UTC()
	} else {
		receivedAt = receivedAt.UTC()
	}
	if env.ID == "" {
		env.ID = fmt.Sprintf("seq_%d", seq)
	}
	if env.TS == "" {
		env.TS = receivedAt.Format("2006-01-02T15:04:05.000Z")
	}
	if err := env.Validate(); err != nil {
		log.Printf("sse: skip invalid envelope seq=%d subject=%s err=%v", seq, msg.Subject(), err)
		return 0, env, time.Time{}, false
	}

	if !teamAllowed(teamFilter, env.Team) {
		// Scoped viewers only see their own team's events or delivered cross-team
		// messages addressed to one of their teams (never pending_review drafts).
		if !teamAllowed(teamFilter, env.ToTeam) || env.State == bus.StatePendingReview {
			return 0, env, time.Time{}, false
		}
	}
	return seq, env, receivedAt, true
}

// sanitizeStoredEnvelope re-serializes validated stored envelope fields without injecting received_at.
func sanitizeStoredEnvelope(msg jetstream.Msg, teamFilter map[string]bool) (uint64, []byte, bool) {
	seq, env, _, ok := sanitizeEnvelope(msg, teamFilter)
	if !ok {
		return 0, nil, false
	}
	out, err := json.Marshal(&env)
	if err != nil {
		return 0, nil, false
	}
	return seq, out, true
}

// sanitizeSSEEnvelope attaches the server-assigned received_at timestamp to SSE event frames.
func sanitizeSSEEnvelope(msg jetstream.Msg, teamFilter map[string]bool) (uint64, []byte, bool) {
	seq, env, receivedAt, ok := sanitizeEnvelope(msg, teamFilter)
	if !ok {
		return 0, nil, false
	}
	out, err := json.Marshal(api.SSEEnvelope{
		Envelope:   env,
		ReceivedAt: receivedAt.Format("2006-01-02T15:04:05.000Z"),
	})
	if err != nil {
		return 0, nil, false
	}
	return seq, out, true
}
