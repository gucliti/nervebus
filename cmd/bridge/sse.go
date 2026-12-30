package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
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
	heartbeatPeriod        = 30 * time.Second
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
// JetStream deliver policy. The shared SSE reader calls it without a cursor to start at
// the recent tail.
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
		v, perr := parseCursorUint("Last-Event-ID", raw)
		return perr == nil, v, lastN, perr
	}
	q := r.URL.Query()
	if q.Has("since_seq") && q.Has("last_n") {
		return false, 0, lastN, fmt.Errorf("use either since_seq or last_n, not both")
	}
	if q.Has("since_seq") {
		v, perr := parseCursorUint("since_seq", q.Get("since_seq"))
		return perr == nil, v, lastN, perr
	}
	if q.Has("last_n") {
		v, perr := parseCursorUint("last_n", q.Get("last_n"))
		if perr != nil || v == 0 {
			return false, 0, lastN, fmt.Errorf("invalid last_n %q", q.Get("last_n"))
		}
		lastN = min(v, maxLastN)
	}
	return false, 0, lastN, nil
}

// parseCursorUint parses one cursor input; the error names the input and quotes its value.
func parseCursorUint(name, raw string) (uint64, error) {
	v, err := strconv.ParseUint(raw, 10, 64)
	if err != nil {
		return 0, fmt.Errorf("invalid %s %q", name, raw)
	}
	return v, nil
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

func appendSSEEventFrame(buf *bytes.Buffer, ev *sseEvent, teamFilter, wsFilter map[string]bool) bool {
	if !envMatchesViewerScope(&ev.env, teamFilter, wsFilter) {
		return false
	}
	buf.Write(ev.frame)
	return true
}

func (s *Server) handleStream(w http.ResponseWriter, r *http.Request, principal *Principal) {
	teamFilter := s.auth.StreamTeamFilterSet(principal)
	wsFilter := s.auth.StreamWSFilterSet(principal)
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
	release, ok := s.acquireSSE(principal)
	if !ok {
		writeJSONError(w, http.StatusTooManyRequests, "too many concurrent streams for this principal")
		return
	}
	defer release()
	defer s.metrics.trackSSE()()

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	go func() {
		select {
		case <-s.shutdownCtx.Done():
			cancel()
		case <-ctx.Done():
		}
	}()

	shared, err := s.ensureSSEShared(ctx)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "stream reader unavailable")
		return
	}
	rc := http.NewResponseController(w)
	write := func(fn func() error) error { return sseWrite(rc, s.sse.writeTimeoutOrDefault(), fn) }
	replay, reset, client := shared.subscribe(hasSinceSeq, sinceSeq, lastN, cancel)
	defer shared.removeClient(client)
	defer s.trackAuthSession(principal, sessionSSE, func() { shared.dropClient(client) })()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no")
	w.WriteHeader(http.StatusOK)

	if err := write(func() error {
		if _, err := w.Write([]byte(": connected\n\n")); err != nil {
			return err
		}
		flusher.Flush()
		return writeSSEResetFrame(w, flusher, reset)
	}); err != nil {
		return
	}
	var frameBuf bytes.Buffer
	for _, ev := range replay {
		if ctx.Err() != nil {
			return
		}
		appendSSEEventFrame(&frameBuf, ev, teamFilter, wsFilter)
	}
	if frameBuf.Len() > 0 {
		if err := write(func() error { return writeFrames(w, flusher, &frameBuf) }); err != nil {
			return
		}
	}

	timer := time.NewTimer(heartbeatPeriod)
	defer timer.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-timer.C:
			if err := write(func() error {
				if _, err := w.Write([]byte(": ping\n\n")); err != nil {
					return err
				}
				flusher.Flush()
				return nil
			}); err != nil {
				return
			}
			timer.Reset(heartbeatPeriod)
		case d, open := <-client.ch:
			if !open {
				return
			}
			batch := takeSSEBatch(client.ch, d)
			for _, dd := range batch {
				shared.releaseBytes(client, dd.size)
			}
			if err := write(func() error { return writeSSEBatch(w, flusher, &frameBuf, batch, teamFilter, wsFilter) }); err != nil {
				return
			}
			// A data frame is itself proof of life: the ping only fills real silence.
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			timer.Reset(heartbeatPeriod)
		}
	}
}

// writeSSEBatch writes one batch of deliveries: event frames are coalesced into buf and a
// reset frame flushes what came before it, so order is kept.
func writeSSEBatch(w http.ResponseWriter, f http.Flusher, buf *bytes.Buffer, batch []sseDelivery, teamFilter, wsFilter map[string]bool) error {
	pending := false
	for _, dd := range batch {
		switch {
		case dd.reset != nil:
			if buf.Len() > 0 {
				if _, err := w.Write(buf.Bytes()); err != nil {
					return err
				}
				buf.Reset()
			}
			if err := writeSSEResetFrame(w, f, dd.reset); err != nil {
				return err
			}
		case dd.event != nil && appendSSEEventFrame(buf, dd.event, teamFilter, wsFilter):
			pending = true
		}
	}
	if !pending {
		return nil
	}
	return writeFrames(w, f, buf)
}

// sseWriteTimeout bounds one write plus flush to a client that stopped reading.
const defaultSSEWriteTimeout = 15 * time.Second

func (st *sseState) writeTimeoutOrDefault() time.Duration {
	if st.writeTimeout > 0 {
		return st.writeTimeout
	}
	return defaultSSEWriteTimeout
}

// sseWrite runs one write under a finite deadline and clears it afterwards, so a handler that
// returns normally never leaves an expired deadline for net/http's final chunk terminator.
// Only the stream handler touches the response writer; auth kicks just cancel its context.
func sseWrite(rc *http.ResponseController, timeout time.Duration, fn func() error) error {
	_ = rc.SetWriteDeadline(time.Now().Add(timeout))
	err := fn()
	_ = rc.SetWriteDeadline(time.Time{})
	return err
}

// writeFrames writes and flushes the buffered frames, then empties the buffer.
func writeFrames(w http.ResponseWriter, f http.Flusher, buf *bytes.Buffer) error {
	_, err := w.Write(buf.Bytes())
	buf.Reset()
	if err == nil {
		f.Flush()
	}
	return err
}

// sseBatchMax bounds how many queued deliveries one write batch coalesces.
const sseBatchMax = 32

// takeSSEBatch returns first plus whatever else is already queued on ch, up to sseBatchMax,
// without blocking.
func takeSSEBatch(ch <-chan sseDelivery, first sseDelivery) []sseDelivery {
	batch := []sseDelivery{first}
	for len(batch) < sseBatchMax {
		select {
		case nd, ok := <-ch:
			if !ok {
				return batch
			}
			batch = append(batch, nd)
		default:
			return batch
		}
	}
	return batch
}

func sanitizeEnvelopeParts(seq uint64, subject string, data []byte, ts time.Time, teamFilter map[string]bool) (env bus.Envelope, receivedAt time.Time, ok bool) {
	if err := json.Unmarshal(data, &env); err != nil {
		bridgeLog().Warn("sse.skip_malformed", "seq", seq, "subject", subject, errAttr(err))
		return env, time.Time{}, false
	}
	receivedAt = ts
	if receivedAt.IsZero() {
		receivedAt = time.Now().UTC()
	} else {
		receivedAt = receivedAt.UTC()
	}
	env = *sanitizeEnvelopeForEgress(&env)
	if env.ID == "" {
		env.ID = fmt.Sprintf("seq_%d", seq)
	}
	if env.TS == "" {
		env.TS = receivedAt.Format("2006-01-02T15:04:05.000Z")
	}
	if err := env.Validate(); err != nil {
		bridgeLog().Warn("sse.skip_invalid", "seq", seq, "subject", subject, errAttr(err))
		return env, time.Time{}, false
	}
	if !teamAllowed(teamFilter, env.Team) {
		if !teamAllowed(teamFilter, env.ToTeam) || env.State == bus.StatePendingReview {
			return env, time.Time{}, false
		}
	}
	return env, receivedAt, true
}

func sanitizeEnvelope(msg jetstream.Msg, teamFilter map[string]bool) (seq uint64, env bus.Envelope, receivedAt time.Time, ok bool) {
	meta, err := msg.Metadata()
	if err != nil {
		bridgeLog().Warn("sse.skip_no_metadata", errAttr(err))
		return 0, env, time.Time{}, false
	}
	env, receivedAt, ok = sanitizeEnvelopeParts(meta.Sequence.Stream, msg.Subject(), msg.Data(), meta.Timestamp, teamFilter)
	return meta.Sequence.Stream, env, receivedAt, ok
}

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

func envMatchesViewerScope(env *bus.Envelope, teamFilter, wsFilter map[string]bool) bool {
	if teamAllowed(teamFilter, env.Team) && wsAllowed(wsFilter, env.WS) {
		return true
	}
	if env.State == bus.StatePendingReview || env.ToTeam == "" || env.ToTeam == env.Team {
		return false
	}
	return teamAllowed(teamFilter, env.ToTeam) && (wsFilter == nil || env.ToWS == "" || wsAllowed(wsFilter, env.ToWS))
}

func sanitizeSSEEnvelopeScoped(msg jetstream.Msg, teamFilter, wsFilter map[string]bool) (uint64, []byte, bool) {
	seq, env, receivedAt, ok := sanitizeEnvelope(msg, teamFilter)
	if !ok || !envMatchesViewerScope(&env, teamFilter, wsFilter) {
		return 0, nil, false
	}
	out, err := json.Marshal(api.SSEEnvelope{Envelope: env, ReceivedAt: receivedAt.Format("2006-01-02T15:04:05.000Z")})
	if err != nil {
		return 0, nil, false
	}
	return seq, out, true
}

// sanitizeSSEEnvelope attaches the server-assigned received_at timestamp to SSE event frames.
func sanitizeSSEEnvelope(msg jetstream.Msg, teamFilter map[string]bool) (uint64, []byte, bool) {
	return sanitizeSSEEnvelopeScoped(msg, teamFilter, nil)
}
