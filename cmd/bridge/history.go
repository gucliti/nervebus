package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	historyWindowSize   = 50_000
	historyDefaultLimit = 200
	historyMaxLimit     = 500
	historyScanBudget   = 5_000
)

type historyQuery struct {
	hasSince  bool
	sinceSeq  uint64
	hasBefore bool
	beforeSeq uint64
	limit     int
	team      string
	ws        string
	kind      string
}

func parseHistoryQuery(r *http.Request) (historyQuery, error) {
	q := r.URL.Query()
	out := historyQuery{limit: historyDefaultLimit, team: q.Get("team"), ws: q.Get("ws"), kind: q.Get("kind")}
	if q.Has("since_seq") && q.Has("before_seq") {
		return out, fmt.Errorf("use since_seq or before_seq, not both")
	}
	if q.Has("since_seq") {
		v, err := strconv.ParseUint(q.Get("since_seq"), 10, 64)
		if err != nil {
			return out, fmt.Errorf("invalid since_seq %q", q.Get("since_seq"))
		}
		out.hasSince, out.sinceSeq = true, v
	}
	if q.Has("before_seq") {
		v, err := strconv.ParseUint(q.Get("before_seq"), 10, 64)
		if err != nil {
			return out, fmt.Errorf("invalid before_seq %q", q.Get("before_seq"))
		}
		out.hasBefore, out.beforeSeq = true, v
	}
	if q.Has("limit") {
		v, err := strconv.Atoi(q.Get("limit"))
		if err != nil || v <= 0 {
			return out, fmt.Errorf("invalid limit %q", q.Get("limit"))
		}
		if v > historyMaxLimit {
			v = historyMaxLimit
		}
		out.limit = v
	}
	if out.kind != "" {
		switch out.kind {
		case string(bus.KindRequest), string(bus.KindResponse), string(bus.KindEvent), string(bus.KindArtifact):
		default:
			return out, fmt.Errorf("invalid kind %q", out.kind)
		}
	}
	return out, nil
}

func historyWindow(state jetstream.StreamState) (first, last uint64) {
	if state.Msgs == 0 || state.LastSeq == 0 {
		return 0, 0
	}
	first, last = state.FirstSeq, state.LastSeq
	if last-first+1 > historyWindowSize {
		first = last - historyWindowSize + 1
	}
	if first < state.FirstSeq {
		first = state.FirstSeq
	}
	return first, last
}

func historyFiltersMatch(env *bus.Envelope, authTeam, authWS map[string]bool, q historyQuery) bool {
	if !envMatchesViewerScope(env, authTeam, authWS) {
		return false
	}
	if q.team != "" && env.Team != q.team && env.ToTeam != q.team {
		return false
	}
	if q.ws != "" && env.WS != q.ws && env.ToWS != q.ws {
		return false
	}
	if q.kind != "" && string(env.Kind) != q.kind {
		return false
	}
	return true
}

func historyRange(q historyQuery, wf, wl uint64) (start, end uint64, asc, truncated bool, empty bool) {
	if wf == 0 || wl == 0 {
		return 0, 0, true, false, true
	}
	if q.hasSince {
		asc = true
		start = q.sinceSeq + 1
		if start < wf {
			if q.sinceSeq < wf-1 {
				truncated = true
			}
			start = wf
		}
		if start > wl {
			return 0, 0, asc, truncated, true
		}
		return start, wl, asc, truncated, false
	}
	end = wl
	if q.hasBefore {
		if q.beforeSeq == 0 {
			return 0, 0, false, true, true
		}
		end = q.beforeSeq - 1
		if end > wl {
			end = wl
		}
		if end < wf || q.beforeSeq <= wf {
			return 0, 0, false, true, true
		}
	}
	if end > wl {
		end = wl
	}
	return wf, end, false, false, false
}

func historyEnvelope(seq uint64, env bus.Envelope, receivedAt time.Time) api.SSEEnvelope {
	return api.SSEEnvelope{Envelope: env, ReceivedAt: receivedAt.Format("2006-01-02T15:04:05.000Z"), Seq: seq}
}

func (s *Server) historyHot(events []*sseEvent, ringFirst, ringLast, wf, wl, start, end uint64, asc bool, limit int) ([]api.SSEEnvelope, bool, bool) {
	// The hot path is deliberately limited to unfiltered pages so has_more is exact.
	// A page needs at most limit matching records; for descending pages also ensure
	// the ring covers the lower bound of the page (or the window boundary).
	if ringLast != wl || ringFirst > end {
		return nil, false, false
	}
	if asc {
		if start < ringFirst {
			return nil, false, false
		}
	} else {
		lowest := wf
		if lim := nonNegU64(limit); end-wf+1 > lim {
			lowest = end - lim + 1
		}
		if lowest < ringFirst {
			return nil, false, false
		}
	}
	out := make([]api.SSEEnvelope, 0, limit)
	if asc {
		for _, ev := range events {
			if ev.seq < start || ev.seq > end {
				continue
			}
			if len(out) >= limit {
				return out, true, true
			}
			out = append(out, historyEnvelope(ev.seq, ev.env, ev.receivedAt))
		}
		return out, false, true
	}
	for i := len(events) - 1; i >= 0; i-- {
		ev := events[i]
		if ev.seq < start || ev.seq > end {
			continue
		}
		if len(out) >= limit {
			reverseHistory(out)
			return out, true, true
		}
		out = append(out, historyEnvelope(ev.seq, ev.env, ev.receivedAt))
	}
	reverseHistory(out)
	return out, false, true
}

func reverseHistory(out []api.SSEEnvelope) {
	for i, j := 0, len(out)-1; i < j; i, j = i+1, j-1 {
		out[i], out[j] = out[j], out[i]
	}
}

func (s *Server) historyCold(ctx context.Context, start, end uint64, asc bool, limit int, q historyQuery, authTeam, authWS map[string]bool) ([]api.SSEEnvelope, bool, error) {
	out := make([]api.SSEEnvelope, 0, limit)
	budget := historyScanBudget
	next := start
	if !asc {
		next = end
	}
	hasMore := false
scan:
	for budget > 0 {
		if asc && next > end {
			break
		}
		if !asc && (next < start || next > end) {
			break
		}
		budget--
		raw, err := s.stream.GetMsg(ctx, next)
		if err != nil {
			if errors.Is(err, jetstream.ErrMsgNotFound) {
				switch {
				case asc:
					next++
				case next == 0:
					break scan
				default:
					next--
				}
				continue
			}
			return nil, false, err
		}
		env, receivedAt, ok := sanitizeEnvelopeParts(raw.Sequence, raw.Subject, raw.Data, raw.Time, authTeam)
		if ok && historyFiltersMatch(&env, authTeam, authWS, q) {
			if len(out) < limit {
				out = append(out, historyEnvelope(raw.Sequence, env, receivedAt))
			} else {
				hasMore = true
				break scan
			}
		}
		switch {
		case asc:
			next++
		case next == 0:
			break scan
		default:
			next--
		}
		if budget == 0 {
			if (asc && next <= end) || (!asc && next >= start) {
				hasMore = true
			}
		}
	}
	if !asc {
		reverseHistory(out)
	}
	return out, hasMore, nil
}

func (s *Server) handleHistory(w http.ResponseWriter, r *http.Request, principal *Principal) {
	q, err := parseHistoryQuery(r)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), 10*time.Second)
	defer cancel()
	info, err := s.stream.Info(ctx)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, "jetstream unavailable")
		return
	}
	wf, wl := historyWindow(info.State)
	start, end, asc, truncated, empty := historyRange(q, wf, wl)
	resp := api.HistoryResponse{
		Events: make([]api.SSEEnvelope, 0), WindowFirstSeq: wf, WindowLastSeq: wl, Truncated: truncated,
	}
	if empty {
		w.Header().Set("Cache-Control", "no-store")
		writeJSON(w, http.StatusOK, resp)
		return
	}
	authTeam := s.auth.StreamTeamFilterSet(principal)
	authWS := s.auth.StreamWSFilterSet(principal)
	queryFiltered := q.team != "" || q.ws != "" || q.kind != ""
	authFiltered := authTeam != nil || authWS != nil
	if !queryFiltered && !authFiltered {
		if shared := s.sharedSSE(); shared != nil {
			if events, ringFirst, ringLast, ok := shared.historySnapshot(); ok {
				if hot, more, used := s.historyHot(events, ringFirst, ringLast, wf, wl, start, end, asc, q.limit); used {
					resp.Events, resp.HasMore = hot, more
					w.Header().Set("Cache-Control", "no-store")
					writeJSON(w, http.StatusOK, resp)
					return
				}
			}
		}
	}
	events, more, err := s.historyCold(ctx, start, end, asc, q.limit, q, authTeam, authWS)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("history read failed: %v", err))
		return
	}
	resp.Events, resp.HasMore = events, more
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, resp)
}
