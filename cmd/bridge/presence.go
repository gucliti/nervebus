package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	defaultPresenceCacheTTL = 5 * time.Second
	presenceTTLSeconds      = int(bus.PresenceMaxAge / time.Second)
	presenceSnapshotTimeout = 3 * time.Second
)

func (p *presenceState) snapshotCache() *genCache[[]api.PresenceEntry] {
	p.cache.initOnce(defaultPresenceCacheTTL, func() time.Duration { return p.cacheTTL }, slices.Clone[[]api.PresenceEntry])
	return &p.cache
}

func isPresenceStreamMissing(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, jetstream.ErrStreamNotFound) ||
		errors.Is(err, jetstream.ErrNoStreamResponse) ||
		errors.Is(err, nats.ErrNoResponders) {
		return true
	}
	msg := strings.ToLower(err.Error())
	return strings.Contains(msg, "stream not found") ||
		strings.Contains(msg, "no response from stream") ||
		strings.Contains(msg, "no responders")
}

func (s *Server) registerPresenceReconnect(ctx context.Context) {
	s.registerReconnect(func() {
		if _, err := s.ensurePresenceStream(ctx); err != nil {
			log.Printf("bridge: reconnect ensure presence stream failed: %v", err)
		}
	})
}

func (s *Server) currentPresenceStream() jetstream.Stream {
	s.presence.mu.RLock()
	st := s.presence.stream
	s.presence.mu.RUnlock()
	return st
}

func (s *Server) ensurePresenceStream(ctx context.Context) (jetstream.Stream, error) {
	ensureCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	st, err := bus.EnsurePresenceStream(ensureCtx, s.js)
	if err != nil {
		return nil, err
	}
	s.presence.mu.Lock()
	s.presence.stream = st
	s.presence.mu.Unlock()
	// Every recovery path (reconnect, publish, purge, snapshot, healthz) funnels here.
	s.presence.snapshotCache().Invalidate()
	return st, nil
}

func (s *Server) checkPresenceHealth(ctx context.Context) (bool, string) {
	st := s.currentPresenceStream()
	if st == nil {
		return false, ""
	}
	if _, err := st.Info(ctx); err == nil {
		return true, "ok"
	} else if isPresenceStreamMissing(err) {
		if reSt, rerr := s.ensurePresenceStream(ctx); rerr == nil {
			if _, ierr := reSt.Info(ctx); ierr == nil {
				return true, "ok"
			} else {
				return true, ierr.Error()
			}
		} else {
			return true, rerr.Error()
		}
	} else {
		return true, err.Error()
	}
}

func (s *Server) purgeAgentPresence(ctx context.Context, ws, agent string) {
	st := s.currentPresenceStream()
	if st == nil {
		return
	}
	subj, err := bus.PresenceSubject(ws, agent)
	if err != nil {
		return
	}
	purgeCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
	defer cancel()
	if err := st.Purge(purgeCtx, jetstream.WithPurgeSubject(subj)); isPresenceStreamMissing(err) {
		_, _ = s.ensurePresenceStream(purgeCtx)
	}
	s.presence.snapshotCache().Invalidate()
}

func (s *Server) routeAndPublishEvent(ctx context.Context, env *bus.Envelope) (string, *jetstream.PubAck, error) {
	if env.Kind == bus.KindEvent && env.IsHeartbeat() && s.currentPresenceStream() != nil {
		subj, ack, err := bus.PublishPresence(ctx, s.js, env)
		if isPresenceStreamMissing(err) {
			if _, rerr := s.ensurePresenceStream(ctx); rerr == nil {
				subj, ack, err = bus.PublishPresence(ctx, s.js, env)
			}
		}
		if err != nil {
			return "", nil, err
		}
		// No cache invalidation: heartbeats are frequent and presenceCacheTTL << PresenceMaxAge.
		return subj, ack, nil
	}
	subj, ack, err := bus.PublishEnvelope(ctx, s.js, env)
	if err != nil {
		return "", nil, err
	}
	if env.Kind == bus.KindEvent && (env.EventType == bus.EventTypeLeave || env.State == bus.StateOffline) {
		s.purgeAgentPresence(ctx, env.WS, env.From)
	}
	logPresenceEvent(env, ack.Sequence, ack.Duplicate)
	if env.Kind == bus.KindArtifact && env.State == bus.StatePendingReview {
		if err := s.storeReviewDraft(ctx, env); err != nil {
			return "", nil, fmt.Errorf("persist review draft failed: %w", err)
		}
	}
	return subj, ack, nil
}

func (s *Server) scanPresenceEntries(ctx context.Context, st jetstream.Stream) ([]api.PresenceEntry, error) {
	scanCtx, cancel := context.WithTimeout(ctx, presenceSnapshotTimeout)
	defer cancel()
	defer s.metrics.trackOrdered()()
	cons, err := st.OrderedConsumer(scanCtx, jetstream.OrderedConsumerConfig{
		FilterSubjects: []string{bus.PresenceStreamSubject},
		DeliverPolicy:  jetstream.DeliverLastPerSubjectPolicy,
	})
	if err != nil {
		return nil, err
	}
	info, err := cons.Info(scanCtx)
	if err != nil {
		return nil, err
	}
	return collectPresenceEntries(cons, info.NumPending)
}

func (s *Server) readPresenceSnapshot(ctx context.Context) ([]api.PresenceEntry, error) {
	st := s.currentPresenceStream()
	if st == nil {
		return nil, fmt.Errorf("presence stream not configured")
	}
	cache := s.presence.snapshotCache()
	hit, gen, ok := cache.Get()
	if ok {
		return hit, nil
	}

	out, err := s.scanPresenceEntries(ctx, st)
	if isPresenceStreamMissing(err) {
		if reSt, rerr := s.ensurePresenceStream(ctx); rerr == nil {
			out, err = s.scanPresenceEntries(ctx, reSt)
		}
	}
	if err != nil {
		return nil, err
	}
	cache.StoreIfCurrent(gen, out)
	return out, nil
}

func decodeSnapshotMsg(msg jetstream.Msg) (env bus.Envelope, pending uint64, ok bool) {
	meta, merr := msg.Metadata()
	if merr == nil {
		pending = meta.NumPending
	}
	if err := json.Unmarshal(msg.Data(), &env); err != nil {
		return env, pending, false
	}
	if env.ID == "" && merr == nil {
		env.ID = fmt.Sprintf("seq_%d", meta.Sequence.Stream)
	}
	if env.TS == "" && merr == nil && !meta.Timestamp.IsZero() {
		env.TS = meta.Timestamp.UTC().Format("2006-01-02T15:04:05.000Z")
	}
	if err := env.Validate(); err != nil {
		return env, pending, false
	}
	return env, pending, true
}

func collectPresenceEntries(cons jetstream.Consumer, count uint64) ([]api.PresenceEntry, error) {
	out := make([]api.PresenceEntry, 0, count)
	if count == 0 {
		return out, nil
	}
	iter, err := cons.Messages()
	if err != nil {
		return nil, err
	}
	defer iter.Stop()

	for remaining := count; remaining > 0; remaining-- {
		msg, err := iter.Next(jetstream.NextMaxWait(2 * time.Second))
		if err != nil {
			return nil, fmt.Errorf("incomplete presence snapshot (%d remaining): %w", remaining, err)
		}
		env, pending, valid := decodeSnapshotMsg(msg)
		if valid {
			ts := env.TS
			// Prefer JetStream server receive timestamp so skewed client clocks cannot break TTL or leave guards.
			if meta, merr := msg.Metadata(); merr == nil && !meta.Timestamp.IsZero() {
				ts = meta.Timestamp.UTC().Format("2006-01-02T15:04:05.000Z")
			}
			team := env.Team
			if team == "" {
				team = env.WS
			}
			out = append(out, api.PresenceEntry{
				Team:    team,
				WS:      env.WS,
				Agent:   env.From,
				State:   env.State,
				Summary: env.Summary,
				TS:      ts,
			})
		}
		if pending == 0 {
			break
		}
	}
	return out, nil
}

func (s *Server) listPresenceFor(ctx context.Context, principal *Principal) ([]api.PresenceEntry, error) {
	entries, err := s.readPresenceSnapshot(ctx)
	if err != nil {
		return nil, err
	}
	teamFilter := s.auth.StreamTeamFilterSet(principal)
	if teamFilter == nil {
		return entries, nil
	}
	filtered := make([]api.PresenceEntry, 0, len(entries))
	for _, e := range entries {
		if teamAllowed(teamFilter, e.Team) && principal.allowsWorkspace(e.WS) {
			filtered = append(filtered, e)
		}
	}
	return filtered, nil
}

func (s *Server) handleGetPresence(w http.ResponseWriter, r *http.Request, principal *Principal) {
	agents, err := s.listPresenceFor(r.Context(), principal)
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("read presence failed: %v", err))
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, api.PresenceResponse{
		ServerTS:   time.Now().UTC().Format("2006-01-02T15:04:05.000Z"),
		TTLSeconds: presenceTTLSeconds,
		Agents:     agents,
	})
}
