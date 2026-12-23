package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net/http"
	"regexp"
	"strings"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	defaultMaxConsumersPerOwner = 16
	defaultConsumerInactiveTTL  = 24 * time.Hour
)

// Managed consumer names embed two max-64 token fields (e.g. inb_64_<team>_<suffix>),
// which can legitimately exceed the 64-char single-token limit.
var managedConsumerNameRe = regexp.MustCompile(`^(?:inb|agt)_[0-9]{1,2}_[a-zA-Z0-9_-]{1,64}_[a-zA-Z0-9_-]{1,64}$`)

func isValidManagedConsumerName(name string) bool {
	if !managedConsumerNameRe.MatchString(name) {
		return false
	}
	_, _, ok := parseConsumerOwner(name)
	return ok
}

func (s *Server) countOwnerConsumers(ctx context.Context, wantKind, wantOwner string) (int, error) {
	lister := s.stream.ListConsumers(ctx)
	count := 0
	for info := range lister.Info() {
		if info.Config.Durable == "" {
			continue
		}
		kind, owner, ok := parseConsumerOwner(info.Config.Durable)
		if ok && kind == wantKind && owner == wantOwner {
			count++
		}
	}
	if err := lister.Err(); err != nil {
		return 0, err
	}
	return count, nil
}

// ensureInboxConsumer uses a get-first fast path so steady-state pulls avoid
// metadata updates, applies deliver_new only at creation time, and enforces
// per-owner durable consumer quotas (ADR-0014 S1.1).
func (s *Server) ensureInboxConsumer(
	ctx context.Context,
	consumerName, filterSubject string,
	deliverNew bool,
) (jetstream.Consumer, int, string, error) {
	cons, err := s.stream.Consumer(ctx, consumerName)
	if err == nil {
		return cons, http.StatusOK, "", nil
	}
	if !errors.Is(err, jetstream.ErrConsumerNotFound) {
		return nil, http.StatusServiceUnavailable, "", fmt.Errorf("inbox consumer lookup error: %v", err)
	}

	// Serialize new-consumer quota checks + creation in-process (multi-replica remains
	// best-effort, bounded globally by stream MaxConsumers).
	s.inbox.createMu.Lock()
	defer s.inbox.createMu.Unlock()

	if existing, gerr := s.stream.Consumer(ctx, consumerName); gerr == nil {
		return existing, http.StatusOK, "", nil
	}
	if s.inbox.maxConsumersPerOwner > 0 {
		if kind, owner, ok := parseConsumerOwner(consumerName); ok {
			count, cerr := s.countOwnerConsumers(ctx, kind, owner)
			if cerr != nil {
				return nil, http.StatusServiceUnavailable, "", fmt.Errorf("consumer quota check error: %v", cerr)
			}
			if count >= s.inbox.maxConsumersPerOwner {
				return nil, http.StatusTooManyRequests, "", fmt.Errorf("consumer quota exceeded for %s %q (limit %d)", kind, owner, s.inbox.maxConsumersPerOwner)
			}
		}
	}

	// Non-breaking case-variant guard: team inbox subjects are case-sensitive
	// (agents.inbox.<team>.>). If a consumer already exists for a team that differs
	// only by case, the requested one would be a silent dead consumer — warn, do not
	// create a lowercased/normalized variant.
	warning := ""
	if kind, owner, ok := parseConsumerOwner(consumerName); ok && kind == "team" {
		if variant, found := s.findTeamCaseVariant(ctx, owner); found {
			warning = fmt.Sprintf("team case mismatch: requested team %q but an existing team inbox uses %q; inbox subjects are case-sensitive (agents.inbox.<team>.>) — use the exact team name", owner, variant)
		}
	}

	ackWait := inboxAckWait
	if s.inbox.ackWait > 0 {
		ackWait = s.inbox.ackWait
	}
	cfg := jetstream.ConsumerConfig{
		Durable:       consumerName,
		FilterSubject: filterSubject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       ackWait,
		MaxDeliver:    inboxMaxDeliver,
	}
	if s.inbox.consumerInactiveTTL > 0 {
		cfg.InactiveThreshold = s.inbox.consumerInactiveTTL
	}
	if deliverNew {
		cfg.DeliverPolicy = jetstream.DeliverNewPolicy
	}

	cons, err = s.stream.CreateConsumer(ctx, cfg)
	if err != nil {
		if errors.Is(err, jetstream.ErrConsumerNameAlreadyInUse) || strings.Contains(err.Error(), "already in use") {
			if existing, gerr := s.stream.Consumer(ctx, consumerName); gerr == nil {
				return existing, http.StatusOK, "", nil
			}
		}
		return nil, http.StatusServiceUnavailable, "", fmt.Errorf("inbox consumer create error: %v", err)
	}
	return cons, http.StatusOK, warning, nil
}

// findTeamCaseVariant reports the TEAM NAME (never the durable consumer name, which
// could belong to another team) of an existing team inbox consumer whose team differs
// from requestedTeam only by case. Team inbox filter subjects are of the form
// agents.inbox.<team>.>, so the team is read directly from the subject. Returns
// ok=false when no such variant exists.
func (s *Server) findTeamCaseVariant(ctx context.Context, requestedTeam string) (string, bool) {
	const prefix = "agents.inbox."
	lister := s.stream.ListConsumers(ctx)
	for info := range lister.Info() {
		cfg := info.Config
		if cfg.Durable == "" || !strings.HasPrefix(cfg.FilterSubject, prefix) {
			continue
		}
		team := strings.TrimSuffix(strings.TrimPrefix(cfg.FilterSubject, prefix), ".>")
		if team == requestedTeam {
			continue
		}
		if strings.EqualFold(team, requestedTeam) {
			return team, true
		}
	}
	_ = lister.Err()
	return "", false
}

func (s *Server) canViewConsumer(principal *Principal, kind, owner string) bool {
	if !s.auth.Enabled() {
		return true
	}
	if principal.Role == RoleOperator {
		// Operators may list everything unless allowed_teams / allowed_workspaces
		// narrow their scope; team consumers honour allowed_teams, agent
		// consumers honour allowed_workspaces.
		if kind == "team" {
			return teamAllowed(s.auth.StreamTeamFilterSet(principal), owner)
		}
		if kind == "ws" {
			return principal.operatorAllowsWorkspace(owner)
		}
		return true
	}
	if kind == "team" {
		return s.auth.AuthorizeInbox(principal, owner, "") == nil
	}
	return s.auth.AuthorizeInbox(principal, "", owner) == nil
}

func (s *Server) handleListConsumers(w http.ResponseWriter, r *http.Request, principal *Principal) {
	lister := s.stream.ListConsumers(r.Context())
	out := make([]api.ConsumerSummary, 0)
	for info := range lister.Info() {
		if info.Config.Durable == "" {
			continue
		}
		kind, owner, parsed := parseConsumerOwner(info.Config.Durable)
		if !parsed {
			if principal.Role != RoleOperator && s.auth.Enabled() {
				continue
			}
			kind = "other"
		} else if !s.canViewConsumer(principal, kind, owner) {
			continue
		}
		var inactive string
		if info.Config.InactiveThreshold > 0 {
			inactive = info.Config.InactiveThreshold.String()
		}
		out = append(out, api.ConsumerSummary{
			Name:              info.Config.Durable,
			Kind:              kind,
			Owner:             owner,
			FilterSubject:     info.Config.FilterSubject,
			NumPending:        info.NumPending,
			NumAckPending:     info.NumAckPending,
			NumRedelivered:    uint64(info.NumRedelivered),
			DeliverPolicy:     info.Config.DeliverPolicy.String(),
			InactiveThreshold: inactive,
		})
	}
	if err := lister.Err(); err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("list consumers error: %v", err))
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, api.ConsumersResponse{
		Consumers:          out,
		MaxPerOwner:        s.inbox.maxConsumersPerOwner,
		StreamMaxConsumers: bus.MaxConsumers,
	})
}

func (s *Server) handleDeleteConsumer(w http.ResponseWriter, r *http.Request, principal *Principal) {
	name := r.PathValue("name")
	if !isValidManagedConsumerName(name) {
		writeJSONError(w, http.StatusBadRequest, "invalid managed durable inbox consumer name (expected inb_*/agt_*)")
		return
	}
	// Operators restricted via allowed_teams / allowed_workspaces may only delete
	// consumers inside their scope (the owner is parsed from the managed name).
	if s.auth.Enabled() && principal.Role == RoleOperator {
		if kind, owner, ok := parseConsumerOwner(name); ok {
			if kind == "team" && !teamAllowed(s.auth.StreamTeamFilterSet(principal), owner) {
				writeJSONError(w, http.StatusForbidden, fmt.Sprintf("forbidden: operator allowed_teams does not include team %q", owner))
				return
			}
			if kind == "ws" && !principal.operatorAllowsWorkspace(owner) {
				writeJSONError(w, http.StatusForbidden, fmt.Sprintf("forbidden: operator allowed_workspaces does not include workspace %q", owner))
				return
			}
		}
	}
	if err := s.stream.DeleteConsumer(r.Context(), name); err != nil {
		if errors.Is(err, jetstream.ErrConsumerNotFound) {
			writeJSONError(w, http.StatusNotFound, "consumer not found")
			return
		}
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("delete consumer error: %v", err))
		return
	}
	log.Printf("bridge: consumer deleted name=%s by=%s", name, principal.Name)
	writeJSON(w, http.StatusOK, api.DeleteConsumerResponse{OK: true, Deleted: name})
}
