package main

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gucliti/nervebus/internal/bus"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	defaultInboxMax  = 10
	maxInboxBatch    = 50
	maxInboxWait     = 30 * time.Second
	inboxAckWait     = 60 * time.Second
	inboxMaxDeliver  = 5
	ackSubjectPrefix = "$JS.ACK." + bus.StreamName + "."
)

// Length-prefixed consumer names guarantee unambiguous parsing even when
// team/ws tokens contain underscores or hyphens.
func teamInboxConsumerName(team, consumer string) string {
	return fmt.Sprintf("inb_%d_%s_%s", len(team), team, consumer)
}

func agentInboxConsumerName(ws, agent string) string {
	return fmt.Sprintf("agt_%d_%s_%s", len(ws), ws, agent)
}

func parseConsumerOwner(consumer string) (kind, owner string, ok bool) {
	var prefix string
	switch {
	case strings.HasPrefix(consumer, "inb_"):
		kind = "team"
		prefix = strings.TrimPrefix(consumer, "inb_")
	case strings.HasPrefix(consumer, "agt_"):
		kind = "ws"
		prefix = strings.TrimPrefix(consumer, "agt_")
	default:
		return "", "", false
	}

	idx := strings.IndexByte(prefix, '_')
	if idx <= 0 {
		return "", "", false
	}
	n, err := strconv.Atoi(prefix[:idx])
	if err != nil || n <= 0 {
		return "", "", false
	}
	rest := prefix[idx+1:]
	if len(rest) <= n+1 || rest[n] != '_' {
		return "", "", false
	}
	owner = rest[:n]
	if !bus.IsValidToken(owner) {
		return "", "", false
	}
	return kind, owner, true
}

func encodeAckToken(replySubject string) string {
	return base64.RawURLEncoding.EncodeToString([]byte(replySubject))
}

func decodeAndValidateAckSubject(token string) (replySubject, consumerName string, err error) {
	raw, err := base64.RawURLEncoding.DecodeString(token)
	if err != nil {
		return "", "", fmt.Errorf("invalid ack_token encoding")
	}
	subj := string(raw)
	if !strings.HasPrefix(subj, ackSubjectPrefix) {
		return "", "", fmt.Errorf("invalid ack_token prefix")
	}
	rest := strings.TrimPrefix(subj, ackSubjectPrefix)
	dot := strings.IndexByte(rest, '.')
	if dot <= 0 {
		return "", "", fmt.Errorf("malformed ack_token subject")
	}
	consumerName = rest[:dot]
	// Disallow whitespace or wildcard injection in NATS subject.
	if strings.ContainsAny(subj, " \t\r\n*>") {
		return "", "", fmt.Errorf("invalid characters in ack_token")
	}
	return subj, consumerName, nil
}

type inboxMessage struct {
	Seq          uint64          `json:"seq"`
	Subject      string          `json:"subject"`
	NumDelivered uint64          `json:"num_delivered,omitempty"`
	AckToken     string          `json:"ack_token,omitempty"`
	Envelope     json.RawMessage `json:"envelope"`
}

func (s *Server) effectiveInboxAckWait() time.Duration {
	if s.inboxAckWait > 0 {
		return s.inboxAckWait
	}
	return inboxAckWait
}

func parseWaitParam(raw string) (time.Duration, error) {
	if raw == "" {
		return 0, nil
	}
	if d, err := time.ParseDuration(raw); err == nil {
		if d < 0 {
			return 0, fmt.Errorf("wait must be >= 0")
		}
		if d > maxInboxWait {
			d = maxInboxWait
		}
		return d, nil
	}
	secs, err := strconv.Atoi(raw)
	if err != nil || secs < 0 {
		return 0, fmt.Errorf("invalid wait %q", raw)
	}
	d := time.Duration(secs) * time.Second
	if d > maxInboxWait {
		d = maxInboxWait
	}
	return d, nil
}

type inboxFetchOpts struct {
	maxMsgs int
	waitDur time.Duration
	autoAck bool
}

func (s *Server) resolveInboxTarget(r *http.Request, principal *Principal) (consumerName, filterSubject string, status int, err error) {
	q := r.URL.Query()
	team := q.Get("team")
	ws := q.Get("ws")
	agent := q.Get("agent")
	consumerSuffix := q.Get("consumer")
	if consumerSuffix == "" {
		consumerSuffix = "default"
	}

	switch {
	case team != "":
		if !bus.IsValidToken(team) || !bus.IsValidToken(consumerSuffix) {
			return "", "", http.StatusBadRequest, fmt.Errorf("invalid team or consumer token")
		}
		if err := s.auth.AuthorizeInbox(principal, team, ""); err != nil {
			return "", "", http.StatusForbidden, err
		}
		return teamInboxConsumerName(team, consumerSuffix), fmt.Sprintf("agents.inbox.%s.>", team), http.StatusOK, nil

	case ws != "" && agent != "":
		if !bus.IsValidToken(ws) || ws == bus.ReservedInboxToken || !bus.IsValidToken(agent) {
			return "", "", http.StatusBadRequest, fmt.Errorf("invalid ws or agent token")
		}
		if err := s.auth.AuthorizeInbox(principal, "", ws); err != nil {
			return "", "", http.StatusForbidden, err
		}
		return agentInboxConsumerName(ws, agent), fmt.Sprintf("agents.%s.msg.*.%s", ws, agent), http.StatusOK, nil

	default:
		return "", "", http.StatusBadRequest, fmt.Errorf("provide either ?team=<team> or ?ws=<ws>&agent=<agent>")
	}
}

func parseInboxFetchOpts(r *http.Request) (inboxFetchOpts, error) {
	q := r.URL.Query()
	opts := inboxFetchOpts{
		maxMsgs: defaultInboxMax,
		autoAck: q.Get("auto_ack") == "true" || q.Get("auto_ack") == "1",
	}
	if raw := q.Get("max"); raw != "" {
		v, err := strconv.Atoi(raw)
		if err != nil || v <= 0 {
			return opts, fmt.Errorf("invalid max")
		}
		if v > maxInboxBatch {
			v = maxInboxBatch
		}
		opts.maxMsgs = v
	}
	waitDur, err := parseWaitParam(q.Get("wait"))
	if err != nil {
		return opts, err
	}
	opts.waitDur = waitDur
	return opts, nil
}

func isNoMessagesErr(err error) bool {
	return err == nil || errors.Is(err, nats.ErrTimeout) || errors.Is(err, jetstream.ErrNoMessages)
}

func drainBatch(batch jetstream.MessageBatch, dst []jetstream.Msg) ([]jetstream.Msg, error) {
	if batch == nil {
		return dst, nil
	}
	for m := range batch.Messages() {
		dst = append(dst, m)
	}
	if err := batch.Error(); !isNoMessagesErr(err) {
		return dst, err
	}
	return dst, nil
}

func waitFirstInboxMsg(ctx context.Context, cons jetstream.Consumer, waitDur time.Duration) ([]jetstream.Msg, error) {
	waitCtx, cancel := context.WithTimeout(ctx, waitDur)
	defer cancel()

	first, err := cons.Fetch(1, jetstream.FetchContext(waitCtx))
	if err != nil && !isNoMessagesErr(err) && !errors.Is(err, context.DeadlineExceeded) {
		return nil, fmt.Errorf("inbox wait error: %w", err)
	}
	msgs, err := drainBatch(first, nil)
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	if err != nil && !errors.Is(err, context.DeadlineExceeded) {
		return nil, fmt.Errorf("inbox batch error: %w", err)
	}
	return msgs, nil
}

func fetchInboxMessages(ctx context.Context, cons jetstream.Consumer, opts inboxFetchOpts) ([]jetstream.Msg, error) {
	batch, err := cons.FetchNoWait(opts.maxMsgs)
	if !isNoMessagesErr(err) {
		return nil, fmt.Errorf("inbox fetch error: %w", err)
	}
	msgs, err := drainBatch(batch, nil)
	if err != nil {
		return nil, fmt.Errorf("inbox batch error: %w", err)
	}
	if len(msgs) > 0 || opts.waitDur == 0 {
		return msgs, nil
	}

	msgs, err = waitFirstInboxMsg(ctx, cons, opts.waitDur)
	if err != nil {
		return nil, err
	}
	if len(msgs) > 0 && opts.maxMsgs > 1 {
		if more, merr := cons.FetchNoWait(opts.maxMsgs - len(msgs)); merr == nil {
			msgs, _ = drainBatch(more, msgs)
		}
	}
	return msgs, nil
}

func encodeInboxMessages(rawMsgs []jetstream.Msg, autoAck bool) []inboxMessage {
	out := make([]inboxMessage, 0, len(rawMsgs))
	for _, m := range rawMsgs {
		seq, envBytes, valid := sanitizeForSSE(m, "")
		if !valid {
			_ = m.Term()
			continue
		}
		var numDelivered uint64
		if meta, err := m.Metadata(); err == nil {
			numDelivered = meta.NumDelivered
		}
		item := inboxMessage{
			Seq:          seq,
			Subject:      m.Subject(),
			NumDelivered: numDelivered,
			Envelope:     envBytes,
		}
		if autoAck {
			_ = m.Ack()
		} else {
			item.AckToken = encodeAckToken(m.Reply())
		}
		out = append(out, item)
	}
	return out
}

func (s *Server) handleInboxGet(w http.ResponseWriter, r *http.Request) {
	principal, ok := s.auth.Authenticate(r)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}

	consumerName, filterSubject, status, err := s.resolveInboxTarget(r, principal)
	if err != nil {
		writeJSONError(w, status, err.Error())
		return
	}

	opts, err := parseInboxFetchOpts(r)
	if err != nil {
		writeJSONError(w, http.StatusBadRequest, err.Error())
		return
	}

	cons, err := s.stream.CreateOrUpdateConsumer(r.Context(), jetstream.ConsumerConfig{
		Durable:       consumerName,
		FilterSubject: filterSubject,
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       s.effectiveInboxAckWait(),
		MaxDeliver:    inboxMaxDeliver,
	})
	if err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("inbox consumer error: %v", err))
		return
	}

	fetchCtx, cancelFetch := context.WithCancel(r.Context())
	defer cancelFetch()
	if s.shutdownCtx != nil {
		stopShutdown := context.AfterFunc(s.shutdownCtx, cancelFetch)
		defer stopShutdown()
	}

	rawMsgs, err := fetchInboxMessages(fetchCtx, cons, opts)
	if err != nil {
		if r.Context().Err() != nil {
			return
		}
		writeJSONError(w, http.StatusServiceUnavailable, err.Error())
		return
	}

	w.Header().Set("Cache-Control", "no-store")
	writeJSON(w, http.StatusOK, map[string]any{
		"consumer":    consumerName,
		"max_deliver": inboxMaxDeliver,
		"messages":    encodeInboxMessages(rawMsgs, opts.autoAck),
	})
}

type inboxAckRequest struct {
	AckToken string `json:"ack_token"`
	Action   string `json:"action,omitempty"` // "ack" (default) | "nak" | "in_progress"
}

func sendInboxAckAction(nc *nats.Conn, replySubj, action string) error {
	switch action {
	case "ack":
		_, err := nc.Request(replySubj, []byte("+ACK"), 5*time.Second)
		return err
	case "nak":
		return nc.Publish(replySubj, []byte("-NAK"))
	case "in_progress":
		return nc.Publish(replySubj, []byte("+WPI"))
	default:
		return fmt.Errorf("unsupported ack action %q", action)
	}
}

func (s *Server) authorizeAckToken(principal *Principal, token string) (replySubj, consumerName string, status int, err error) {
	replySubj, consumerName, err = decodeAndValidateAckSubject(token)
	if err != nil {
		return "", "", http.StatusBadRequest, err
	}
	kind, owner, valid := parseConsumerOwner(consumerName)
	if !valid {
		return "", "", http.StatusForbidden, fmt.Errorf("unrecognized inbox consumer")
	}
	if kind == "team" {
		err = s.auth.AuthorizeInbox(principal, owner, "")
	} else {
		err = s.auth.AuthorizeInbox(principal, "", owner)
	}
	if err != nil {
		return "", "", http.StatusForbidden, err
	}
	return replySubj, consumerName, http.StatusOK, nil
}

func (s *Server) handleInboxAck(w http.ResponseWriter, r *http.Request) {
	principal, ok := s.auth.Authenticate(r)
	if !ok {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	if !isJSONContentType(r) {
		writeJSONError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, 4096)
	var req inboxAckRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid json body")
		return
	}
	if req.AckToken == "" {
		writeJSONError(w, http.StatusBadRequest, "ack_token is required")
		return
	}
	if req.Action == "" {
		req.Action = "ack"
	}
	if req.Action != "ack" && req.Action != "nak" && req.Action != "in_progress" {
		writeJSONError(w, http.StatusBadRequest, "action must be ack, nak, or in_progress")
		return
	}

	replySubj, consumerName, status, err := s.authorizeAckToken(principal, req.AckToken)
	if err != nil {
		writeJSONError(w, status, err.Error())
		return
	}

	if err := sendInboxAckAction(s.nc, replySubj, req.Action); err != nil {
		writeJSONError(w, http.StatusServiceUnavailable, fmt.Sprintf("%s failed: %v", req.Action, err))
		return
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"ok":       true,
		"action":   req.Action,
		"consumer": consumerName,
	})
}
