package bus

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

const (
	PresenceStreamName    = "AGENTS_PRESENCE"
	PresenceStreamSubject = "presence.>"
	PresenceMaxAge        = 180 * time.Second
	PresenceMaxMsgs       = 10000
	PresenceMaxBytes      = 16 * 1024 * 1024 // 16 MiB
	PresenceDuplicates    = 1 * time.Minute
)

// PresenceStreamConfig returns the canonical ephemeral AGENTS_PRESENCE memory
// stream configuration (ADR-0014 S1.3b).
func PresenceStreamConfig() jetstream.StreamConfig {
	cfg := StreamConfig()
	cfg.Name = PresenceStreamName
	cfg.Subjects = []string{PresenceStreamSubject}
	cfg.Storage = jetstream.MemoryStorage
	cfg.MaxAge = PresenceMaxAge
	cfg.MaxMsgs = PresenceMaxMsgs
	cfg.MaxBytes = PresenceMaxBytes
	cfg.MaxMsgsPerSubject = 1
	cfg.Duplicates = PresenceDuplicates
	return cfg
}

// EnsurePresenceStream idempotently creates or updates the ephemeral AGENTS_PRESENCE memory stream.
func EnsurePresenceStream(ctx context.Context, js jetstream.JetStream) (jetstream.Stream, error) {
	return js.CreateOrUpdateStream(ctx, PresenceStreamConfig())
}

// PresenceSubject returns the dedicated presence stream subject for an agent heartbeat.
func PresenceSubject(ws, agent string) (string, error) {
	if !IsValidToken(ws) {
		return "", fmt.Errorf("invalid presence ws token %q", ws)
	}
	if !IsValidToken(agent) {
		return "", fmt.Errorf("invalid presence agent token %q", agent)
	}
	return "presence." + ws + "." + agent, nil
}

func publishWithSubject(ctx context.Context, js jetstream.JetStream, env *Envelope, resolve func() (string, error)) (string, *jetstream.PubAck, error) {
	env.FillDefaults(time.Now())
	subj, err := resolve()
	if err != nil {
		return "", nil, err
	}
	data, err := json.Marshal(env)
	if err != nil {
		return "", nil, fmt.Errorf("marshal envelope: %w", err)
	}
	if len(data) > MaxMsgSize {
		return "", nil, fmt.Errorf("envelope exceeds max size of %d bytes", MaxMsgSize)
	}
	ack, err := js.Publish(ctx, subj, data, jetstream.WithMsgID(env.ID))
	if err != nil {
		return "", nil, fmt.Errorf("jetstream publish: %w", err)
	}
	return subj, ack, nil
}

// PublishPresence publishes a heartbeat envelope to the ephemeral AGENTS_PRESENCE stream
// without touching Envelope.Subject() or AGENTS_STREAM retention.
func PublishPresence(ctx context.Context, js jetstream.JetStream, env *Envelope) (string, *jetstream.PubAck, error) {
	return publishWithSubject(ctx, js, env, func() (string, error) {
		if err := env.Validate(); err != nil {
			return "", err
		}
		return PresenceSubject(env.WS, env.From)
	})
}
