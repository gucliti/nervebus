package bus

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	StreamName       = "AGENTS_STREAM"
	StreamSubject    = "agents.>"
	MaxAge           = 24 * time.Hour
	MaxMsgs          = 1_000_000
	MaxBytes         = 1024 * 1024 * 1024 // 1 GiB
	MaxMsgSize       = 64 * 1024          // 64 KiB
	MaxConsumers     = 256                // Includes durable inbox + ephemeral SSE/review consumers
	DuplicatesWindow = 5 * time.Minute

	ReviewBucketName = "MSGBUS_REVIEWS"
	ReviewMaxBytes   = 16 * 1024 * 1024 // 16 MiB
	ReviewMaxAge     = 7 * 24 * time.Hour
)

// StreamConfig returns the canonical AGENTS_STREAM JetStream configuration.
func StreamConfig() jetstream.StreamConfig {
	return jetstream.StreamConfig{
		Name:         StreamName,
		Subjects:     []string{StreamSubject},
		Retention:    jetstream.LimitsPolicy,
		Storage:      jetstream.FileStorage,
		MaxAge:       MaxAge,
		MaxMsgs:      MaxMsgs,
		MaxBytes:     MaxBytes,
		MaxMsgSize:   MaxMsgSize,
		MaxConsumers: MaxConsumers,
		Duplicates:   DuplicatesWindow,
	}
}

// RedactURL masks all userinfo (including username-only NATS tokens) and
// strips query parameters from URLs before logging.
func RedactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "<invalid-url>"
	}
	changed := false
	if u.User != nil {
		u.User = url.User("REDACTED")
		changed = true
	}
	if u.RawQuery != "" {
		u.RawQuery = "REDACTED"
		changed = true
	}
	if !changed {
		return raw
	}
	return u.String()
}

// ConnectAndEnsureStream connects to NATS with retry/backoff and idempotently
// creates or updates AGENTS_STREAM.
func ConnectAndEnsureStream(ctx context.Context, natsURL, clientName string) (*nats.Conn, jetstream.JetStream, jetstream.Stream, error) {
	var (
		nc      *nats.Conn
		err     error
		backoff = 200 * time.Millisecond
	)

	for {
		nc, err = nats.Connect(
			natsURL,
			nats.Name(clientName),
			nats.MaxReconnects(-1),
			nats.ReconnectWait(1*time.Second),
		)
		if err == nil {
			break
		}
		select {
		case <-ctx.Done():
			return nil, nil, nil, fmt.Errorf("nats connect cancelled: %w (last err: %w)", ctx.Err(), err)
		case <-time.After(backoff):
			if backoff < 2*time.Second {
				backoff *= 2
			}
		}
	}

	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		return nil, nil, nil, fmt.Errorf("jetstream init: %w", err)
	}

	backoff = 200 * time.Millisecond
	for {
		stream, err := js.CreateOrUpdateStream(ctx, StreamConfig())
		if err == nil {
			return nc, js, stream, nil
		}
		select {
		case <-ctx.Done():
			nc.Close()
			return nil, nil, nil, fmt.Errorf("ensure stream cancelled: %w (last err: %w)", ctx.Err(), err)
		case <-time.After(backoff):
			if backoff < 2*time.Second {
				backoff *= 2
			}
		}
	}
}

// EnsureReviewKV idempotently creates or updates the JetStream Key-Value bucket
// used for durable L2 review drafts and atomic approve/reject CAS decisions.
func EnsureReviewKV(ctx context.Context, js jetstream.JetStream) (jetstream.KeyValue, error) {
	return js.CreateOrUpdateKeyValue(ctx, jetstream.KeyValueConfig{
		Bucket:      ReviewBucketName,
		Description: "Durable L2 review drafts and atomic operator decisions",
		Storage:     jetstream.FileStorage,
		History:     1,
		TTL:         ReviewMaxAge,
		MaxBytes:    ReviewMaxBytes,
	})
}

// PublishEnvelope validates, fills defaults, routes, and publishes an envelope
// to JetStream with Nats-Msg-Id for server-side deduplication.
func PublishEnvelope(ctx context.Context, js jetstream.JetStream, env *Envelope) (string, *jetstream.PubAck, error) {
	return publishWithSubject(ctx, js, env, env.Subject)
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
