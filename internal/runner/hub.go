package runner

import (
	"context"
	"fmt"
	"time"

	"github.com/gucliti/nervebus/internal/api"
)

const (
	hubAckFlushInterval = 100 * time.Millisecond
	hubAckBatchSize     = 64
)

// runHub keeps one persistent hub delivery stream open, rejoining and reopening with
// backoff after disconnects. The bridge hub is the only delivery source in this mode;
// no legacy inbox polling runs.
func (r *Runner) runHub(ctx context.Context) {
	backoff := time.Second
	for {
		if ctx.Err() != nil {
			return
		}
		if err := r.hubSession(ctx); err != nil && ctx.Err() == nil {
			r.LogJSON("hub_stream_error", map[string]any{"error": err.Error(), "backoff": backoff.String()})
		}
		if !SleepCtx(ctx, backoff) {
			return
		}
		backoff = min(backoff*2, r.cfg.MaxBackoff)
	}
}

func (r *Runner) hubSession(ctx context.Context) error {
	if err := r.client.HubJoin(ctx); err != nil {
		return fmt.Errorf("hub join: %w", err)
	}
	stream, err := r.client.OpenAgentStream(ctx)
	if err != nil {
		return fmt.Errorf("hub stream: %w", err)
	}
	defer func() { _ = stream.Close() }()
	r.LogJSON("hub_stream_open", map[string]any{"team": r.selfTeam(), "ws": r.selfWS(), "agent": r.selfAgent()})
	for {
		frame, err := stream.Next()
		if err != nil {
			return err
		}
		r.dispatchHubFrame(ctx, frame)
	}
}

func (r *Runner) dispatchHubFrame(ctx context.Context, frame api.AgentFrame) {
	n := frame.NumDelivered
	if n == 0 {
		n = 1
	}
	item := api.DeliveryItem{Seq: frame.Seq, NumDelivered: n, AckToken: frame.ID, Envelope: frame.Envelope}
	if frame.Kind == "b" && r.skipOwnBroadcast(item) {
		return
	}
	r.dispatchItem(ctx, item, 0)
}

// startHubAckLoop batches acknowledgements; ACK never hits the legacy inbox endpoint.
func (r *Runner) startHubAckLoop() func() {
	r.hubAckMu.Lock()
	r.hubAckPending = nil
	r.hubAckWake = make(chan struct{}, 1)
	wake := r.hubAckWake
	r.hubAckMu.Unlock()

	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(hubAckFlushInterval)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				r.flushHubAcks()
			case <-wake:
				r.flushHubAcks()
			}
		}
	}()
	return func() {
		close(stop)
		<-done
		r.flushHubAcks()
	}
}

func (r *Runner) queueHubAck(id string) {
	if id == "" {
		return
	}
	r.hubAckMu.Lock()
	r.hubAckPending = append(r.hubAckPending, id)
	n := len(r.hubAckPending)
	wake := r.hubAckWake
	r.hubAckMu.Unlock()
	if n >= hubAckBatchSize && wake != nil {
		select {
		case wake <- struct{}{}:
		default:
		}
	}
}

func (r *Runner) flushHubAcks() {
	r.hubAckMu.Lock()
	if len(r.hubAckPending) == 0 {
		r.hubAckMu.Unlock()
		return
	}
	ids := r.hubAckPending
	r.hubAckPending = nil
	r.hubAckMu.Unlock()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := r.client.HubAck(ctx, api.AgentAckBatch(ids)); err != nil {
		r.LogJSON("hub_ack_error", map[string]any{"count": len(ids), "error": err.Error()})
		r.hubAckMu.Lock()
		r.hubAckPending = append(ids, r.hubAckPending...)
		r.hubAckMu.Unlock()
	}
}

func (r *Runner) hubLeave() {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := r.client.HubLeave(ctx); err != nil {
		r.LogJSON("hub_leave_error", map[string]any{"error": err.Error()})
	}
}
