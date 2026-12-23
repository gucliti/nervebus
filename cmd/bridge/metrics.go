package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gucliti/nervebus/internal/bus"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

const (
	maxDeliverAdvisorySubject = "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES." + bus.StreamName + ".>"
	advisoryQueueGroup        = "nervebus-advisory-capture"
	advisoryTypeMaxDeliver    = "io.nats.jetstream.advisory.v1.max_deliver"
	maxAdvisoryBytes          = 4096
	advisoryLogQueueCap       = 64
	advisoryLogBurst          = 5
	advisoryConsumerTruncLen  = 64
)

type maxDeliverAdvisory struct {
	Type       string `json:"type"`
	Stream     string `json:"stream"`
	Consumer   string `json:"consumer"`
	StreamSeq  uint64 `json:"stream_seq"`
	Deliveries uint64 `json:"deliveries"`
}

type maxDeliverLogEvent struct {
	stream     string
	consumer   string
	kind       string
	streamSeq  uint64
	deliveries uint64
}

type bridgeMetrics struct {
	teamMaxDeliveries    atomic.Uint64
	agentMaxDeliveries   atomic.Uint64
	unknownMaxDeliveries atomic.Uint64
	suppressedLogs       atomic.Uint64
	sseClients           atomic.Int64
	orderedConsumers     atomic.Int64

	subMu sync.RWMutex
	sub   *nats.Subscription
	logCh chan maxDeliverLogEvent
}

func newBridgeMetrics() *bridgeMetrics {
	return &bridgeMetrics{logCh: make(chan maxDeliverLogEvent, advisoryLogQueueCap)}
}

func initBridgeMetrics(ctx context.Context, nc *nats.Conn) *bridgeMetrics {
	m := newBridgeMetrics()
	if err := m.startAdvisoryCapture(ctx, nc); err != nil {
		log.Printf("bridge: max_deliver advisory capture disabled: %v", err)
	}
	return m
}

// trackOrdered counts an in-flight ephemeral OrderedConsumer; call the returned func when done.
// Nil-safe so tests may build a Server without metrics.
func (m *bridgeMetrics) trackOrdered() func() {
	if m == nil {
		return func() {}
	}
	m.orderedConsumers.Add(1)
	return func() { m.orderedConsumers.Add(-1) }
}

// trackSSE counts one live SSE client, which also holds one OrderedConsumer.
func (m *bridgeMetrics) trackSSE() func() {
	if m == nil {
		return func() {}
	}
	m.sseClients.Add(1)
	m.orderedConsumers.Add(1)
	return func() {
		m.sseClients.Add(-1)
		m.orderedConsumers.Add(-1)
	}
}

func classifyConsumerKind(consumer string) string {
	kind, _, ok := parseConsumerOwner(consumer)
	if !ok {
		return "unknown"
	}
	if kind == "ws" {
		return "agent"
	}
	return kind
}

func sanitizeLogToken(s string) string {
	if len(s) > advisoryConsumerTruncLen {
		s = s[:advisoryConsumerTruncLen]
	}
	var b strings.Builder
	b.Grow(len(s))
	for _, r := range s {
		if r < 0x20 || r == 0x7f || r == ' ' {
			b.WriteByte('_')
			continue
		}
		b.WriteRune(r)
	}
	return b.String()
}

func (m *bridgeMetrics) incKind(kind string) {
	switch kind {
	case "team":
		m.teamMaxDeliveries.Add(1)
	case "agent":
		m.agentMaxDeliveries.Add(1)
	default:
		m.unknownMaxDeliveries.Add(1)
	}
}

func (m *bridgeMetrics) handleAdvisory(msg *nats.Msg) {
	if msg == nil || len(msg.Data) > maxAdvisoryBytes {
		return
	}
	var adv maxDeliverAdvisory
	if err := json.Unmarshal(msg.Data, &adv); err != nil {
		return
	}
	if adv.Type != advisoryTypeMaxDeliver || adv.Stream != bus.StreamName {
		return
	}
	kind := classifyConsumerKind(adv.Consumer)
	m.incKind(kind)
	ev := maxDeliverLogEvent{
		stream:     adv.Stream,
		consumer:   sanitizeLogToken(adv.Consumer),
		kind:       kind,
		streamSeq:  adv.StreamSeq,
		deliveries: adv.Deliveries,
	}
	select {
	case m.logCh <- ev:
	default:
		m.suppressedLogs.Add(1)
	}
}

func (m *bridgeMetrics) runAdvisoryLogger(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	tokens := advisoryLogBurst
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if tokens < advisoryLogBurst {
				tokens++
			}
		case ev := <-m.logCh:
			if tokens <= 0 {
				m.suppressedLogs.Add(1)
				continue
			}
			tokens--
			sup := m.suppressedLogs.Swap(0)
			log.Printf("bridge: max_deliveries stream=%s consumer=%s consumer_kind=%s stream_seq=%d deliveries=%d suppressed=%d",
				ev.stream, ev.consumer, ev.kind, ev.streamSeq, ev.deliveries, sup)
		}
	}
}

func (m *bridgeMetrics) startAdvisoryCapture(ctx context.Context, nc *nats.Conn) error {
	if nc == nil {
		return fmt.Errorf("nats connection unavailable")
	}
	sub, err := nc.QueueSubscribe(maxDeliverAdvisorySubject, advisoryQueueGroup, m.handleAdvisory)
	if err != nil {
		return fmt.Errorf("queue subscribe advisory: %w", err)
	}
	if err := nc.FlushTimeout(2 * time.Second); err != nil {
		_ = sub.Unsubscribe()
		return fmt.Errorf("flush advisory subscription: %w", err)
	}
	m.subMu.Lock()
	m.sub = sub
	m.subMu.Unlock()
	go m.runAdvisoryLogger(ctx)
	return nil
}

func (m *bridgeMetrics) captureUp(nc *nats.Conn) int {
	if nc == nil || nc.Status() != nats.CONNECTED {
		return 0
	}
	m.subMu.RLock()
	sub := m.sub
	m.subMu.RUnlock()
	if sub != nil && sub.IsValid() {
		return 1
	}
	return 0
}

func isLoopbackRemote(remoteAddr string) bool {
	if remoteAddr == "" {
		return false
	}
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return false
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	return addr.Unmap().IsLoopback()
}

func escapePromLabel(v string) string {
	v = strings.ReplaceAll(v, `\`, `\\`)
	v = strings.ReplaceAll(v, "\n", `\n`)
	return strings.ReplaceAll(v, `"`, `\"`)
}

func writeStreamMetrics(b *strings.Builder, label string, info *jetstream.StreamInfo, ok bool) {
	up := 0
	var msgs, bytes, consumers uint64
	var lastSeq uint64
	if ok && info != nil {
		up = 1
		msgs = info.State.Msgs
		bytes = info.State.Bytes
		consumers = uint64(info.State.Consumers)
		lastSeq = info.State.LastSeq
	}
	fmt.Fprintf(b, "nervebus_stream_up{stream=%q} %d\n", label, up)
	fmt.Fprintf(b, "nervebus_stream_msgs{stream=%q} %d\n", label, msgs)
	fmt.Fprintf(b, "nervebus_stream_bytes{stream=%q} %d\n", label, bytes)
	fmt.Fprintf(b, "nervebus_stream_consumers{stream=%q} %d\n", label, consumers)
	fmt.Fprintf(b, "nervebus_stream_last_seq{stream=%q} %d\n", label, lastSeq)
}

func writeMetricsPayload(b *strings.Builder, m *bridgeMetrics, nc *nats.Conn, agentsInfo *jetstream.StreamInfo, agentsOK bool, presInfo *jetstream.StreamInfo, presOK bool) {
	b.WriteString("# HELP nervebus_build_info Bridge build and protocol version.\n")
	b.WriteString("# TYPE nervebus_build_info gauge\n")
	fmt.Fprintf(b, "nervebus_build_info{bridge_version=\"%s\",protocol_version=\"%d\"} 1\n",
		escapePromLabel(version), bus.ProtocolVersion)

	b.WriteString("# HELP nervebus_advisory_capture_up Whether MaxDeliver advisory capture is active.\n")
	b.WriteString("# TYPE nervebus_advisory_capture_up gauge\n")
	fmt.Fprintf(b, "nervebus_advisory_capture_up %d\n", m.captureUp(nc))

	b.WriteString("# HELP nervebus_stream_up Stream reachability (1=ok, 0=unavailable).\n")
	b.WriteString("# TYPE nervebus_stream_up gauge\n")
	b.WriteString("# HELP nervebus_stream_msgs Messages retained in stream.\n")
	b.WriteString("# TYPE nervebus_stream_msgs gauge\n")
	b.WriteString("# HELP nervebus_stream_bytes Bytes retained in stream.\n")
	b.WriteString("# TYPE nervebus_stream_bytes gauge\n")
	b.WriteString("# HELP nervebus_stream_consumers Active consumers on stream (includes ephemeral).\n")
	b.WriteString("# TYPE nervebus_stream_consumers gauge\n")
	b.WriteString("# HELP nervebus_stream_last_seq Last sequence number in stream.\n")
	b.WriteString("# TYPE nervebus_stream_last_seq gauge\n")
	writeStreamMetrics(b, "agents", agentsInfo, agentsOK)
	writeStreamMetrics(b, "presence", presInfo, presOK)

	b.WriteString("# HELP nervebus_max_deliveries_total Best-effort JetStream MaxDeliver advisories observed.\n")
	b.WriteString("# TYPE nervebus_max_deliveries_total counter\n")
	fmt.Fprintf(b, "nervebus_max_deliveries_total{consumer_kind=\"team\"} %d\n", m.teamMaxDeliveries.Load())
	fmt.Fprintf(b, "nervebus_max_deliveries_total{consumer_kind=\"agent\"} %d\n", m.agentMaxDeliveries.Load())
	fmt.Fprintf(b, "nervebus_max_deliveries_total{consumer_kind=\"unknown\"} %d\n", m.unknownMaxDeliveries.Load())

	b.WriteString("# HELP nervebus_sse_clients Live /api/stream SSE connections.\n")
	b.WriteString("# TYPE nervebus_sse_clients gauge\n")
	fmt.Fprintf(b, "nervebus_sse_clients %d\n", m.sseClients.Load())
	b.WriteString("# HELP nervebus_ordered_consumers_inflight Ephemeral OrderedConsumers held by SSE clients and snapshot scans.\n")
	b.WriteString("# TYPE nervebus_ordered_consumers_inflight gauge\n")
	fmt.Fprintf(b, "nervebus_ordered_consumers_inflight %d\n", m.orderedConsumers.Load())
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request, _ *Principal) {
	var agentsInfo, presInfo *jetstream.StreamInfo
	var agentsOK, presOK bool
	if s.nc != nil && s.nc.Status() == nats.CONNECTED {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if s.stream != nil {
			if info, err := s.stream.Info(ctx); err == nil {
				agentsInfo, agentsOK = info, true
			}
		}
		if ps := s.currentPresenceStream(); ps != nil {
			if info, err := ps.Info(ctx); err == nil {
				presInfo, presOK = info, true
			}
		}
	}

	m := s.metrics
	if m == nil {
		m = newBridgeMetrics()
	}

	var b strings.Builder
	b.Grow(1024)
	writeMetricsPayload(&b, m, s.nc, agentsInfo, agentsOK, presInfo, presOK)

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(b.String()))
}
