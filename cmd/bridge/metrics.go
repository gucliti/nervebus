package main

import (
	"context"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"slices"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gucliti/nervebus/internal/bus"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// hubCloseReasons lists every reason a hub stream can close; each is exported as a series
// from the first scrape so rate() works before the first close.
var hubCloseReasons = [...]string{"client_closed", "kicked", "left", "replaced", "shutdown", "slow_client", "write_error"}

type bridgeMetrics struct {
	sseClients       atomic.Int64
	orderedConsumers atomic.Int64
	hubClosed        [len(hubCloseReasons)]atomic.Uint64
	advisories       advisoryCounters
	http             httpMetrics
}

// countHubClose counts one closed hub stream. Nil-safe; unknown reasons are ignored.
func (m *bridgeMetrics) countHubClose(reason string) {
	if i := slices.Index(hubCloseReasons[:], reason); m != nil && i >= 0 {
		m.hubClosed[i].Add(1)
	}
}

func newBridgeMetrics() *bridgeMetrics {
	return &bridgeMetrics{}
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

// trackSSE counts one live Board SSE client connection. The shared SSE reader's
// single OrderedConsumer is counted by trackOrdered, not per client.
func (m *bridgeMetrics) trackSSE() func() {
	if m == nil {
		return func() {}
	}
	m.sseClients.Add(1)
	return func() { m.sseClients.Add(-1) }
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
		consumers = nonNegU64(info.State.Consumers)
		lastSeq = info.State.LastSeq
	}
	fmt.Fprintf(b, "nervebus_stream_up{stream=%q} %d\n", label, up)
	fmt.Fprintf(b, "nervebus_stream_msgs{stream=%q} %d\n", label, msgs)
	fmt.Fprintf(b, "nervebus_stream_bytes{stream=%q} %d\n", label, bytes)
	fmt.Fprintf(b, "nervebus_stream_consumers{stream=%q} %d\n", label, consumers)
	fmt.Fprintf(b, "nervebus_stream_last_seq{stream=%q} %d\n", label, lastSeq)
}

func writeMetricsPayload(b *strings.Builder, m *bridgeMetrics, agentsInfo *jetstream.StreamInfo, agentsOK bool) {
	b.WriteString("# HELP nervebus_build_info Bridge build and protocol version.\n")
	b.WriteString("# TYPE nervebus_build_info gauge\n")
	fmt.Fprintf(b, "nervebus_build_info{bridge_version=\"%s\",protocol_version=\"%d\"} 1\n",
		escapePromLabel(version), bus.ProtocolVersion)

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

	b.WriteString("# HELP nervebus_sse_clients Live /api/stream SSE connections.\n")
	b.WriteString("# TYPE nervebus_sse_clients gauge\n")
	fmt.Fprintf(b, "nervebus_sse_clients %d\n", m.sseClients.Load())
	b.WriteString("# HELP nervebus_ordered_consumers_inflight Ephemeral OrderedConsumers held by the shared SSE reader and ephemeral scans.\n")
	b.WriteString("# TYPE nervebus_ordered_consumers_inflight gauge\n")
	fmt.Fprintf(b, "nervebus_ordered_consumers_inflight %d\n", m.orderedConsumers.Load())
	b.WriteString("# HELP nervebus_hub_stream_closed_total Hub agent streams closed, by reason.\n")
	b.WriteString("# TYPE nervebus_hub_stream_closed_total counter\n")
	for i, reason := range hubCloseReasons {
		fmt.Fprintf(b, "nervebus_hub_stream_closed_total{reason=\"%s\"} %d\n", reason, m.hubClosed[i].Load())
	}
}

// writeAuthMetrics exports auth reload outcomes and the number of active principals. The
// gauge reads the last good snapshot, so a failed reload never changes it.
func writeAuthMetrics(b *strings.Builder, a *AuthStore) {
	b.WriteString("# HELP nervebus_auth_reload_total Auth reloads that applied a change (success) or failed, by source and trigger.\n")
	b.WriteString("# TYPE nervebus_auth_reload_total counter\n")
	for i, s := range authReloadSeries {
		for r, result := range [...]string{"failure", "success"} {
			if s[1] == "admin" && r == 0 {
				continue
			}
			var n uint64
			if a != nil {
				n = a.reloads[i][r].Load()
			}
			fmt.Fprintf(b, "nervebus_auth_reload_total{source=\"%s\",trigger=\"%s\",result=\"%s\"} %d\n", s[0], s[1], result, n)
		}
	}
	n := 0
	if a.Enabled() {
		n = a.tokenCount()
	}
	b.WriteString("# HELP nervebus_auth_entries Active principals in the auth store (0 when auth is disabled).\n")
	b.WriteString("# TYPE nervebus_auth_entries gauge\n")
	fmt.Fprintf(b, "nervebus_auth_entries %d\n", n)
}

// writeDeliveryMetrics exports the delivery receipt index size and its evictions. It only
// reads counters, so a scrape never sweeps or changes the index.
func writeDeliveryMetrics(b *strings.Builder, x *deliveryIndex) {
	b.WriteString("# HELP nervebus_delivery_index_entries Delivery receipts currently held in memory.\n")
	b.WriteString("# TYPE nervebus_delivery_index_entries gauge\n")
	fmt.Fprintf(b, "nervebus_delivery_index_entries %d\n", x.size())
	b.WriteString("# HELP nervebus_delivery_index_evictions_total Delivery receipts dropped from memory, by reason.\n")
	b.WriteString("# TYPE nervebus_delivery_index_evictions_total counter\n")
	fmt.Fprintf(b, "nervebus_delivery_index_evictions_total{reason=\"capacity\"} %d\n", x.evictions(evictCapacity))
	fmt.Fprintf(b, "nervebus_delivery_index_evictions_total{reason=\"ttl\"} %d\n", x.evictions(evictTTL))
}

const consumerListTimeout = 2 * time.Second

// listConsumerInfos drains the stream's consumer lister completely before returning, so a
// mid-listing failure yields an error and no partial result. ok=false means unavailable.
func (s *Server) listConsumerInfos(parent context.Context) ([]*jetstream.ConsumerInfo, bool) {
	if s.nc == nil || s.nc.Status() != nats.CONNECTED || s.stream == nil {
		return nil, false
	}
	ctx, cancel := context.WithTimeout(parent, consumerListTimeout)
	defer cancel()
	lister := s.stream.ListConsumers(ctx)
	var infos []*jetstream.ConsumerInfo
	for info := range lister.Info() {
		infos = append(infos, info)
	}
	if err := lister.Err(); err != nil {
		return nil, false
	}
	return infos, true
}

// writeConsumerMetrics emits durable-consumer lag gauges. When ok is false only the
// up=0 line is written (never partial consumer lines).
func writeConsumerMetrics(b *strings.Builder, infos []*jetstream.ConsumerInfo, ok bool) {
	b.WriteString("# HELP nervebus_consumer_metrics_up Whether durable consumer lag was read (1=ok, 0=unavailable).\n")
	b.WriteString("# TYPE nervebus_consumer_metrics_up gauge\n")
	if !ok {
		b.WriteString("nervebus_consumer_metrics_up 0\n")
		return
	}
	b.WriteString("nervebus_consumer_metrics_up 1\n")
	durable := make([]*jetstream.ConsumerInfo, 0, len(infos))
	for _, info := range infos {
		if info != nil && info.Config.Durable != "" {
			durable = append(durable, info)
		}
	}
	sort.Slice(durable, func(i, j int) bool { return durable[i].Config.Durable < durable[j].Config.Durable })
	gauges := []struct {
		name, help string
		value      func(*jetstream.ConsumerInfo) uint64
	}{
		{"nervebus_consumer_pending", "Messages not yet delivered to the durable consumer.", func(i *jetstream.ConsumerInfo) uint64 { return i.NumPending }},
		{"nervebus_consumer_ack_pending", "Delivered messages awaiting ack.", func(i *jetstream.ConsumerInfo) uint64 { return uint64(max(i.NumAckPending, 0)) }},
		{"nervebus_consumer_redelivered", "Messages currently marked redelivered.", func(i *jetstream.ConsumerInfo) uint64 { return uint64(max(i.NumRedelivered, 0)) }},
	}
	for _, g := range gauges {
		fmt.Fprintf(b, "# HELP %s %s\n# TYPE %s gauge\n", g.name, g.help, g.name)
		for _, info := range durable {
			fmt.Fprintf(b, "%s{consumer=\"%s\"} %d\n",
				g.name, escapePromLabel(info.Config.Durable), g.value(info))
		}
	}
}

func (s *Server) handleMetrics(w http.ResponseWriter, r *http.Request, _ *Principal) {
	var agentsInfo *jetstream.StreamInfo
	var agentsOK bool
	if s.nc != nil && s.nc.Status() == nats.CONNECTED {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if s.stream != nil {
			if info, err := s.stream.Info(ctx); err == nil {
				agentsInfo, agentsOK = info, true
			}
		}
	}

	m := s.metrics
	if m == nil {
		m = newBridgeMetrics()
	}

	var b strings.Builder
	b.Grow(1024)
	writeMetricsPayload(&b, m, agentsInfo, agentsOK)
	m.http.writeProm(&b)
	writeAuthMetrics(&b, s.auth)
	var dx *deliveryIndex
	if s.hub != nil {
		dx = s.hub.delivery
	}
	writeDeliveryMetrics(&b, dx)
	infos, lagOK := s.listConsumerInfos(r.Context())
	writeConsumerMetrics(&b, infos, lagOK)
	if lagOK {
		ctx, cancel := context.WithTimeout(r.Context(), consumerListTimeout)
		defer cancel()
		writeOldestUnacked(&b, infos, func(i *jetstream.ConsumerInfo) float64 { return s.oldestUnackedAge(ctx, i) })
	}
	writeAdvisoryMetrics(&b, &m.advisories)

	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(b.String()))
}
