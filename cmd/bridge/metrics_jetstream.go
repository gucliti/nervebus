package main

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

// advisoryKinds are the JetStream advisories the bridge counts, one series each from the
// first scrape so rate() works before the first event.
var advisoryKinds = [...]string{"max_deliveries", "msg_deleted"}

// advisorySubjects maps each kind to the Core NATS subject it arrives on.
var advisorySubjects = map[string]string{
	"msg_deleted":    "$JS.EVENT.ADVISORY.STREAM.MSG_DELETED." + bus.StreamName,
	"max_deliveries": "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES." + bus.StreamName + ".>",
}

type advisoryCounters [len(advisoryKinds)]atomic.Uint64

func (c *advisoryCounters) count(kind string) {
	for i, k := range advisoryKinds {
		if k == kind {
			c[i].Add(1)
		}
	}
}

// watchAdvisories subscribes (passively, no polling) to the stream advisories, counts them and
// logs one warning each without the advisory body. The returned func unsubscribes; it is safe
// to call on a server without a NATS connection.
func (s *Server) watchAdvisories() func() {
	if s.nc == nil || s.metrics == nil {
		return func() {}
	}
	var subs []*nats.Subscription
	for _, kind := range advisoryKinds {
		sub, err := s.nc.Subscribe(advisorySubjects[kind], func(m *nats.Msg) {
			s.metrics.advisories.count(kind)
			bridgeLog().Warn("jetstream.advisory", "kind", kind, "subject", m.Subject)
		})
		if err != nil {
			bridgeLog().Warn("jetstream.advisory_subscribe_failed", "kind", kind, errAttr(err))
			continue
		}
		subs = append(subs, sub)
	}
	return func() {
		for _, sub := range subs {
			_ = sub.Unsubscribe()
		}
	}
}

func writeAdvisoryMetrics(b *strings.Builder, c *advisoryCounters) {
	b.WriteString("# HELP nervebus_stream_advisory_total JetStream advisories seen on AGENTS_STREAM, by kind.\n")
	b.WriteString("# TYPE nervebus_stream_advisory_total counter\n")
	for i, kind := range advisoryKinds {
		var n uint64
		if c != nil {
			n = c[i].Load()
		}
		fmt.Fprintf(b, "nervebus_stream_advisory_total{kind=%q} %d\n", kind, n)
	}
}

// consumerFilters lists the subjects a consumer reads; none means the whole stream.
func consumerFilters(cfg jetstream.ConsumerConfig) []string {
	if len(cfg.FilterSubjects) > 0 {
		return cfg.FilterSubjects
	}
	if cfg.FilterSubject != "" {
		return []string{cfg.FilterSubject}
	}
	return []string{">"}
}

// oldestUnackedAge is the age in seconds of the oldest message the consumer has not
// acknowledged: the first stream message at or after its ack floor that matches its filter.
// It reads at scrape time only (no background polling) and is 0 when the consumer is
// caught up or the message is gone (an expired message is not "waiting" any more).
func (s *Server) oldestUnackedAge(ctx context.Context, info *jetstream.ConsumerInfo) float64 {
	if s.stream == nil || info == nil || info.NumPending == 0 && info.NumAckPending <= 0 {
		return 0
	}
	var oldest time.Time
	for _, f := range consumerFilters(info.Config) {
		msg, err := s.stream.GetMsg(ctx, info.AckFloor.Stream+1, jetstream.WithGetMsgSubject(f))
		if err != nil {
			continue
		}
		if oldest.IsZero() || msg.Time.Before(oldest) {
			oldest = msg.Time
		}
	}
	if oldest.IsZero() {
		return 0
	}
	return max(0, time.Since(oldest).Seconds())
}

func writeOldestUnacked(b *strings.Builder, infos []*jetstream.ConsumerInfo, age func(*jetstream.ConsumerInfo) float64) {
	var durable []*jetstream.ConsumerInfo
	for _, info := range infos {
		if info != nil && info.Config.Durable != "" {
			durable = append(durable, info)
		}
	}
	sort.Slice(durable, func(i, j int) bool { return durable[i].Config.Durable < durable[j].Config.Durable })
	b.WriteString("# HELP nervebus_consumer_oldest_unacked_age_seconds Age of the oldest message a durable consumer has not acknowledged (0 when caught up).\n")
	b.WriteString("# TYPE nervebus_consumer_oldest_unacked_age_seconds gauge\n")
	for _, info := range durable {
		fmt.Fprintf(b, "nervebus_consumer_oldest_unacked_age_seconds{consumer=\"%s\"} %.3f\n", escapePromLabel(info.Config.Durable), age(info))
	}
}
