package bus

import (
	"context"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func TestStreamConfigRetention(t *testing.T) {
	cfg := StreamConfig()
	if cfg.MaxMsgs != 1_000_000 {
		t.Fatalf("MaxMsgs = %d, want 1000000", cfg.MaxMsgs)
	}
	if cfg.MaxBytes != 1024*1024*1024 {
		t.Fatalf("MaxBytes = %d, want 1GiB", cfg.MaxBytes)
	}
	if cfg.MaxAge != 24*time.Hour {
		t.Fatalf("MaxAge = %s, want 24h", cfg.MaxAge)
	}
	if cfg.MaxConsumers != 256 {
		t.Fatalf("MaxConsumers = %d, want 256", cfg.MaxConsumers)
	}
	if cfg.MaxMsgSize != MaxMsgSize || cfg.Duplicates != DuplicatesWindow {
		t.Fatalf("unexpected unchanged stream fields: max_msg_size=%d duplicates=%s", cfg.MaxMsgSize, cfg.Duplicates)
	}
}

func TestEnsureStreamUpdatesRetention(t *testing.T) {
	natsURL := testutil.StartNATS(t)
	ctx := context.Background()

	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("connect existing stream setup: %v", err)
	}
	js, err := jetstream.New(nc)
	if err != nil {
		nc.Close()
		t.Fatalf("jetstream: %v", err)
	}
	oldCfg := StreamConfig()
	oldCfg.MaxMsgs = 10_000
	oldCfg.MaxBytes = 64 * 1024 * 1024
	if _, err := js.CreateOrUpdateStream(ctx, oldCfg); err != nil {
		nc.Close()
		t.Fatalf("create old stream: %v", err)
	}
	nc.Close()

	nc2, _, stream, err := ConnectAndEnsureStream(ctx, natsURL, "stream-retention-test")
	if err != nil {
		t.Fatalf("ensure stream: %v", err)
	}
	defer nc2.Close()
	info, err := stream.Info(ctx)
	if err != nil {
		t.Fatalf("stream info: %v", err)
	}
	if info.Config.MaxMsgs != 1_000_000 || info.Config.MaxBytes != 1024*1024*1024 {
		t.Fatalf("retention not updated: max_msgs=%d max_bytes=%d", info.Config.MaxMsgs, info.Config.MaxBytes)
	}
	if info.Config.MaxAge != 24*time.Hour || info.Config.MaxConsumers != 256 || info.Config.MaxMsgSize != MaxMsgSize || info.Config.Duplicates != DuplicatesWindow {
		t.Fatalf("unchanged fields changed: age=%s consumers=%d max_msg_size=%d duplicates=%s", info.Config.MaxAge, info.Config.MaxConsumers, info.Config.MaxMsgSize, info.Config.Duplicates)
	}
}
