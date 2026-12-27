package main

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"
)

func publishWatchFixture(t *testing.T, baseURL string) {
	t.Helper()
	ctx := context.Background()
	cli := client.New(baseURL, "tok-op-full", 5*time.Second)
	envs := []*bus.Envelope{
		{ID: "evt_w_req", Team: "frontend-squad", ToTeam: "platform-team", WS: "web_ui", From: "pi_fe", Kind: bus.KindRequest, Summary: "alpha", Delivery: bus.DeliveryQueue},
		{ID: "evt_w_other", Team: "third-team", ToTeam: "fourth-team", WS: "w3", From: "a3", Kind: bus.KindRequest, Summary: "beta", Delivery: bus.DeliveryQueue},
		{ID: "evt_w_resp", Team: "frontend-squad", ToTeam: "platform-team", WS: "web_ui", From: "pi_fe", Kind: bus.KindResponse, CorrID: "c_watch_1", Summary: "gamma", Delivery: bus.DeliveryQueue},
	}
	for _, env := range envs {
		if _, err := cli.PublishEvent(ctx, env); err != nil {
			t.Fatalf("publish %s: %v", env.ID, err)
		}
	}
}

func TestWatchTailAndReset(t *testing.T) {
	natsURL := testutil.StartNATS(t)
	authFile := writeTestAuthFile(t)
	addr, _ := startBridgeProcess(t, natsURL, "-auth-file", authFile)
	baseURL := "http://" + addr
	ctx := context.Background()
	publishWatchFixture(t, baseURL)

	// Scoped operator + client-side team/kinds filters: only the platform-team request.
	out := captureStdout(t, func() error {
		return cmdWatch(ctx, []string{
			"-url", baseURL, "-token", "tok-op-scoped",
			"-since", "0", "-team", "platform-team", "-kinds", "request", "-timeout", "400ms",
		})
	})
	lines := strings.FieldsFunc(strings.TrimSpace(out), func(r rune) bool { return r == '\n' || r == '\r' })
	if len(lines) != 1 {
		t.Fatalf("expected exactly 1 filtered NDJSON line, got %d:\n%s", len(lines), out)
	}
	var got struct {
		Seq      uint64 `json:"seq"`
		Envelope struct {
			ID   string `json:"id"`
			Kind string `json:"kind"`
		} `json:"envelope"`
	}
	if err := json.Unmarshal([]byte(lines[0]), &got); err != nil {
		t.Fatalf("ndjson line is not valid JSON: %v\n%s", err, lines[0])
	}
	if got.Seq != 1 || got.Envelope.ID != "evt_w_req" || got.Envelope.Kind != "request" {
		t.Fatalf("unexpected filtered event: %+v", got)
	}

	// Future cursor triggers a reset frame; watch prints it as NDJSON and keeps tailing.
	resetOut := captureStdout(t, func() error {
		return cmdWatch(ctx, []string{
			"-url", baseURL, "-token", "tok-op-scoped",
			"-since", "99999", "-timeout", "400ms",
		})
	})
	resetLines := strings.FieldsFunc(strings.TrimSpace(resetOut), func(r rune) bool { return r == '\n' || r == '\r' })
	if len(resetLines) < 3 {
		t.Fatalf("expected reset line plus replayed events, got %d:\n%s", len(resetLines), resetOut)
	}
	var resetLine map[string]any
	if err := json.Unmarshal([]byte(resetLines[0]), &resetLine); err != nil {
		t.Fatalf("reset line invalid JSON: %v\n%s", err, resetLines[0])
	}
	if resetLine["event"] != "reset" || resetLine["reason"] != "reset" || resetLine["requested_since"] != float64(99999) {
		t.Fatalf("unexpected reset line: %s", resetLines[0])
	}
	joined := strings.Join(resetLines[1:], "\n")
	if !strings.Contains(joined, `"evt_w_req"`) || !strings.Contains(joined, `"evt_w_resp"`) {
		t.Fatalf("expected replayed scoped events after reset, got:\n%s", joined)
	}
	if strings.Contains(joined, `"evt_w_other"`) {
		t.Fatalf("scoped token must not receive out-of-scope events:\n%s", joined)
	}

	// Auth errors exit non-zero (returned error from cmdWatch).
	err := cmdWatch(ctx, []string{"-url", baseURL, "-token", "bad-token", "-since", "0", "-timeout", "300ms"})
	var authErr *client.AuthError
	if !errors.As(err, &authErr) || authErr.Status != http.StatusUnauthorized {
		t.Fatalf("expected 401 AuthError, got %v", err)
	}

	// Flag validation errors are clean.
	if err := cmdWatch(ctx, []string{"-since", "-1"}); err == nil || !strings.Contains(err.Error(), "invalid value") {
		t.Fatalf("expected negative -since parse error, got %v", err)
	}
	if err := cmdWatch(ctx, []string{"-since", "1", "-last-n", "0"}); err == nil || !strings.Contains(err.Error(), "either -since or -last-n") {
		t.Fatalf("expected conflicting cursor error with -last-n 0, got %v", err)
	}
	if err := cmdWatch(ctx, []string{"-since", "1", "-last-n", "5"}); err == nil || !strings.Contains(err.Error(), "either -since or -last-n") {
		t.Fatalf("expected conflicting cursor error, got %v", err)
	}
	if err := cmdWatch(ctx, []string{"-kinds", "bogus"}); err == nil || !strings.Contains(err.Error(), "invalid -kinds") {
		t.Fatalf("expected invalid kinds error, got %v", err)
	}
	if err := cmdWatch(ctx, []string{"extra"}); err == nil || !strings.Contains(err.Error(), "unexpected positional") {
		t.Fatalf("expected positional args error, got %v", err)
	}

	// Watch is read-only: no durable consumers left behind on the stream.
	nc, err := nats.Connect(natsURL)
	if err != nil {
		t.Fatalf("connect nats: %v", err)
	}
	t.Cleanup(nc.Close)
	js, err := jetstream.New(nc)
	if err != nil {
		t.Fatalf("jetstream: %v", err)
	}
	assertNoClientDurableConsumers(t, js)
}
