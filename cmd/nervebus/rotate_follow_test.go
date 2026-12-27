package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/authfile"
	"github.com/gucliti/nervebus/internal/bus"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/testutil"
)

// TestFollowSurvivesTokenRotation drives a live follower through a real bridge: the auth file
// and the token file rotate, the bridge's reload ends the stream cleanly, and the follower
// re-reads its token file on the 401, reconnects and still receives the next event.
func TestFollowSurvivesTokenRotation(t *testing.T) {
	natsURL := testutil.StartNATS(t)
	dir := t.TempDir()
	authPath, tokPath := filepath.Join(dir, "auth.json"), filepath.Join(dir, "tok")
	entries := func(watchTok string) []authfile.Entry {
		return []authfile.Entry{
			{Token: watchTok, Name: "op_watch", Role: authfile.RoleOperator, AllowedWorkspaces: []string{"*"}},
			{Token: "nb_publisher", Name: "op_pub", Role: authfile.RoleOperator, AllowedWorkspaces: []string{"*"}},
		}
	}
	if err := authfile.Write(authPath, entries("nb_watch_a")); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(tokPath, []byte("nb_watch_a"), 0o600); err != nil {
		t.Fatal(err)
	}
	addr, _ := startBridgeProcess(t, natsURL, "-auth-file", authPath, "-auth-reload-interval", "100ms")
	url := "http://" + addr
	pub := client.New(url, "nb_publisher", 5*time.Second)
	send := func(id string) {
		t.Helper()
		env := &bus.Envelope{ID: id, Team: "team-a", ToTeam: "team-b", WS: "w", From: "pi_a", Kind: bus.KindRequest, Summary: id, Delivery: bus.DeliveryQueue}
		if _, err := pub.PublishEvent(context.Background(), env); err != nil {
			t.Fatalf("publish %s: %v", id, err)
		}
	}
	watcher, err := client.NewWithTokenFile(url, tokPath, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	got := make(chan string, 8)
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- newStreamFollower(watcher, client.StreamCursor{}).run(ctx, func(f client.StreamFrame, _ *api.StreamResetEvent) (bool, error) {
			if f.Event == "msg" {
				var env api.SSEEnvelope
				if jsonErr := unmarshalFrame(f, &env); jsonErr == nil {
					got <- env.ID
				}
			}
			return false, nil
		})
	}()
	// The bridge's shared reader only holds events from the moment the first stream opened, so
	// publish until the follower has seen one with the prefix.
	waitFor := func(prefix string) {
		t.Helper()
		tick := time.NewTicker(150 * time.Millisecond)
		defer tick.Stop()
		for n := 0; ; n++ {
			send(fmt.Sprintf("%s_%d", prefix, n))
			select {
			case g := <-got:
				if strings.HasPrefix(g, prefix) {
					return
				}
			case err := <-done:
				t.Fatalf("follower ended while waiting for %s: %v", prefix, err)
			case <-tick.C:
			case <-ctx.Done():
				t.Fatalf("follower never saw %s", prefix)
			}
		}
	}

	waitFor("evt_rot_before") // the stream is live
	// File first: the token file already holds the new token when the bridge drops the old one.
	if err := os.WriteFile(tokPath, []byte("nb_watch_b"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := authfile.Write(authPath, entries("nb_watch_b")); err != nil {
		t.Fatal(err)
	}
	testutil.WaitUntil(t, 10*time.Second, "bridge applied the rotation", func() bool {
		_, err := client.New(url, "nb_watch_a", time.Second).WhoAmI(context.Background())
		return err != nil
	})
	waitFor("evt_rot_after") // reconnected with the rotated token
	cancel()
	if err := <-done; err != nil && ctx.Err() == nil {
		t.Fatalf("follower ended: %v", err)
	}
}

func unmarshalFrame(f client.StreamFrame, out *api.SSEEnvelope) error {
	return json.Unmarshal(f.Data, out)
}
