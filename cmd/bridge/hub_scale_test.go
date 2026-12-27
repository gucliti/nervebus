package main

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/testutil"
	"github.com/nats-io/nats.go/jetstream"
)

func runParallelAgents(t *testing.T, agents []hubAgentInfo, workers int, fn func(hubAgentInfo) error) {
	t.Helper()
	work := make(chan hubAgentInfo)
	errs := make(chan error, len(agents))
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for a := range work {
				if err := fn(a); err != nil {
					errs <- err
				}
			}
		}()
	}
	for _, a := range agents {
		work <- a
	}
	close(work)
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func countDurableKinds(stream jetstream.Stream, hubDurable string) (hubCount, agentCount int) {
	for c := range stream.ListConsumers(context.Background()).Info() {
		name := c.Config.Durable
		switch {
		case name == hubDurable:
			hubCount++
		case len(name) >= 4 && (name[:4] == "dir_" || name[:4] == "bct_" || name[:4] == "inb_"):
			agentCount++
		}
	}
	return hubCount, agentCount
}

// hubScaleTeams returns the team count: 40 for the full run, else 8.
func hubScaleTeams(full bool) int {
	if full {
		return 40
	}
	return 8
}

func TestHubScaleAgents(t *testing.T) {
	// 8 teams x 50 agents by default (every team still fills its cap of 50); MSGBUS_SCALE=1
	// restores the full 40 x 50 run.
	nTeams := hubScaleTeams(fullHubScale)
	total := nTeams * 50
	teams := make([]string, nTeams)
	for i := range teams {
		teams[i] = fmt.Sprintf("team-%d", i)
	}
	tokens, agents := makeHubTokens(teams, 50)
	st := startHubTest(t, hubTestOpts{tokens: tokens, agents: agents, durable: "hub-scale"})

	tr := &http.Transport{MaxIdleConns: 512, MaxIdleConnsPerHost: 512, MaxConnsPerHost: 512}
	hc := &http.Client{Transport: tr, Timeout: 5 * time.Second}
	runParallelAgents(t, agents, 128, func(a hubAgentInfo) error {
		req, err := http.NewRequest(http.MethodPost, st.ts.URL+"/hub/join", nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+a.token)
		resp, err := hc.Do(req)
		if err != nil {
			return err
		}
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusAccepted {
			return fmt.Errorf("join %s: status %d", a.name, resp.StatusCode)
		}
		return nil
	})

	var stats struct {
		Joined int `json:"joined"`
		Max    int `json:"max_joined_seen"`
	}
	if err := json.Unmarshal(expectJSON(t, http.MethodGet, st.ts.URL+"/hub/stats", "tok-op", http.StatusOK), &stats); err != nil {
		t.Fatalf("decode stats: %v", err)
	}
	if stats.Joined != total || stats.Max != 50 {
		t.Fatalf("joined/max = %d/%d, want %d/50", stats.Joined, stats.Max, total)
	}

	type opened struct {
		cancel context.CancelFunc
		st     *client.AgentStream
	}
	var mu sync.Mutex
	var streams []opened
	defer func() {
		for _, s := range streams {
			s.cancel()
			_ = s.st.Close()
		}
	}()
	runParallelAgents(t, agents, 128, func(a hubAgentInfo) error {
		cli := client.New(st.ts.URL, a.token, 5*time.Second)
		ctx, cancel := context.WithCancel(context.Background())
		stream, err := cli.OpenAgentStream(ctx)
		if err != nil {
			cancel()
			return fmt.Errorf("open %s: %w", a.name, err)
		}
		mu.Lock()
		streams = append(streams, opened{cancel: cancel, st: stream})
		mu.Unlock()
		return nil
	})

	testutil.WaitUntil(t, 10*time.Second, fmt.Sprintf("%d connected hub agents", total), func() bool {
		body := expectJSON(t, http.MethodGet, st.ts.URL+"/hub/stats", "tok-op", http.StatusOK)
		var s struct {
			Connected int `json:"connected"`
		}
		return json.Unmarshal(body, &s) == nil && s.Connected == total
	})

	hubConsumers, agentConsumers := countDurableKinds(st.srv.stream, "hub-scale")
	if hubConsumers != 1 || agentConsumers != 0 {
		t.Fatalf("hub/agent consumers = %d/%d, want 1/0", hubConsumers, agentConsumers)
	}
}

func TestHubScaleSwitch(t *testing.T) {
	if hubScaleTeams(false) != 8 || hubScaleTeams(true) != 40 {
		t.Fatal("scale switch must pick 8 teams by default and 40 for the full run")
	}
	// ClearTestEnv has already run, so the captured flag is the only way MSGBUS_SCALE survives.
	if _, ok := os.LookupEnv("MSGBUS_SCALE"); ok {
		t.Fatal("MSGBUS_SCALE must be cleared from the environment")
	}
}
