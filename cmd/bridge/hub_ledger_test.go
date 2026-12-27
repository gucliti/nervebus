package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
)

func TestHubLedgerGroupCommit(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "ledger.log")
	l, err := openLedger(path, 5*time.Millisecond)
	if err != nil {
		t.Fatalf("open ledger: %v", err)
	}
	const n = 200
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			if err := l.commit([]ledgerRec{{Op: "ack", ID: fmt.Sprintf("evt_%d", i)}}); err != nil {
				t.Errorf("commit %d: %v", i, err)
			}
		}(i)
	}
	wg.Wait()
	if err := l.Close(); err != nil {
		t.Fatalf("close ledger: %v", err)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read ledger: %v", err)
	}
	lines := strings.Count(string(raw), "\n")
	if lines != n {
		t.Fatalf("ledger lines = %d, want %d", lines, n)
	}
	if got := l.records.Load(); got != n {
		t.Fatalf("records = %d, want %d", got, n)
	}
	if fs := l.fsyncs.Load(); fs <= 0 || fs > n {
		t.Fatalf("unexpected fsync count %d for %d records", fs, n)
	}
}

func TestHubLedgerTail(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "ledger.log")
	good := `{"op":"own","id":"evt_1","owner":"team-a.ws.a0","seq":5,"k":"q"}`
	if err := os.WriteFile(path, []byte(good+"\n"+`{"op":"ack","id":"evt_`), 0o600); err != nil {
		t.Fatal(err)
	}
	h := &hub{
		agents: map[string]*agent{}, byTeam: map[string][]*agent{}, rr: map[string]*atomic.Uint64{},
		owns: map[string]*ownRec{}, msgs: map[string]jetstream.Msg{}, msgKind: map[string]byte{},
		msgSeq: map[string]uint64{}, cursors: map[string]uint64{}, checkpoints: map[string]uint64{},
	}
	if err := h.rebuildLedger(path); err != nil {
		t.Fatalf("rebuild ledger: %v", err)
	}
	rec := h.owns["evt_1"]
	if rec == nil || rec.Owner != "team-a.ws.a0" || rec.Seq != 5 || rec.State != "owned" {
		t.Fatalf("ownership not rebuilt: %+v", rec)
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(raw) != good+"\n" {
		t.Fatalf("partial tail was not truncated: %q", raw)
	}
	var line map[string]any
	if err := json.Unmarshal([]byte(good), &line); err != nil || line["op"] != "own" {
		t.Fatalf("test fixture invalid: %v", err)
	}
}
