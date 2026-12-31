package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/bus"
)

// burstWait renders wait output holding one message per id, each a request from the same sender.
func burstWait(t *testing.T, ids ...string) string {
	t.Helper()
	res := waitResult{Messages: []waitItem{}}
	for i, id := range ids {
		env := fmt.Sprintf(`{"id":%q,"team":"team-x","ws":"ws-x","from":"agent-x","kind":"request","delivery":"direct","trace_id":"trc_%s","corr_id":"corr_%s","summary":"s"}`, id, id, id)
		res.Messages = append(res.Messages, waitItem{Seq: uint64(i + 3), Envelope: json.RawMessage(env)})
	}
	return renderWait(t, res)
}

// renderWait prints a wait result as the pretty JSON the CLI writes.
func renderWait(t *testing.T, res waitResult) string {
	t.Helper()
	raw, err := json.MarshalIndent(res, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return string(raw) + "\n"
}

func TestReplyEventID(t *testing.T) {
	var got bus.Envelope
	srv := newReplyCaptureServer(t, &got)
	clearReplyEnv(t)
	reply := func(stdin string, extra ...string) error {
		got = bus.Envelope{}
		args := append([]string{"-url", srv.URL, "-token-file", "", "-trace", "", "-corr", ""}, extra...)
		var err error
		captureStdout(t, func() error {
			err = cmdReplyFrom(context.Background(), args, strings.NewReader(stdin))
			return nil
		})
		return err
	}

	burst := burstWait(t, "evt_a", "evt_b", "evt_c")
	if err := reply(burst, "-stdin", "-event-id", "evt_b", "STATUS: INFO - ok"); err != nil || got.ParentID != "evt_b" || got.TraceID != "trc_evt_b" || got.CorrID != "corr_evt_b" {
		t.Fatalf("the message with that id must be answered: %v %+v", err, got)
	}
	// A diagnostic line around the JSON is still stripped.
	if err := reply("warning: w\n"+burst, "-stdin", "-event-id", "evt_c", "STATUS: INFO - ok"); err != nil || got.ParentID != "evt_c" {
		t.Fatalf("diagnostics must not matter: %v %+v", err, got)
	}
	if err := reply(burstWait(t, "evt_a"), "-stdin", "-event-id", "evt_a", "STATUS: INFO - ok"); err != nil || got.ParentID != "evt_a" {
		t.Fatalf("a one-message output with its id: %v", err)
	}
	bare := `{"id":"evt_a","team":"team-x","ws":"ws-x","from":"agent-x","kind":"request","delivery":"direct"}`
	if err := reply(bare, "-stdin", "-event-id", "evt_a", "STATUS: INFO - ok"); err != nil || got.ParentID != "evt_a" {
		t.Fatalf("a bare envelope with the id: %v", err)
	}

	for name, tc := range map[string]struct {
		stdin string
		args  []string
		want  string
	}{
		"no such id":         {burst, []string{"-stdin", "-event-id", "evt_zzz"}, "no message with id evt_zzz in stdin"},
		"id twice":           {burstWait(t, "evt_a", "evt_a"), []string{"-stdin", "-event-id", "evt_a"}, "2 messages with id evt_a"},
		"bare id mismatch":   {bare, []string{"-stdin", "-event-id", "evt_b"}, "does not match -event-id"},
		"no -stdin":          {"", []string{"-event-id", "evt_a"}, "-event-id requires -stdin"},
		"burst, no event-id": {burst, []string{"-stdin"}, "-event-id <id>"},
	} {
		err := reply(tc.stdin, append(tc.args, "STATUS: INFO - ok")...)
		if err == nil || !strings.Contains(err.Error(), tc.want) || got.Summary != "" {
			t.Errorf("%s: err %v published %+v, want an error containing %q and no publish", name, err, got, tc.want)
		}
	}
}
