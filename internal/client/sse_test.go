package client

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestScanSSEReset(t *testing.T) {
	stream := strings.Join([]string{
		": connected",
		"",
		"event: reset",
		`data: {"reason":"evicted","requested_since":1,"first_seq":5,"last_seq":9}`,
		"",
		"id: 7",
		"event: msg",
		`data: {"id":"evt_7","kind":"response"}`,
		"",
		"event: notice",
		`data: {"id":"evt_ignored"}`,
		"",
		"id: 8",
		`data: {"id":"evt_8","kind":"event"}`,
	}, "\n")

	type seen struct {
		seq uint64
		raw string
	}
	var got []seen
	err := scanSSEStream(strings.NewReader(stream), func(seq uint64, raw json.RawMessage) (bool, error) {
		got = append(got, seen{seq: seq, raw: string(raw)})
		return false, nil
	})
	if err != nil {
		t.Fatalf("scanSSEStream error: %v", err)
	}
	if len(got) != 2 {
		t.Fatalf("expected 2 delivered messages (reset & notice skipped), got %d: %+v", len(got), got)
	}
	if got[0].seq != 7 || !strings.Contains(got[0].raw, `"evt_7"`) {
		t.Fatalf("unexpected first item: %+v", got[0])
	}
	if got[1].seq != 8 || !strings.Contains(got[1].raw, `"evt_8"`) {
		t.Fatalf("unexpected second item (EOF flush): %+v", got[1])
	}
}
