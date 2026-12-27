package client

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestPresenceNilAgents: a snapshot with agents null or missing decodes to an empty,
// non-nil list, so typed callers and re-marshaled JSON always see [].
func TestPresenceNilAgents(t *testing.T) {
	for name, body := range map[string]string{
		"null":    `{"server_ts":"t","ttl_seconds":180,"agents":null}`,
		"missing": `{"server_ts":"t","ttl_seconds":180}`,
	} {
		ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			_, _ = w.Write([]byte(body))
		}))
		res, err := New(ts.URL, "tok", 2*time.Second).Presence(context.Background())
		ts.Close()
		if err != nil || res.Agents == nil || len(res.Agents) != 0 || res.TTLSeconds != 180 {
			t.Fatalf("%s: got %+v err=%v, want empty non-nil agents", name, res, err)
		}
		if out, _ := json.Marshal(res); !strings.Contains(string(out), `"agents":[]`) {
			t.Fatalf("%s: marshaled %s lacks \"agents\":[]", name, out)
		}
	}
}
