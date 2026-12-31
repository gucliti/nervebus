package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/authfile"
)

// auth add stores the limit, auth list shows it, and an entry made without the flag has none.
func TestAuthAddTargetTeams(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.json")
	res := mustAuth(t, "add", "-file", path, "-team", "team-a", "-ws", "w1", "-name", "lim",
		"-allowed-target-teams", "team-b,team-c", "-allowed-target-teams", "team-d")
	if got, _ := res["allowed_target_teams"].([]any); len(got) != 3 {
		t.Fatalf("auth add result lacks the merged list: %v", res)
	}
	mustAuth(t, "add", "-file", path, "-team", "team-a", "-ws", "w1", "-name", "free")
	snap, err := authfile.Load(path, "")
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(snap.Entries[0].AllowedTargetTeams, []string{"team-b", "team-c", "team-d"}) || snap.Entries[1].AllowedTargetTeams != nil {
		t.Fatalf("file entries: %+v", snap.Entries)
	}

	out, err := runAuth(t, "list", "-file", path)
	if err != nil {
		t.Fatal(err)
	}
	var rows []map[string]any
	if err := json.Unmarshal([]byte(out), &rows); err != nil || len(rows) != 2 {
		t.Fatalf("list output %q: %v", out, err)
	}
	if got, _ := rows[0]["allowed_target_teams"].([]any); len(got) != 3 {
		t.Fatalf("list must show the limit: %v", rows[0])
	}
	if _, present := rows[1]["allowed_target_teams"]; present {
		t.Fatalf("an unrestricted entry must omit the limit, not print null: %v", rows[1])
	}
	if strings.Contains(out, `"allowed_target_teams": null`) {
		t.Fatalf("list printed a null limit: %s", out)
	}
	if strings.Contains(out, snap.Entries[0].Token) {
		t.Fatal("list must never print tokens")
	}
}

// Anything that would end up as "no limit" or an invalid limit is refused before the file
// changes. The empty value is the one the flag parser must catch itself: an empty list
// disappears (omitempty) on its way to the file and the token would get no limit.
func TestAuthAddTargetRefused(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.json")
	mustAuth(t, "add", "-file", path, "-team", "team-a", "-ws", "w1", "-name", "base")
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	agent := []string{"add", "-file", path, "-team", "team-a", "-ws", "w1", "-name", "new"}
	for name, extra := range map[string][]string{
		"empty value":      {"-allowed-target-teams", ""},
		"blank value":      {"-allowed-target-teams", "  "},
		"commas only":      {"-allowed-target-teams", ", ,"},
		"empty after good": {"-allowed-target-teams", "team-b", "-allowed-target-teams", ""},
		"wildcard":         {"-allowed-target-teams", "*"},
		"invalid team":     {"-allowed-target-teams", "team b"},
		"duplicate":        {"-allowed-target-teams", "team-b,team-b"},
	} {
		out, err := runAuth(t, append(slices.Clone(agent), extra...)...)
		if err == nil {
			t.Errorf("%s: want an error, got output %q", name, out)
		}
	}
	for name, args := range map[string][]string{
		"operator": {"add", "-file", path, "-role", "operator", "-name", "op", "-allowed-target-teams", "team-b"},
		"observer": {"add", "-file", path, "-role", "observer", "-name", "ob", "-allowed-teams", "*", "-ws", "*", "-allowed-target-teams", "team-b"},
		"admin":    {"add", "-file", path, "-role", "admin", "-name", "root", "-allowed-target-teams", "team-b"},
	} {
		if _, err := runAuth(t, args...); err == nil {
			t.Errorf("%s: the field is for agents only", name)
		}
	}
	// An agent that sets allowed_teams by mistake is pointed at the field it wanted.
	if _, err := runAuth(t, append(slices.Clone(agent), "-allowed-teams", "team-b")...); err == nil || !strings.Contains(err.Error(), "allowed_target_teams") {
		t.Errorf("want a hint to allowed_target_teams, got %v", err)
	}
	after, err := os.ReadFile(path)
	if err != nil || string(after) != string(before) {
		t.Fatalf("a refused add must leave the file as it was (err=%v)", err)
	}
}

// fakeAdminBridge records the JSON bodies posted to the admin API and answers like the bridge.
type fakeAdminBridge struct {
	bodies sync.Map // request path -> last body
	calls  atomic.Int32
	srv    *httptest.Server
}

func newFakeAdminBridge(t *testing.T) *fakeAdminBridge {
	t.Helper()
	f := &fakeAdminBridge{}
	f.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		f.bodies.Store(r.URL.Path, string(raw))
		f.calls.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusCreated)
		switch r.URL.Path {
		case "/api/admin/entries":
			var req api.AdminEntryRequest
			_ = json.Unmarshal(raw, &req)
			_ = json.NewEncoder(w).Encode(api.AdminEntryCreated{Token: "nb_faketoken",
				AdminEntry: api.AdminEntry{ID: "id1", Role: req.Role, Name: req.Name, Team: req.Team,
					AllowedWorkspaces: req.AllowedWorkspaces, AllowedTargetTeams: req.AllowedTargetTeams}})
		default:
			var req api.AdminEnrollmentRequest
			_ = json.Unmarshal(raw, &req)
			_ = json.NewEncoder(w).Encode(api.AdminEnrollmentCreated{Code: "nb_enr_fake",
				AdminEnrollment: api.AdminEnrollment{ID: "enr1", Role: req.Role, Name: req.Name, Team: req.Team,
					AllowedTargetTeams: req.AllowedTargetTeams, ExpiresAt: "2030-01-01T00:00:00Z"}})
		}
	}))
	t.Cleanup(f.srv.Close)
	return f
}

func (f *fakeAdminBridge) body(path string) string {
	v, _ := f.bodies.Load(path)
	body, _ := v.(string)
	return body
}

// admin entries add and enroll create send the limit when given and omit the key otherwise, and
// an empty value never reaches the network.
func TestAdminTargetTeamsRequest(t *testing.T) {
	f := newFakeAdminBridge(t)
	ctx := context.Background()
	run := func(args ...string) (string, error) {
		var err error
		out := captureStdout(t, func() error {
			err = cmdAdmin(ctx, append(args[:2:2], append([]string{"-url", f.srv.URL, "-token", "nb_admin"}, args[2:]...)...))
			return nil
		})
		return out, err
	}
	scope := []string{"-role", "agent", "-name", "lim", "-team", "team-a", "-ws", "w1"}

	out, err := run(append([]string{"entries", "add"}, append(scope, "-allowed-target-teams", "team-b,team-c")...)...)
	if err != nil || !strings.Contains(f.body("/api/admin/entries"), `"allowed_target_teams":["team-b","team-c"]`) {
		t.Fatalf("entries add: err=%v body=%s", err, f.body("/api/admin/entries"))
	}
	if !strings.Contains(out, `"allowed_target_teams"`) {
		t.Fatalf("entries add must print the limit it created: %s", out)
	}
	if _, err := run(append([]string{"enroll", "create"}, append(scope, "-allowed-target-teams", "team-b")...)...); err != nil ||
		!strings.Contains(f.body("/api/admin/enrollments"), `"allowed_target_teams":["team-b"]`) {
		t.Fatalf("enroll create: err=%v body=%s", err, f.body("/api/admin/enrollments"))
	}

	// Without the flag the key is absent, so the bridge keeps the token unrestricted.
	f.bodies.Clear()
	if _, err := run(append([]string{"entries", "add"}, scope...)...); err != nil || strings.Contains(f.body("/api/admin/entries"), "allowed_target_teams") {
		t.Fatalf("no flag, no key: err=%v body=%s", err, f.body("/api/admin/entries"))
	}

	// An empty value is refused by the flag, before any request is made.
	sent := f.calls.Load()
	for _, verb := range [][]string{{"entries", "add"}, {"enroll", "create"}} {
		for _, bad := range []string{"", " ", ",", "team-b,"} {
			args := append(slices.Clone(verb), append(slices.Clone(scope), "-allowed-target-teams", bad)...)
			_, err := run(args...)
			if bad == "team-b," {
				if err != nil {
					t.Errorf("%v %q: a trailing comma still names a team: %v", verb, bad, err)
				}
				continue
			}
			if err == nil || !strings.Contains(err.Error(), "at least one team") {
				t.Errorf("%v %q: want the empty-value refusal, got %v", verb, bad, err)
			}
		}
	}
	if got := f.calls.Load() - sent; got != 2 {
		t.Fatalf("only the two trailing-comma requests may reach the bridge, %d did", got)
	}
}

// A workspace named like a mail subject root is refused before the auth file changes.
func TestAuthAddReservedWorkspace(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.json")
	for _, ws := range []string{"inbox", "bcast", "direct"} {
		if out, err := runAuth(t, "add", "-file", path, "-team", "team-a", "-ws", ws, "-name", "n-"+ws); err == nil {
			t.Errorf("-ws %s must be refused, got %q", ws, out)
		}
	}
	if _, err := os.Stat(path); err == nil {
		t.Error("a refused add must not create the auth file")
	}
	if _, err := runAuth(t, "add", "-file", path, "-team", "team-a", "-ws", "bcast-1", "-name", "ok"); err != nil {
		t.Errorf("bcast-1 must stay valid: %v", err)
	}
}
