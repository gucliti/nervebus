package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/authfile"
)

// runAuth captures the global os.Stdout, so none of these tests may run in parallel.
func runAuth(t *testing.T, args ...string) (string, error) {
	t.Helper()
	var err error
	out := captureStdout(t, func() error {
		err = cmdAuth(context.Background(), args)
		return nil
	})
	return out, err
}

func mustAuth(t *testing.T, args ...string) map[string]any {
	t.Helper()
	out, err := runAuth(t, args...)
	if err != nil {
		t.Fatalf("auth %v: %v", args, err)
	}
	m := map[string]any{}
	if err := json.NewDecoder(strings.NewReader(out)).Decode(&m); err != nil {
		t.Fatalf("auth %v printed non-JSON %q: %v", args, out, err)
	}
	return m
}

func modeOf(t *testing.T, path string) os.FileMode {
	t.Helper()
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	return fi.Mode().Perm()
}

func TestAuthAddCreatesFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.json")
	res := mustAuth(t, "add", "-file", path, "-team", "t1", "-ws", "w1,w2", "-name", "alice")
	tok, _ := res["token"].(string)
	if !strings.HasPrefix(tok, "nb_") || len(tok) != 46 {
		t.Fatalf("token = %q", tok)
	}
	if modeOf(t, path) != 0o600 {
		t.Fatalf("auth file mode = %v, want 0600", modeOf(t, path))
	}
	snap, err := authfile.Load(path, "")
	if err != nil || len(snap.Entries) != 1 || snap.Entries[0].Token != tok || len(snap.Entries[0].AllowedWorkspaces) != 2 {
		t.Fatalf("file does not hold the new entry: %v %+v", err, snap)
	}
	// A second agent appends; the first backup appears now.
	mustAuth(t, "add", "-file", path, "-team", "t1", "-ws", "w1", "-ws", "w3", "-name", "bob")
	if modeOf(t, path+".prev") != 0o600 {
		t.Fatal("backup must be 0600")
	}
	if snap, _ := authfile.Load(path, ""); len(snap.Entries) != 2 || len(snap.Entries[1].AllowedWorkspaces) != 2 {
		t.Fatalf("repeated -ws not merged: %+v", snap.Entries)
	}
}

func TestAuthAddOut(t *testing.T) {
	dir := t.TempDir()
	path, env := filepath.Join(dir, "auth.json"), filepath.Join(dir, "agent.env")
	out, err := runAuth(t, "add", "-file", path, "-team", "t1", "-ws", "w1", "-name", "alice", "-out", env, "-url", "http://127.0.0.1:8081")
	if err != nil {
		t.Fatal(err)
	}
	stored, _ := authfile.ReadEntries(path)
	if len(stored) != 1 || strings.Contains(out, stored[0].Token) || strings.Contains(out, "nb_") {
		t.Fatalf("stdout must not carry the token: %s", out)
	}
	body, _ := os.ReadFile(env)
	for _, want := range []string{"MSGBUS_URL=http://127.0.0.1:8081\n", "MSGBUS_TOKEN=" + stored[0].Token + "\n", "MSGBUS_TEAM=t1\n", "MSGBUS_WS=w1\n", "MSGBUS_AGENT=alice\n"} {
		if !strings.Contains(string(body), want) {
			t.Fatalf("env file lacks %q:\n%s", want, body)
		}
	}
	if modeOf(t, env) != 0o600 {
		t.Fatalf("env mode = %v", modeOf(t, env))
	}
	// An existing env file is never replaced, and nothing is added to the auth file then.
	if _, err := runAuth(t, "add", "-file", path, "-team", "t1", "-ws", "w1", "-name", "carol", "-out", env); err == nil {
		t.Fatal("an existing -out file must be refused")
	}
	if after, _ := authfile.ReadEntries(path); len(after) != 1 {
		t.Fatalf("auth file changed although the env file could not be written: %d entries", len(after))
	}
	// A value that is unsafe to source is refused before anything is written.
	if _, err := runAuth(t, "add", "-file", path, "-team", "t1", "-ws", "w1", "-name", "dave", "-out", filepath.Join(dir, "x.env"), "-url", "http://h/$(id)"); err == nil {
		t.Fatal("unsafe url must be refused")
	}
}

func TestAuthAddRejectsInvalid(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.json")
	mustAuth(t, "add", "-file", path, "-team", "t1", "-ws", "w1", "-name", "alice")
	for name, args := range map[string][]string{
		"same identity":  {"add", "-file", path, "-team", "t1", "-ws", "w1", "-name", "alice"},
		"wildcard clash": {"add", "-file", path, "-team", "t1", "-ws", "*", "-name", "alice"},
		"no workspace":   {"add", "-file", path, "-team", "t1", "-name", "bob"},
		"no team":        {"add", "-file", path, "-ws", "w", "-name", "bob"},
		"human name":     {"add", "-file", path, "-team", "t1", "-ws", "w", "-name", "human_x"},
		"agent teams":    {"add", "-file", path, "-team", "t1", "-ws", "w", "-name", "bob", "-allowed-teams", "t2"},
		"no file":        {"add", "-team", "t1", "-ws", "w", "-name", "bob"},
	} {
		if _, err := runAuth(t, args...); err == nil {
			t.Fatalf("%s: must fail", name)
		}
	}
	if got, _ := authfile.ReadEntries(path); len(got) != 1 {
		t.Fatalf("failed adds changed the file: %d entries", len(got))
	}
	// An operator needs a name but no team or workspaces.
	mustAuth(t, "add", "-file", path, "-role", "operator", "-name", "ops", "-allowed-teams", "t1,t2")
	if got, _ := authfile.ReadEntries(path); len(got) != 2 || len(got[1].AllowedTeams) != 2 {
		t.Fatalf("operator add: %+v", got)
	}
}

func TestAuthAddPeers(t *testing.T) {
	dir := t.TempDir()
	mustAuth(t, "add", "-file", filepath.Join(dir, "10-a.json"), "-team", "t1", "-ws", "w1", "-name", "alice")
	mine := filepath.Join(dir, "20-b.json")
	if _, err := runAuth(t, "add", "-file", mine, "-dir", dir, "-team", "t1", "-ws", "w1", "-name", "alice"); err == nil {
		t.Fatal("an identity already defined in a sibling file must be refused")
	}
	if _, err := os.Stat(mine); err == nil {
		t.Fatal("the refused add created a file")
	}
	mustAuth(t, "add", "-file", mine, "-dir", dir, "-team", "t1", "-ws", "w1", "-name", "bob")
	if _, err := authfile.Load("", dir); err != nil {
		t.Fatalf("the directory must load as one batch: %v", err)
	}
}

func TestAuthRemove(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.json")
	mustAuth(t, "add", "-file", path, "-team", "t1", "-ws", "w1", "-name", "alice")
	mustAuth(t, "add", "-file", path, "-team", "t1", "-ws", "w2", "-name", "alice")
	mustAuth(t, "add", "-file", path, "-team", "t2", "-ws", "w1", "-name", "bob")
	mustAuth(t, "add", "-file", path, "-role", "operator", "-name", "ops")

	if _, err := runAuth(t, "rm", "-file", path, "-team", "t1", "-name", "alice"); err == nil || !strings.Contains(err.Error(), "narrow") {
		t.Fatalf("ambiguous rm: %v", err)
	}
	if _, err := runAuth(t, "rm", "-file", path, "-team", "t1", "-name", "nobody"); err == nil {
		t.Fatal("zero matches must fail")
	}
	if _, err := runAuth(t, "rm", "-file", path, "-name", "bob"); err == nil {
		t.Fatal("-team is required for agents")
	}
	if _, err := runAuth(t, "rm", "-file", path, "-team", "t1", "-name", "alice", "-token", "x"); err == nil {
		t.Fatal("a token flag must not exist")
	}
	res := mustAuth(t, "rm", "-file", path, "-team", "t1", "-name", "alice", "-ws", "w2")
	if res["removed"] != "agent:t1/alice" || res["remaining"] != float64(3) {
		t.Fatalf("rm result %+v", res)
	}
	mustAuth(t, "rm", "-file", path, "-name", "ops", "-role", "operator")
	mustAuth(t, "rm", "-file", path, "-team", "t2", "-name", "bob")
	// One entry left: the file must never become empty.
	if _, err := runAuth(t, "rm", "-file", path, "-team", "t1", "-name", "alice"); err == nil || !strings.Contains(err.Error(), "last entry") {
		t.Fatalf("removing the last entry: %v", err)
	}
	if got, _ := authfile.ReadEntries(path); len(got) != 1 {
		t.Fatalf("file has %d entries, want 1", len(got))
	}
}

func TestAuthListHidesTokens(t *testing.T) {
	dir := t.TempDir()
	mustAuth(t, "add", "-file", filepath.Join(dir, "a.json"), "-team", "t1", "-ws", "w1", "-name", "alice")
	mustAuth(t, "add", "-file", filepath.Join(dir, "b.json"), "-team", "t1", "-ws", "w1", "-name", "bob")
	for _, args := range [][]string{{"list", "-dir", dir}, {"list", "-file", filepath.Join(dir, "a.json")}} {
		out, err := runAuth(t, args...)
		if err != nil {
			t.Fatal(err)
		}
		if strings.Contains(out, "nb_") || strings.Contains(out, "token") {
			t.Fatalf("list leaks token material: %s", out)
		}
		var rows []map[string]any
		if err := json.Unmarshal([]byte(out), &rows); err != nil || len(rows) == 0 || rows[0]["identity"] == nil {
			t.Fatalf("list output: %v %s", err, out)
		}
	}
	empty := filepath.Join(t.TempDir(), "e.json")
	if err := os.WriteFile(empty, []byte("[]"), 0o600); err != nil {
		t.Fatal(err)
	}
	if out, err := runAuth(t, "list", "-file", empty); err != nil || strings.TrimSpace(out) != "[]" {
		t.Fatalf("empty list: %q %v", out, err)
	}
}

func TestAuthUndo(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.json")
	mustAuth(t, "add", "-file", path, "-team", "t1", "-ws", "w1", "-name", "alice")
	if _, err := runAuth(t, "undo", "-file", path); err == nil {
		t.Fatal("undo with no backup must fail")
	}
	mustAuth(t, "add", "-file", path, "-team", "t1", "-ws", "w1", "-name", "bob")
	mustAuth(t, "undo", "-file", path)
	if got, _ := authfile.ReadEntries(path); len(got) != 1 || got[0].Name != "alice" {
		t.Fatalf("after undo: %+v", got)
	}
	if modeOf(t, path) != 0o600 || modeOf(t, path+".prev") != 0o600 {
		t.Fatal("undo must keep 0600")
	}
	mustAuth(t, "undo", "-file", path) // swapped, so this redoes the add
	if got, _ := authfile.ReadEntries(path); len(got) != 2 {
		t.Fatalf("after redo: %+v", got)
	}
}

func TestAuthUsage(t *testing.T) {
	for _, args := range [][]string{nil, {"bogus"}} {
		if _, err := runAuth(t, args...); err == nil || !strings.Contains(err.Error(), "auth") {
			t.Fatalf("%v: %v", args, err)
		}
	}
}

func TestAuthPeersSameFile(t *testing.T) {
	dir := t.TempDir()
	mustAuth(t, "add", "-file", filepath.Join(dir, "10-a.json"), "-team", "t1", "-ws", "w1", "-name", "alice")
	// A symlink into -dir that points at the edited file is the same file, not a peer.
	elsewhere := filepath.Join(t.TempDir(), "link.json")
	if err := os.Symlink(filepath.Join(dir, "10-a.json"), elsewhere); err != nil {
		t.Fatal(err)
	}
	mustAuth(t, "add", "-file", elsewhere, "-dir", dir, "-team", "t1", "-ws", "w1", "-name", "bob")
	// The atomic rename replaces the link itself with a regular file holding both entries.
	if got, _ := authfile.ReadEntries(elsewhere); len(got) != 2 {
		t.Fatalf("want 2 entries after add through the link, got %d", len(got))
	}
}

func TestAuthObserver(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.json")
	mustAuth(t, "add", "-file", path, "-team", "t1", "-ws", "w1", "-name", "alice")
	res := mustAuth(t, "add", "-file", path, "-role", "observer", "-name", "watch", "-allowed-teams", "t1,t2", "-ws", "w1,*")
	if res["identity"] != "observer:watch" {
		t.Fatalf("add result %+v", res)
	}
	snap, err := authfile.Load(path, "")
	if err != nil || len(snap.Entries) != 2 || snap.Entries[1].Role != authfile.RoleObserver || len(snap.Entries[1].AllowedTeams) != 2 {
		t.Fatalf("file does not hold the observer: %v %+v", err, snap)
	}
	for name, args := range map[string][]string{
		"no teams":      {"add", "-file", path, "-role", "observer", "-name", "w2", "-ws", "*"},
		"no workspaces": {"add", "-file", path, "-role", "observer", "-name", "w3", "-allowed-teams", "*"},
		"has a team":    {"add", "-file", path, "-role", "observer", "-name", "w4", "-team", "t1", "-allowed-teams", "*", "-ws", "*"},
		"no name":       {"add", "-file", path, "-role", "observer", "-allowed-teams", "*", "-ws", "*"},
		"bad team":      {"add", "-file", path, "-role", "observer", "-name", "w5", "-allowed-teams", "bad team!", "-ws", "*"},
	} {
		if _, err := runAuth(t, args...); err == nil {
			t.Fatalf("%s: must fail", name)
		}
	}
	out, err := runAuth(t, "list", "-file", path)
	if err != nil || !strings.Contains(out, `"observer:watch"`) || strings.Contains(out, "nb_") {
		t.Fatalf("list: %v %s", err, out)
	}
	mustAuth(t, "rm", "-file", path, "-name", "watch", "-role", "observer")
	if got, _ := authfile.ReadEntries(path); len(got) != 1 {
		t.Fatalf("observer not removed: %+v", got)
	}
	mustAuth(t, "undo", "-file", path)
	if got, _ := authfile.ReadEntries(path); len(got) != 2 {
		t.Fatalf("undo did not restore the observer: %+v", got)
	}
}

func TestAuthAdmin(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.json")
	res := mustAuth(t, "add", "-file", path, "-role", "admin", "-name", "ops_admin")
	if res["identity"] != "admin:ops_admin" {
		t.Fatalf("add result %+v", res)
	}
	for name, args := range map[string][]string{
		"with a team": {"add", "-file", path, "-role", "admin", "-name", "a2", "-team", "t1"},
		"with ws":     {"add", "-file", path, "-role", "admin", "-name", "a3", "-ws", "w1"},
		"human name":  {"add", "-file", path, "-role", "admin", "-name", "human_x"},
		"with teams":  {"add", "-file", path, "-role", "admin", "-name", "a4", "-allowed-teams", "t1"},
	} {
		if _, err := runAuth(t, args...); err == nil {
			t.Fatalf("%s: must fail", name)
		}
	}
	mustAuth(t, "add", "-file", path, "-role", "admin", "-name", "second")
	mustAuth(t, "rm", "-file", path, "-name", "second", "-role", "admin")
	if got, _ := authfile.ReadEntries(path); len(got) != 1 || got[0].Name != "ops_admin" {
		t.Fatalf("admin not removed without -team: %+v", got)
	}
}
