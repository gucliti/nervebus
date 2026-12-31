package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// auth list leaves out fields that do not apply to a row: no null lists and no empty team.
func TestAuthListRows(t *testing.T) {
	path := filepath.Join(t.TempDir(), "auth.json")
	doc := `[
	 {"token":"tok-agent-0000000000000001","name":"bot","team":"team-a","allowed_workspaces":["w1"],"role":"agent"},
	 {"token":"tok-agent-0000000000000002","name":"lim","team":"team-a","allowed_workspaces":["w1"],"role":"agent","allowed_target_teams":["team-b"]},
	 {"token":"tok-oper-00000000000000003","name":"human_ops","allowed_workspaces":["*"],"role":"operator"},
	 {"token":"tok-obs-000000000000000004","name":"watcher","allowed_teams":["team-a"],"allowed_workspaces":["*"],"role":"observer"}
	]`
	if err := os.WriteFile(path, []byte(doc), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := runAuth(t, "list"); err == nil || !strings.Contains(err.Error(), "-file or -dir is required") || !strings.Contains(err.Error(), "admin entries list") {
		t.Fatalf("missing flags must name the kv-mode alternative, got %v", err)
	}
	out, err := runAuth(t, "list", "-file", path)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out, "null") || strings.Contains(out, `""`) {
		t.Fatalf("auth list printed a null or empty value:\n%s", out)
	}
	var rows []map[string]any
	if err := json.Unmarshal([]byte(out), &rows); err != nil || len(rows) != 4 {
		t.Fatalf("rows = %d, err %v:\n%s", len(rows), err, out)
	}
	byName := map[string]map[string]any{}
	for _, r := range rows {
		byName[r["name"].(string)] = r
	}
	want := map[string][]string{
		"bot":       {"team", "allowed_workspaces"},
		"lim":       {"team", "allowed_workspaces", "allowed_target_teams"},
		"human_ops": {"allowed_workspaces"},
		"watcher":   {"allowed_workspaces", "allowed_teams"},
	}
	for name, keys := range want {
		row := byName[name]
		for _, k := range []string{"team", "allowed_workspaces", "allowed_teams", "allowed_target_teams"} {
			_, has := row[k]
			if has != contains(keys, k) {
				t.Errorf("%s: field %s present=%v, want %v (row %v)", name, k, has, !has, row)
			}
		}
		for _, k := range []string{"identity", "role", "name", "source"} {
			if _, has := row[k]; !has {
				t.Errorf("%s: missing %s", name, k)
			}
		}
	}
}

func contains(list []string, k string) bool {
	for _, v := range list {
		if v == k {
			return true
		}
	}
	return false
}
