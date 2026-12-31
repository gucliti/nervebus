package authfile

import (
	"encoding/json"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func scoped(tok string, targets []string) Entry {
	e := agent(tok, "team-a", "a0", "w1")
	e.AllowedTargetTeams = targets
	return e
}

// allowed_target_teams is valid only on an agent, as an explicit list of distinct exact team
// tokens. Absent (nil) means no limit; an empty list and "*" are refused so the limit can
// never turn into "none" by way of omitempty.
func TestTargetTeamsValidation(t *testing.T) {
	t.Parallel()
	good := map[string][]string{
		"absent":  nil,
		"one":     {"team-b"},
		"several": {"team-b", "team-c"},
		"own":     {"team-a"},
		// Tokens are case-sensitive; "Team-B" is a valid token and never matches "team-b".
		"mixed case": {"Team-B"},
	}
	for name, list := range good {
		e := scoped("t", list)
		if err := e.Validate(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	bad := map[string]struct {
		list []string
		want string
	}{
		"empty list":     {[]string{}, "empty list"},
		"wildcard":       {[]string{"*"}, `"*"`},
		"wildcard mixed": {[]string{"team-b", "*"}, `"*"`},
		"blank":          {[]string{""}, "invalid allowed_target_teams"},
		"spaces":         {[]string{"team b"}, "invalid allowed_target_teams"},
		"slash":          {[]string{"team/b"}, "invalid allowed_target_teams"},
		"duplicate":      {[]string{"team-b", "team-b"}, "duplicate"},
	}
	for name, c := range bad {
		e := scoped("SECRET-TOKEN", c.list)
		err := e.Validate()
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Fatalf("%s: want error containing %q, got %v", name, c.want, err)
		}
		if strings.Contains(err.Error(), "SECRET-TOKEN") {
			t.Fatalf("%s: error must not carry the token: %v", name, err)
		}
	}
}

// Only an agent can carry the limit; every other role refuses it, including with a list that
// would be valid on an agent.
func TestTargetTeamsAgentOnly(t *testing.T) {
	t.Parallel()
	list := []string{"team-b"}
	others := map[string]Entry{
		"operator":          {Token: "t", Name: "op", Role: RoleOperator, AllowedTargetTeams: list},
		"observer":          {Token: "t", Name: "ob", Role: RoleObserver, AllowedTeams: []string{"*"}, AllowedWorkspaces: []string{"*"}, AllowedTargetTeams: list},
		"admin":             {Token: "t", Name: "root", Role: RoleAdmin, AllowedTargetTeams: list},
		"empty on operator": {Token: "t", Name: "op", Role: RoleOperator, AllowedTargetTeams: []string{}},
	}
	for name, e := range others {
		err := e.Validate()
		if err == nil || !strings.Contains(err.Error(), "only valid for role=agent") {
			t.Fatalf("%s: %v", name, err)
		}
	}
	// An agent that sets allowed_teams by mistake is pointed at the field it wanted.
	mistaken := agent("t", "team-a", "a0", "w1")
	mistaken.AllowedTeams = []string{"team-b"}
	if err := mistaken.Validate(); err == nil || !strings.Contains(err.Error(), "allowed_target_teams") {
		t.Fatalf("want a hint to allowed_target_teams, got %v", err)
	}
}

// Every way a file or document is read refuses the shapes that would fail open, and keeps a
// valid list intact through a write and a read.
func TestTargetTeamsIngestPaths(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	write := func(name, body string) string {
		path := filepath.Join(dir, name)
		writeRaw(t, path, body)
		return path
	}
	entry := func(extra string) string {
		return `[{"token":"tok","team":"team-a","name":"a0","role":"agent","allowed_workspaces":["w1"]` + extra + `}]`
	}

	for name, extra := range map[string]string{
		"empty list": `,"allowed_target_teams":[]`,
		"wildcard":   `,"allowed_target_teams":["*"]`,
		"non-string": `,"allowed_target_teams":[7]`,
	} {
		if _, err := Load(write(name+".json", entry(extra)), ""); err == nil {
			t.Fatalf("file with %s must be refused", name)
		}
	}
	// null and absent both mean no limit.
	for name, extra := range map[string]string{"null": `,"allowed_target_teams":null`, "absent": ``} {
		snap, err := Load(write(name+".json", entry(extra)), "")
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if snap.Entries[0].AllowedTargetTeams != nil {
			t.Fatalf("%s must stay unrestricted, got %v", name, snap.Entries[0].AllowedTargetTeams)
		}
	}

	// A valid list survives Write -> ReadEntries -> Load.
	path := filepath.Join(dir, "round.json")
	want := []string{"team-b", "team-c"}
	if err := Write(path, []Entry{scoped("tok", want)}); err != nil {
		t.Fatal(err)
	}
	read, err := ReadEntries(path)
	if err != nil || !slices.Equal(read[0].AllowedTargetTeams, want) {
		t.Fatalf("round trip lost the list: %v %v", read, err)
	}
	// Write refuses an empty list instead of dropping it.
	if err := Write(filepath.Join(dir, "bad.json"), []Entry{scoped("tok", []string{})}); err == nil {
		t.Fatal("Write must refuse an empty allowed_target_teams")
	}
}

func docWith(e Entry) *Document {
	return &Document{Version: DocVersion, Entries: []Entry{
		{Token: "adm", Name: "root", Role: RoleAdmin}, e,
	}}
}

// The KV document is strict: an empty list is refused on read, so it cannot be dropped later by
// a Clone or a write.
func TestTargetTeamsDocument(t *testing.T) {
	t.Parallel()
	good := docWith(scoped("tok", []string{"team-b"}))
	raw, err := json.Marshal(good)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := ParseDocument(raw)
	if err != nil || !slices.Equal(parsed.Entries[1].AllowedTargetTeams, []string{"team-b"}) {
		t.Fatalf("valid document: %v %v", parsed, err)
	}
	cloned := parsed.Clone()
	if !slices.Equal(cloned.Entries[1].AllowedTargetTeams, []string{"team-b"}) {
		t.Fatalf("Clone lost the list: %v", cloned.Entries[1].AllowedTargetTeams)
	}
	cloned.Entries[1].AllowedTargetTeams[0] = "changed"
	if parsed.Entries[1].AllowedTargetTeams[0] != "team-b" {
		t.Fatal("Clone shares the list with the original")
	}

	for name, body := range map[string]string{
		"empty list": `"allowed_target_teams":[]`,
		"wildcard":   `"allowed_target_teams":["*"]`,
	} {
		doc := `{"version":1,"entries":[{"token":"adm","name":"root","role":"admin"},` +
			`{"token":"tok","team":"team-a","name":"a0","role":"agent","allowed_workspaces":["w1"],` + body + `}],"enrollments":[]}`
		if _, err := ParseDocument([]byte(doc)); err == nil {
			t.Fatalf("document with %s must be refused", name)
		}
	}
	// Unknown fields stay refused, so a replica that predates the field fails closed on it.
	unknown := `{"version":1,"entries":[{"token":"adm","name":"root","role":"admin","allowed_target_zones":["x"]}],"enrollments":[]}`
	if _, err := ParseDocument([]byte(unknown)); err == nil {
		t.Fatal("unknown entry field must be refused")
	}
}

// An enrollment carries the list into the entry it grants and refuses the same bad shapes.
func TestTargetTeamsEnrollment(t *testing.T) {
	t.Parallel()
	en := Enrollment{ID: "enr_1", CodeHash: "h", Role: RoleAgent, Team: "team-a", Name: "a0",
		AllowedWorkspaces: []string{"w1"}, AllowedTargetTeams: []string{"team-b"}, ExpiresAt: time.Now().Add(time.Hour)}
	if err := en.Validate(); err != nil {
		t.Fatal(err)
	}
	granted := en.Entry("tok")
	if !slices.Equal(granted.AllowedTargetTeams, []string{"team-b"}) {
		t.Fatalf("Entry() dropped the list: %v", granted.AllowedTargetTeams)
	}
	en.AllowedTargetTeams = nil
	if got := en.Entry("tok"); got.AllowedTargetTeams != nil {
		t.Fatalf("no limit must stay no limit, got %v", got.AllowedTargetTeams)
	}
	for name, list := range map[string][]string{"empty": {}, "wildcard": {"*"}, "invalid": {"a b"}} {
		en.AllowedTargetTeams = list
		if err := en.Validate(); err == nil {
			t.Fatalf("%s enrollment must be refused", name)
		}
	}
	en.Role, en.AllowedTargetTeams = RoleOperator, []string{"team-b"}
	en.Team = ""
	if err := en.Validate(); err == nil {
		t.Fatal("an operator enrollment must refuse allowed_target_teams")
	}
}

// Changing, adding or removing the limit is an access change in the hash and in Compare, and
// listing the same teams in another order is not.
func TestTargetTeamsCompare(t *testing.T) {
	t.Parallel()
	base := []Entry{scoped("tok", []string{"team-b", "team-c"})}
	same := []Entry{scoped("tok", []string{"team-c", "team-b"})}
	if d := Compare(base, same); len(d.Changed)+len(d.Added)+len(d.Removed) != 0 {
		t.Fatalf("a reordered list is not a change: %+v", d)
	}
	changes := map[string][]Entry{
		"narrowed": {scoped("tok", []string{"team-b"})},
		"widened":  {scoped("tok", []string{"team-b", "team-c", "team-d"})},
		"swapped":  {scoped("tok", []string{"team-b", "team-d"})},
		"removed":  {scoped("tok", nil)},
	}
	for name, next := range changes {
		d := Compare(base, next)
		if len(d.Changed) != 1 || d.Changed[0] != "agent:team-a/a0" {
			t.Fatalf("%s must be reported as a change: %+v", name, d)
		}
		if EntriesHash(base) == EntriesHash(next) {
			t.Fatalf("%s must change EntriesHash", name)
		}
	}
	// Adding a limit to an unrestricted token is a change too.
	if d := Compare([]Entry{scoped("tok", nil)}, base); len(d.Changed) != 1 {
		t.Fatalf("adding a limit must be reported: %+v", d)
	}
	for _, d := range []Diff{Compare(base, changes["narrowed"]), Compare(base, changes["removed"])} {
		if strings.Contains(strings.Join(d.Changed, " "), "tok") {
			t.Fatalf("a diff must never carry tokens: %+v", d)
		}
	}
}
