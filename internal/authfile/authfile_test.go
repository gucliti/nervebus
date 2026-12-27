package authfile

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func agent(tok, team, name string, ws ...string) Entry {
	return Entry{Token: tok, Team: team, Name: name, AllowedWorkspaces: ws, Role: RoleAgent}
}

func writeRaw(t *testing.T, path, body string) {
	t.Helper()
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestIdentityConflict(t *testing.T) {
	t.Parallel()
	bad := map[string][]Entry{
		"same ws":      {agent("SECRET-A", "a", "n", "w1"), agent("SECRET-B", "a", "n", "w1")},
		"shared ws":    {agent("SECRET-A", "a", "n", "w1", "w2"), agent("SECRET-B", "a", "n", "w2", "w3")},
		"wildcard one": {agent("SECRET-A", "a", "n", "*"), agent("SECRET-B", "a", "n", "w1")},
		"wildcard two": {agent("SECRET-A", "a", "n", "w1"), agent("SECRET-B", "a", "n", "*")},
	}
	for name, list := range bad {
		err := ValidateAll(list, nil)
		if err == nil || !strings.Contains(err.Error(), "already defined") {
			t.Fatalf("%s: want identity conflict, got %v", name, err)
		}
		if strings.Contains(err.Error(), "SECRET") {
			t.Fatalf("%s: error must not carry tokens: %v", name, err)
		}
	}
	ok := [][]Entry{
		{agent("t1", "a", "n", "w1"), agent("t2", "a", "n", "w2")},
		{agent("t1", "a", "n", "w1"), agent("t2", "b", "n", "w1")},
		{agent("t1", "a", "n", "w1"), agent("t2", "a", "m", "w1")},
		{agent("t1", "a", "n", "w1"), {Token: "t2", Name: "n", Team: "a", Role: RoleOperator, AllowedWorkspaces: []string{"*"}}},
	}
	for i, list := range ok {
		if err := ValidateAll(list, nil); err != nil {
			t.Fatalf("case %d: %v", i, err)
		}
	}
	if err := ValidateAll([]Entry{agent("t1", "a", "n", "w1"), agent("t1", "b", "m", "w2")}, nil); err == nil || !strings.Contains(err.Error(), "duplicate token") {
		t.Fatalf("duplicate token: %v", err)
	}
}

func TestLoadDirBatch(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	good := func(name string, e ...Entry) {
		data, _ := json.Marshal(e)
		writeRaw(t, filepath.Join(dir, name), string(data))
	}
	good("20-b.json", agent("tb", "team", "b", "w"))
	good("10-a.json", agent("ta", "team", "a", "w"))
	writeRaw(t, filepath.Join(dir, ".hidden.json"), "{garbage")
	writeRaw(t, filepath.Join(dir, "notes.txt"), "{garbage")
	writeRaw(t, filepath.Join(dir, "auth.json.prev"), "{garbage")
	writeRaw(t, filepath.Join(dir, "auth.json.lock"), "")
	if err := os.Mkdir(filepath.Join(dir, "sub.json"), 0o700); err != nil {
		t.Fatal(err)
	}
	snap, err := Load("", dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(snap.Entries) != 2 || snap.Entries[0].Token != "ta" || snap.Origins[1] != "20-b.json#0" {
		t.Fatalf("want lexical merge of two entries, got %+v %v", snap.Entries, snap.Origins)
	}

	// One corrupt file rejects the whole batch.
	writeRaw(t, filepath.Join(dir, "30-bad.json"), "{not json")
	if _, err := Load("", dir); err == nil || !strings.Contains(err.Error(), "30-bad.json") {
		t.Fatalf("corrupt file: %v", err)
	}
	// A duplicate identity across two files rejects the whole batch too.
	good("30-bad.json", agent("tc", "team", "a", "w"))
	if _, err := Load("", dir); err == nil || !strings.Contains(err.Error(), "already defined") {
		t.Fatalf("cross-file identity: %v", err)
	}
	good("30-bad.json", agent("ta", "team", "c", "w"))
	if _, err := Load("", dir); err == nil || !strings.Contains(err.Error(), "duplicate token") {
		t.Fatalf("cross-file token: %v", err)
	}
}

func TestLoadFileAndDir(t *testing.T) {
	t.Parallel()
	root := t.TempDir()
	file := filepath.Join(root, "base.json")
	dir := filepath.Join(root, "auth.d")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	writeRaw(t, file, `[{"token":"t0","name":"a","team":"x","allowed_workspaces":["w"],"role":"agent"}]`)
	writeRaw(t, filepath.Join(dir, "one.json"), `[{"token":"t1","name":"b","team":"x","allowed_workspaces":["w"],"role":"agent"}]`)
	snap, err := Load(file, dir)
	if err != nil || len(snap.Entries) != 2 {
		t.Fatalf("file+dir: %v %+v", err, snap)
	}
	// The same file reached through the directory is read once, not reported as a duplicate.
	if err := os.Symlink(file, filepath.Join(dir, "base.json")); err != nil {
		t.Fatal(err)
	}
	if snap2, err := Load(file, dir); err != nil || len(snap2.Entries) != 2 {
		t.Fatalf("symlink to the auth file: %v %+v", err, snap2)
	}
}

func TestLoadEmpty(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	if _, err := Load("", dir); err == nil || !strings.Contains(err.Error(), "no tokens") {
		t.Fatalf("empty dir: %v", err)
	}
	writeRaw(t, filepath.Join(dir, "a.json"), "[]")
	writeRaw(t, filepath.Join(dir, "b.json"), "null")
	if _, err := Load("", dir); err == nil {
		t.Fatal("an empty merge must be rejected")
	}
	if _, err := Load(filepath.Join(dir, "missing.json"), ""); err == nil {
		t.Fatal("a missing file must be rejected")
	}
}

func TestSignatureTracksChange(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	a := filepath.Join(dir, "a.json")
	writeRaw(t, a, "[]")
	before := Signature("", dir)
	if before != Signature("", dir) {
		t.Fatal("signature must be stable")
	}
	writeRaw(t, filepath.Join(dir, "b.json"), "[]")
	if Signature("", dir) == before {
		t.Fatal("a new file must move the signature")
	}
}

func TestWriteAtomic(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	path := filepath.Join(dir, "auth.json")
	if err := Write(path, []Entry{agent("t1", "a", "n", "w")}); err != nil {
		t.Fatal(err)
	}
	if fi, _ := os.Stat(path); fi.Mode().Perm() != 0o600 {
		t.Fatalf("auth file mode = %v, want 0600", fi.Mode().Perm())
	}
	if _, err := os.Stat(path + ".prev"); err == nil {
		t.Fatal("the first write has nothing to back up")
	}
	v1, _ := os.ReadFile(path)
	if err := Write(path, []Entry{agent("t1", "a", "n", "w"), agent("t2", "a", "m", "w")}); err != nil {
		t.Fatal(err)
	}
	prev, err := os.ReadFile(path + ".prev")
	if err != nil || string(prev) != string(v1) {
		t.Fatalf("prev must hold the previous content: %v", err)
	}
	if fi, _ := os.Stat(path + ".prev"); fi.Mode().Perm() != 0o600 {
		t.Fatalf("prev mode = %v, want 0600", fi.Mode().Perm())
	}

	// Invalid content never reaches the file and leaves no temp file behind.
	cur, _ := os.ReadFile(path)
	for name, list := range map[string][]Entry{
		"identity": {agent("t1", "a", "n", "w"), agent("t9", "a", "n", "w")},
		"token":    {agent("t1", "a", "n", "w"), agent("t1", "a", "m", "w")},
		"role":     {{Token: "t", Role: "root"}},
		"empty":    nil,
	} {
		if err := Write(path, list); err == nil {
			t.Fatalf("%s: write must fail", name)
		}
	}
	if after, _ := os.ReadFile(path); string(after) != string(cur) {
		t.Fatal("a rejected write changed the file")
	}
	ents, _ := os.ReadDir(dir)
	for _, e := range ents {
		if n := e.Name(); n != "auth.json" && n != "auth.json.prev" {
			t.Fatalf("stray file %q after writes", n)
		}
	}
}

func TestUndoSwaps(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "auth.json")
	if err := Undo(path); err == nil {
		t.Fatal("undo without a backup must fail")
	}
	one, two := []Entry{agent("t1", "a", "n", "w")}, []Entry{agent("t1", "a", "n", "w"), agent("t2", "a", "m", "w")}
	if err := Write(path, one); err != nil {
		t.Fatal(err)
	}
	if err := Write(path, two); err != nil {
		t.Fatal(err)
	}
	if err := Undo(path); err != nil {
		t.Fatal(err)
	}
	if got, _ := ReadEntries(path); len(got) != 1 {
		t.Fatalf("after undo: %d entries, want 1", len(got))
	}
	if err := Undo(path); err != nil { // swapped: a second undo redoes
		t.Fatal(err)
	}
	if got, _ := ReadEntries(path); len(got) != 2 {
		t.Fatalf("after redo: %d entries, want 2", len(got))
	}
	// A corrupt backup is refused and the file is untouched.
	writeRaw(t, path+".prev", "{broken")
	cur, _ := os.ReadFile(path)
	if err := Undo(path); err == nil {
		t.Fatal("undo of a corrupt backup must fail")
	}
	if after, _ := os.ReadFile(path); string(after) != string(cur) {
		t.Fatal("failed undo changed the file")
	}
}

func TestCompareHidesTokens(t *testing.T) {
	t.Parallel()
	old := []Entry{agent("secret-1", "a", "keep", "w"), agent("secret-2", "a", "gone", "w"), agent("secret-3", "a", "edit", "w")}
	cur := []Entry{agent("secret-1", "a", "keep", "w"), agent("secret-9", "a", "new", "w"), agent("secret-3", "a", "edit", "w", "w2")}
	d := Compare(old, cur)
	if len(d.Added) != 1 || d.Added[0] != "agent:a/new" || len(d.Removed) != 1 || d.Removed[0] != "agent:a/gone" ||
		len(d.Changed) != 1 || d.Changed[0] != "agent:a/edit" {
		t.Fatalf("unexpected diff %+v", d)
	}
	// A rotated token under the same identity counts as a change.
	if d := Compare(old[:1], []Entry{agent("rotated", "a", "keep", "w")}); len(d.Changed) != 1 {
		t.Fatalf("rotation: %+v", d)
	}
	if blob, _ := json.Marshal(d); strings.Contains(string(blob), "secret") {
		t.Fatalf("diff leaks a token: %s", blob)
	}
}

func TestLockSerializes(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "auth.json")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			unlock, err := Lock(path)
			if err != nil {
				t.Error(err)
				return
			}
			defer unlock()
			list, err := ReadEntries(path)
			if err != nil {
				t.Error(err)
				return
			}
			tok, _ := NewToken()
			list = append(list, agent(tok, "a", "n"+tok[3:9], "w"))
			time.Sleep(5 * time.Millisecond)
			if err := Write(path, list); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if got, _ := ReadEntries(path); len(got) != 8 {
		t.Fatalf("concurrent adds kept %d of 8 entries (lost update)", len(got))
	}
}

func TestWriteNewNoClobber(t *testing.T) {
	t.Parallel()
	path := filepath.Join(t.TempDir(), "agent.env")
	if err := WriteNew(path, []byte("A=1\n")); err != nil {
		t.Fatal(err)
	}
	if fi, _ := os.Stat(path); fi.Mode().Perm() != 0o600 {
		t.Fatalf("mode = %v", fi.Mode().Perm())
	}
	if err := WriteNew(path, []byte("A=2\n")); err == nil {
		t.Fatal("an existing file must not be replaced")
	}
	if got, _ := os.ReadFile(path); string(got) != "A=1\n" {
		t.Fatalf("content = %q", got)
	}
}

func TestNewToken(t *testing.T) {
	t.Parallel()
	a, _ := NewToken()
	b, _ := NewToken()
	if !strings.HasPrefix(a, "nb_") || len(a) != 3+43 || a == b {
		t.Fatalf("bad tokens %q %q", a, b)
	}
}

func TestObserverValidation(t *testing.T) {
	t.Parallel()
	obs := func(mod func(*Entry)) Entry {
		e := Entry{Token: "t", Name: "watch", Role: RoleObserver, AllowedTeams: []string{"a", "*"}, AllowedWorkspaces: []string{"w", "*"}}
		mod(&e)
		return e
	}
	good := obs(func(*Entry) {})
	if err := good.Validate(); err != nil {
		t.Fatalf("valid observer: %v", err)
	}
	for name, e := range map[string]Entry{
		"no name":       obs(func(e *Entry) { e.Name = "" }),
		"bad name":      obs(func(e *Entry) { e.Name = "bad name" }),
		"has team":      obs(func(e *Entry) { e.Team = "a" }),
		"no teams":      obs(func(e *Entry) { e.AllowedTeams = nil }),
		"no workspaces": obs(func(e *Entry) { e.AllowedWorkspaces = nil }),
		"bad team":      obs(func(e *Entry) { e.AllowedTeams = []string{"x y"} }),
		"bad workspace": obs(func(e *Entry) { e.AllowedWorkspaces = []string{"x y"} }),
	} {
		if err := e.Validate(); err == nil {
			t.Fatalf("%s: must be rejected", name)
		}
	}
	// Observers never clash on the agent identity rule, whatever their name.
	if err := ValidateAll([]Entry{agent("t1", "a", "n", "w"), obs(func(e *Entry) { e.Token, e.Name = "t2", "n" })}, nil); err != nil {
		t.Fatalf("observer next to an agent of the same name: %v", err)
	}
	if got := good.Identity(); got != "observer:watch" {
		t.Fatalf("identity = %q", got)
	}
}
