package authfile

import (
	"strings"
	"testing"
	"time"
)

func TestAdminValidation(t *testing.T) {
	t.Parallel()
	ok := Entry{Token: "t", Name: "root", Role: RoleAdmin}
	if err := ok.Validate(); err != nil {
		t.Fatalf("valid admin: %v", err)
	}
	if ok.Identity() != "admin:root" {
		t.Fatalf("identity %q", ok.Identity())
	}
	for name, mod := range map[string]func(*Entry){
		"no name":         func(e *Entry) { e.Name = "" },
		"human name":      func(e *Entry) { e.Name = "human_ops" },
		"team":            func(e *Entry) { e.Team = "a" },
		"allowed teams":   func(e *Entry) { e.AllowedTeams = []string{"a"} },
		"workspaces":      func(e *Entry) { e.AllowedWorkspaces = []string{"*"} },
		"reserved prefix": func(e *Entry) { e.Token = EnrollPrefix + "x" },
	} {
		e := ok
		mod(&e)
		if err := e.Validate(); err == nil {
			t.Errorf("%s: must be rejected", name)
		}
	}
}

func goodDoc() *Document {
	return &Document{Version: DocVersion, Entries: []Entry{
		{Token: "t1", Name: "root", Role: RoleAdmin},
		{Token: "t2", Name: "a", Team: "x", Role: RoleAgent, AllowedWorkspaces: []string{"w"}},
	}}
}

func TestDocumentValidate(t *testing.T) {
	t.Parallel()
	if err := goodDoc().Validate(); err != nil {
		t.Fatalf("good document: %v", err)
	}
	for name, mod := range map[string]func(*Document){
		"wrong version": func(d *Document) { d.Version = 2 },
		"no entries":    func(d *Document) { d.Entries = nil },
		"no admin":      func(d *Document) { d.Entries = d.Entries[1:] },
		"duplicate":     func(d *Document) { d.Entries[1].Token = "t1" },
		"admin enrollment": func(d *Document) {
			d.Enrollments = []Enrollment{{ID: "e", CodeHash: "h", Role: RoleAdmin, Name: "n", ExpiresAt: time.Now()}}
		},
		"incomplete enrollment": func(d *Document) {
			d.Enrollments = []Enrollment{{ID: "e", Role: RoleObserver, Name: "n"}}
		},
	} {
		d := goodDoc()
		mod(d)
		if err := d.Validate(); err == nil {
			t.Errorf("%s: must be rejected", name)
		}
	}
	if _, err := ParseDocument([]byte(`{"version":1,"entries":[{"token":"t","name":"r","role":"admin"}],"extra":1}`)); err == nil {
		t.Error("unknown fields must be rejected")
	}
}

func TestFindCodeAndPurge(t *testing.T) {
	t.Parallel()
	code, id, hash, err := NewEnrollment()
	if err != nil || !strings.HasPrefix(code, EnrollPrefix) || hash != HashCode(code) || !strings.HasPrefix(id, "enr_") {
		t.Fatalf("new enrollment: %q %q %v", code, id, err)
	}
	now := time.Now()
	d := goodDoc()
	d.Enrollments = []Enrollment{
		{ID: id, CodeHash: hash, Role: RoleObserver, Name: "o", AllowedTeams: []string{"*"}, AllowedWorkspaces: []string{"*"}, ExpiresAt: now.Add(time.Minute)},
		{ID: "old", CodeHash: HashCode("nb_enr_old"), Role: RoleObserver, Name: "p", AllowedTeams: []string{"*"}, AllowedWorkspaces: []string{"*"}, ExpiresAt: now.Add(-time.Second)},
	}
	if d.FindCode(code, now) != 0 {
		t.Fatal("live code not found")
	}
	if d.FindCode("nb_enr_old", now) != -1 || d.FindCode("nb_enr_nope", now) != -1 {
		t.Fatal("an expired or unknown code must not match")
	}
	d.PurgeExpired(now)
	if len(d.Enrollments) != 1 || d.Enrollments[0].ID != id {
		t.Fatalf("purge: %+v", d.Enrollments)
	}
	c := d.Clone()
	c.Entries[0].Name = "changed"
	if d.Entries[0].Name == "changed" {
		t.Fatal("Clone shares memory with the original")
	}
}

func TestEntriesHashIgnoresEnrollments(t *testing.T) {
	t.Parallel()
	a, b := goodDoc(), goodDoc()
	b.Enrollments = []Enrollment{{ID: "e"}}
	if EntriesHash(a.Entries) != EntriesHash(b.Entries) {
		t.Fatal("enrollment churn must not change the entries fingerprint")
	}
	b.Entries[1].AllowedWorkspaces = []string{"other"}
	if EntriesHash(a.Entries) == EntriesHash(b.Entries) {
		t.Fatal("an access change must change the fingerprint")
	}
}
