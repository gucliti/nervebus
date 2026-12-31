package authfile

import (
	"bytes"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// EnrollPrefix marks a one-time enrollment code. No auth entry may use it as a token, so a
// code can never authenticate as a normal credential.
const EnrollPrefix = "nb_enr_"

// DocVersion is the only KV document version this build reads or writes.
const DocVersion = 1

// Quotas the admin API enforces on writes.
const (
	MaxEntries     = 1000
	MaxEnrollments = 100
)

// Enrollment is a pending one-time invitation. The identity and scope it grants are fixed
// here by an admin; the redeemer supplies nothing but the code. Only the code's hash is stored.
type Enrollment struct {
	ID                string    `json:"id"`
	CodeHash          string    `json:"code_hash"`
	Role              string    `json:"role"`
	Team              string    `json:"team"`
	Name              string    `json:"name"`
	AllowedTeams      []string  `json:"allowed_teams,omitempty"`
	AllowedWorkspaces []string  `json:"allowed_workspaces,omitempty"`
	CreatedBy         string    `json:"created_by"`
	ExpiresAt         time.Time `json:"expires_at"`
	// AllowedTargetTeams is copied into the entry this enrollment grants (agents only).
	AllowedTargetTeams []string `json:"allowed_target_teams,omitempty"`
}

// Document is the single KV value that holds every principal and pending enrollment.
type Document struct {
	Version     int          `json:"version"`
	Entries     []Entry      `json:"entries"`
	Enrollments []Enrollment `json:"enrollments"`
}

// EntryID is the stable, non-secret handle the admin API uses for an entry.
func EntryID(token string) string {
	sum := sha256.Sum256([]byte(token))
	return hex.EncodeToString(sum[:])[:16]
}

// HashCode returns the hex sha256 stored in place of an enrollment code.
func HashCode(code string) string {
	sum := sha256.Sum256([]byte(code))
	return hex.EncodeToString(sum[:])
}

// NewEnrollment returns a fresh code (shown once) and its stored record id and hash.
func NewEnrollment() (code, id, codeHash string, err error) {
	b := make([]byte, 40)
	if _, err = rand.Read(b); err != nil {
		return "", "", "", fmt.Errorf("generate enrollment code: %w", err)
	}
	code = EnrollPrefix + base64.RawURLEncoding.EncodeToString(b[:32])
	return code, "enr_" + hex.EncodeToString(b[32:]), HashCode(code), nil
}

// Entry builds the auth entry this enrollment grants once redeemed with token.
func (e *Enrollment) Entry(token string) Entry {
	return Entry{Token: token, Name: e.Name, Team: e.Team, Role: e.Role,
		AllowedTeams: e.AllowedTeams, AllowedWorkspaces: e.AllowedWorkspaces,
		AllowedTargetTeams: e.AllowedTargetTeams}
}

// Validate checks that the enrollment would grant a valid, non-admin entry.
func (e *Enrollment) Validate() error {
	if e.Role == RoleAdmin {
		return errors.New("an enrollment cannot grant the admin role; add an admin entry instead")
	}
	if e.ID == "" || e.CodeHash == "" || e.ExpiresAt.IsZero() {
		return errors.New("enrollment needs id, code_hash and expires_at")
	}
	probe := e.Entry("placeholder")
	return probe.Validate()
}

// Validate checks the document as a whole: version, every entry and cross-entry rule, at
// least one admin (so the control plane can never lock itself out) and every enrollment.
func (d *Document) Validate() error {
	if d.Version != DocVersion {
		return fmt.Errorf("unsupported auth document version %d", d.Version)
	}
	if len(d.Entries) == 0 {
		return ErrEmpty
	}
	if err := ValidateAll(d.Entries, nil); err != nil {
		return err
	}
	if d.CountRole(RoleAdmin) == 0 {
		return errors.New("auth document must hold at least one admin entry")
	}
	seen := map[string]bool{}
	for i := range d.Enrollments {
		en := &d.Enrollments[i]
		if err := en.Validate(); err != nil {
			return fmt.Errorf("enrollment %s: %w", en.ID, err)
		}
		if seen[en.ID] || seen[en.CodeHash] {
			return fmt.Errorf("enrollment %s: duplicate id or code", en.ID)
		}
		seen[en.ID], seen[en.CodeHash] = true, true
	}
	return nil
}

// CountRole counts the entries holding role.
func (d *Document) CountRole(role string) int {
	n := 0
	for i := range d.Entries {
		if d.Entries[i].Role == role {
			n++
		}
	}
	return n
}

// PurgeExpired drops enrollments that expired at or before now.
func (d *Document) PurgeExpired(now time.Time) {
	kept := d.Enrollments[:0:0]
	for _, e := range d.Enrollments {
		if e.ExpiresAt.After(now) {
			kept = append(kept, e)
		}
	}
	d.Enrollments = kept
}

// FindCode returns the index of the live enrollment redeemed by code, or -1. It compares
// every record in constant time per hash so the scan does not reveal which one matched.
func (d *Document) FindCode(code string, now time.Time) int {
	want := []byte(HashCode(code))
	idx := -1
	for i := range d.Enrollments {
		match := subtle.ConstantTimeCompare(want, []byte(d.Enrollments[i].CodeHash)) == 1
		if match && d.Enrollments[i].ExpiresAt.After(now) {
			idx = i
		}
	}
	return idx
}

// Clone returns a deep copy, so a mutation can be validated before it replaces the original.
func (d *Document) Clone() *Document {
	raw, _ := json.Marshal(d)
	var out Document
	_ = json.Unmarshal(raw, &out)
	return &out
}

// ParseDocument decodes and validates one KV value.
func ParseDocument(data []byte) (*Document, error) {
	var d Document
	dec := json.NewDecoder(bytes.NewReader(data))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil {
		return nil, fmt.Errorf("parse auth document: %w", err)
	}
	if err := d.Validate(); err != nil {
		return nil, err
	}
	return &d, nil
}

// EntriesHash fingerprints the entries only, so enrollment churn never looks like an
// access change.
func EntriesHash(entries []Entry) string {
	raw, _ := json.Marshal(entries)
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
