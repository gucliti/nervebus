package main

import (
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/authfile"
)

const (
	defaultEnrollTTL = 5 * time.Minute
	maxEnrollTTL     = 24 * time.Hour
	adminBodyLimit   = 8 << 10
	enrollRetries    = 8 // concurrent redemptions of different codes all succeed
)

// adminState holds the KV-backed control plane. kv is nil unless -auth-source=kv.
type adminState struct {
	kv         *kvAuth
	defaultTTL time.Duration // 0 = defaultEnrollTTL
	limiter    ipLimiter
}

func isRawPolicy(p routePolicy) bool { return p == policyAdmin || p == policyEnroll }

func isAdminPath(p string) bool {
	return p == "/api/enroll" || p == "/api/admin" || strings.HasPrefix(p, "/api/admin/")
}

type adminHandler func(http.ResponseWriter, *http.Request, *Principal, *kvAuth)

// adminOnly admits admin tokens only. The role check comes first, so every other role gets
// 403 whatever the auth source; a missing or unhealthy KV then answers 503.
func (s *Server) adminOnly(fn adminHandler) http.HandlerFunc {
	return s.checked(func(p *Principal) error {
		if p.Role != RoleAdmin {
			return errors.New("forbidden: admin role required")
		}
		return nil
	}, func(w http.ResponseWriter, r *http.Request, p *Principal) {
		w.Header().Set("Cache-Control", "no-store")
		k := s.admin.kv
		if k == nil {
			writeJSONError(w, http.StatusServiceUnavailable, "admin API requires -auth-source=kv")
			return
		}
		if !k.Healthy() {
			writeJSONError(w, http.StatusServiceUnavailable, errAuthUnavailable.Error())
			return
		}
		fn(w, r, p, k)
	})
}

// writeAdminError maps a control-plane failure to its HTTP status.
func writeAdminError(w http.ResponseWriter, err error) {
	var status = http.StatusInternalServerError
	var inv *invalidDocError
	var ae *adminError
	switch {
	case errors.As(err, &ae):
		status = ae.status
	case errors.As(err, &inv):
		status = http.StatusBadRequest
	case errors.Is(err, errAuthConflict):
		status = http.StatusConflict
	case errors.Is(err, errAuthUnavailable):
		status = http.StatusServiceUnavailable
	}
	msg := err.Error()
	if status == http.StatusInternalServerError || status == http.StatusServiceUnavailable {
		msg = errAuthUnavailable.Error() // never echo NATS internals to the caller
		bridgeLog().Error("admin.request_failed", errAttr(err))
	}
	writeJSONError(w, status, msg)
}

type adminError struct {
	status int
	msg    string
}

func (e *adminError) Error() string { return e.msg }

var (
	errEntryNotFound = &adminError{http.StatusNotFound, "entry not found"}
	errEnrollMissing = &adminError{http.StatusNotFound, "enrollment not found"}
	errLastAdmin     = &adminError{http.StatusConflict, "refusing to remove the last admin"}
	errEntryQuota    = &adminError{http.StatusConflict, "entry limit reached"}
	errEnrollQuota   = &adminError{http.StatusConflict, "too many active enrollments"}
	errBadCode       = &adminError{http.StatusUnauthorized, "unauthorized"}
	errEnrollTaken   = &adminError{http.StatusConflict, "a pending enrollment already grants this identity"}
)

// checkAdmissible reports why entry cannot join entries: invalid input is 400, a clash with
// an existing principal is 409.
func checkAdmissible(entries []authfile.Entry, entry authfile.Entry) error {
	if err := entry.Validate(); err != nil {
		return &invalidDocError{err}
	}
	if err := authfile.ValidateAll(append(slices.Clone(entries), entry), nil); err != nil {
		return &adminError{http.StatusConflict, err.Error()}
	}
	return nil
}

// pendingIdentity reports whether a live enrollment already grants the same identity.
func pendingIdentity(list []authfile.Enrollment, en *authfile.Enrollment) bool {
	want := (&authfile.Entry{Role: en.Role, Team: en.Team, Name: en.Name}).Identity()
	now := time.Now()
	for i := range list {
		have := (&authfile.Entry{Role: list[i].Role, Team: list[i].Team, Name: list[i].Name}).Identity()
		if have == want && list[i].ExpiresAt.After(now) {
			return true
		}
	}
	return false
}

// decodeAdminBody reads one small strict JSON object.
func decodeAdminBody(w http.ResponseWriter, r *http.Request, dst any) bool {
	if !isJSONContentType(r) {
		writeJSONError(w, http.StatusUnsupportedMediaType, "Content-Type must be application/json")
		return false
	}
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, adminBodyLimit))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		writeJSONError(w, http.StatusBadRequest, "invalid json body")
		return false
	}
	if err := dec.Decode(&struct{}{}); err != io.EOF {
		writeJSONError(w, http.StatusBadRequest, "invalid json body")
		return false
	}
	return true
}

// identityOf names a principal for audit lines; it never includes the token.
func identityOf(p *Principal) string {
	e := authfile.Entry(*p)
	return e.Identity()
}

func audit(actor *Principal, op, target string) {
	bridgeLog().Info("admin.audit", "actor", identityOf(actor), "op", op, "target", target)
}

func adminEntryView(e *authfile.Entry) api.AdminEntry {
	return api.AdminEntry{ID: authfile.EntryID(e.Token), Role: e.Role, Name: e.Name, Team: e.Team,
		AllowedTeams: e.AllowedTeams, AllowedWorkspaces: e.AllowedWorkspaces,
		AllowedTargetTeams: e.AllowedTargetTeams}
}

func adminEnrollmentView(e *authfile.Enrollment) api.AdminEnrollment {
	return api.AdminEnrollment{ID: e.ID, Role: e.Role, Name: e.Name, Team: e.Team,
		AllowedTeams: e.AllowedTeams, AllowedWorkspaces: e.AllowedWorkspaces,
		AllowedTargetTeams: e.AllowedTargetTeams,
		CreatedBy:          e.CreatedBy, ExpiresAt: e.ExpiresAt.UTC().Format(time.RFC3339)}
}

func (s *Server) handleListEntries(w http.ResponseWriter, r *http.Request, _ *Principal, k *kvAuth) {
	doc, err := k.Read(r.Context())
	if err != nil {
		writeAdminError(w, err)
		return
	}
	out := api.AdminEntriesResponse{AuthSource: authSourceKV, Entries: make([]api.AdminEntry, 0, len(doc.Entries))}
	for i := range doc.Entries {
		out.Entries = append(out.Entries, adminEntryView(&doc.Entries[i]))
	}
	writeJSON(w, http.StatusOK, out)
}

func (s *Server) handleCreateEntry(w http.ResponseWriter, r *http.Request, p *Principal, k *kvAuth) {
	var req api.AdminEntryRequest
	if !decodeAdminBody(w, r, &req) {
		return
	}
	token, err := authfile.NewToken()
	if err != nil {
		writeAdminError(w, err)
		return
	}
	entry := authfile.Entry{Token: token, Name: req.Name, Team: req.Team, Role: req.Role,
		AllowedTeams: req.AllowedTeams, AllowedWorkspaces: req.AllowedWorkspaces,
		AllowedTargetTeams: req.AllowedTargetTeams}
	_, err = k.Mutate(r.Context(), 1, func(d *authfile.Document) error {
		if len(d.Entries) >= authfile.MaxEntries {
			return errEntryQuota
		}
		if err := checkAdmissible(d.Entries, entry); err != nil {
			return err
		}
		d.Entries = append(d.Entries, entry)
		return nil
	})
	if err != nil {
		writeAdminError(w, err)
		return
	}
	audit(p, "add_entry", entry.Identity())
	writeJSON(w, http.StatusCreated, api.AdminEntryCreated{AdminEntry: adminEntryView(&entry), Token: token})
}

func (s *Server) handleDeleteEntry(w http.ResponseWriter, r *http.Request, p *Principal, k *kvAuth) {
	id := r.PathValue("id")
	var gone authfile.Entry
	_, err := k.Mutate(r.Context(), 1, func(d *authfile.Document) error {
		for i := range d.Entries {
			if authfile.EntryID(d.Entries[i].Token) != id {
				continue
			}
			if d.Entries[i].Role == RoleAdmin && d.CountRole(RoleAdmin) == 1 {
				return errLastAdmin
			}
			gone = d.Entries[i]
			d.Entries = append(d.Entries[:i], d.Entries[i+1:]...)
			return nil
		}
		return errEntryNotFound
	})
	if err != nil {
		writeAdminError(w, err)
		return
	}
	audit(p, "remove_entry", gone.Identity())
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleListEnrollments(w http.ResponseWriter, r *http.Request, _ *Principal, k *kvAuth) {
	doc, err := k.Read(r.Context())
	if err != nil {
		writeAdminError(w, err)
		return
	}
	doc.PurgeExpired(time.Now())
	out := api.AdminEnrollmentsResponse{Enrollments: make([]api.AdminEnrollment, 0, len(doc.Enrollments))}
	for i := range doc.Enrollments {
		out.Enrollments = append(out.Enrollments, adminEnrollmentView(&doc.Enrollments[i]))
	}
	writeJSON(w, http.StatusOK, out)
}

// enrollTTL validates a requested lifetime; zero selects the configured default.
func (s *Server) enrollTTL(seconds int) (time.Duration, error) {
	if seconds < 0 {
		return 0, &adminError{http.StatusBadRequest, "ttl_seconds must be positive"}
	}
	ttl := time.Duration(seconds) * time.Second
	if ttl == 0 {
		if ttl = s.admin.defaultTTL; ttl == 0 {
			ttl = defaultEnrollTTL
		}
	}
	if ttl > maxEnrollTTL {
		return 0, &adminError{http.StatusBadRequest, "ttl_seconds exceeds 24h"}
	}
	return ttl, nil
}

func (s *Server) handleCreateEnrollment(w http.ResponseWriter, r *http.Request, p *Principal, k *kvAuth) {
	var req api.AdminEnrollmentRequest
	if !decodeAdminBody(w, r, &req) {
		return
	}
	ttl, err := s.enrollTTL(req.TTLSeconds)
	if err != nil {
		writeAdminError(w, err)
		return
	}
	code, id, hash, err := authfile.NewEnrollment()
	if err != nil {
		writeAdminError(w, err)
		return
	}
	now := time.Now()
	en := authfile.Enrollment{ID: id, CodeHash: hash, Role: req.Role, Team: req.Team, Name: req.Name,
		AllowedTeams: req.AllowedTeams, AllowedWorkspaces: req.AllowedWorkspaces,
		AllowedTargetTeams: req.AllowedTargetTeams,
		CreatedBy:          identityOf(p), ExpiresAt: now.Add(ttl)}
	_, err = k.Mutate(r.Context(), 1, func(d *authfile.Document) error {
		d.PurgeExpired(now)
		if len(d.Enrollments) >= authfile.MaxEnrollments {
			return errEnrollQuota
		}
		// Fail now, not at redemption, when the identity could never be admitted.
		if err := checkAdmissible(d.Entries, en.Entry("placeholder")); err != nil {
			return err
		}
		if pendingIdentity(d.Enrollments, &en) {
			return errEnrollTaken
		}
		d.Enrollments = append(d.Enrollments, en)
		return nil
	})
	if err != nil {
		writeAdminError(w, err)
		return
	}
	audit(p, "create_enrollment", en.ID+" for "+(&authfile.Entry{Role: en.Role, Team: en.Team, Name: en.Name}).Identity())
	writeJSON(w, http.StatusCreated, api.AdminEnrollmentCreated{AdminEnrollment: adminEnrollmentView(&en), Code: code})
}

func (s *Server) handleDeleteEnrollment(w http.ResponseWriter, r *http.Request, p *Principal, k *kvAuth) {
	id := r.PathValue("id")
	_, err := k.Mutate(r.Context(), 1, func(d *authfile.Document) error {
		for i := range d.Enrollments {
			if d.Enrollments[i].ID == id {
				d.Enrollments = append(d.Enrollments[:i], d.Enrollments[i+1:]...)
				return nil
			}
		}
		return errEnrollMissing
	})
	if err != nil {
		writeAdminError(w, err)
		return
	}
	audit(p, "revoke_enrollment", id)
	w.WriteHeader(http.StatusNoContent)
}

// handleEnroll redeems a one-time code. The request body is never read: the identity and
// scope come only from the stored enrollment, so a caller cannot ask for more than the
// admin granted. Unknown, expired and already used codes are indistinguishable (401).
func (s *Server) handleEnroll(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	if !s.admin.limiter.allow(remoteIP(r.RemoteAddr), time.Now()) {
		w.Header().Set("Retry-After", "5")
		writeJSONError(w, http.StatusTooManyRequests, "too many enrollment attempts")
		return
	}
	code := extractToken(r)
	if !strings.HasPrefix(code, authfile.EnrollPrefix) {
		writeJSONError(w, http.StatusUnauthorized, "unauthorized")
		return
	}
	k := s.admin.kv
	if k == nil || !k.Healthy() {
		writeJSONError(w, http.StatusServiceUnavailable, "enrollment unavailable")
		return
	}
	token, err := authfile.NewToken()
	if err != nil {
		writeAdminError(w, err)
		return
	}
	var granted authfile.Entry
	var enrollID string
	_, err = k.Mutate(r.Context(), enrollRetries, func(d *authfile.Document) error {
		now := time.Now()
		i := d.FindCode(code, now)
		if i < 0 {
			return errBadCode
		}
		if len(d.Entries) >= authfile.MaxEntries {
			return errEntryQuota
		}
		granted, enrollID = d.Enrollments[i].Entry(token), d.Enrollments[i].ID
		if err := checkAdmissible(d.Entries, granted); err != nil {
			return err
		}
		d.Enrollments = append(d.Enrollments[:i], d.Enrollments[i+1:]...)
		d.PurgeExpired(now)
		d.Entries = append(d.Entries, granted)
		return nil
	})
	if err != nil {
		writeAdminError(w, err)
		return
	}
	bridgeLog().Info("enroll.redeemed", "id", enrollID, "identity", granted.Identity())
	writeJSON(w, http.StatusCreated, api.EnrollResponse{Token: token, Role: granted.Role, Name: granted.Name,
		Team: granted.Team, AllowedTeams: granted.AllowedTeams, AllowedWorkspaces: granted.AllowedWorkspaces,
		AllowedTargetTeams: granted.AllowedTargetTeams,
		DefaultWS:          (&Principal{AllowedWorkspaces: granted.AllowedWorkspaces}).DefaultWorkspace()})
}

func remoteIP(addr string) string {
	if host, _, err := net.SplitHostPort(addr); err == nil {
		return host
	}
	return addr
}

// ipLimiter is a per-address token bucket. The zero value is ready to use.
type ipLimiter struct {
	mu      sync.Mutex
	buckets map[string]*bucket
}

type bucket struct {
	tokens float64
	last   time.Time
}

const (
	limiterBurst   = 10.0
	limiterRefill  = 0.5 // tokens per second
	limiterMaxKeys = 4096
)

// allow takes one token for ip, refilling by elapsed time. When the table is full the idle
// buckets (back at full burst) are dropped, so memory stays bounded.
func (l *ipLimiter) allow(ip string, now time.Time) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.buckets == nil {
		l.buckets = map[string]*bucket{}
	}
	b := l.buckets[ip]
	if b == nil {
		if len(l.buckets) >= limiterMaxKeys {
			l.sweepLocked(now)
		}
		b = &bucket{tokens: limiterBurst, last: now}
		l.buckets[ip] = b
	}
	b.tokens = min(limiterBurst, b.tokens+now.Sub(b.last).Seconds()*limiterRefill)
	b.last = now
	if b.tokens < 1 {
		return false
	}
	b.tokens--
	return true
}

func (l *ipLimiter) sweepLocked(now time.Time) {
	for ip, b := range l.buckets {
		if b.tokens+now.Sub(b.last).Seconds()*limiterRefill >= limiterBurst {
			delete(l.buckets, ip)
		}
	}
	if len(l.buckets) >= limiterMaxKeys {
		clear(l.buckets) // all busy: start over rather than grow without bound
	}
}
