package client

import (
	"context"
	"net/http"
	"net/url"

	"github.com/gucliti/nervebus/internal/api"
)

// AdminListEntries calls GET /api/admin/entries (admin token).
func (c *Client) AdminListEntries(ctx context.Context) (api.AdminEntriesResponse, error) {
	return doJSONTyped[api.AdminEntriesResponse](ctx, c, http.MethodGet, "/api/admin/entries", nil, "admin entries", http.StatusOK)
}

// AdminAddEntry calls POST /api/admin/entries. The returned token is the only copy.
func (c *Client) AdminAddEntry(ctx context.Context, req api.AdminEntryRequest) (api.AdminEntryCreated, error) {
	return doJSONTyped[api.AdminEntryCreated](ctx, c, http.MethodPost, "/api/admin/entries", req, "admin add entry", http.StatusCreated)
}

// AdminDeleteEntry calls DELETE /api/admin/entries/{id}.
func (c *Client) AdminDeleteEntry(ctx context.Context, id string) error {
	return c.doJSON(ctx, http.MethodDelete, "/api/admin/entries/"+url.PathEscape(id), nil, nil, "admin remove entry", http.StatusNoContent)
}

// AdminListEnrollments calls GET /api/admin/enrollments.
func (c *Client) AdminListEnrollments(ctx context.Context) (api.AdminEnrollmentsResponse, error) {
	return doJSONTyped[api.AdminEnrollmentsResponse](ctx, c, http.MethodGet, "/api/admin/enrollments", nil, "admin enrollments", http.StatusOK)
}

// AdminCreateEnrollment calls POST /api/admin/enrollments. The returned code is the only copy.
func (c *Client) AdminCreateEnrollment(ctx context.Context, req api.AdminEnrollmentRequest) (api.AdminEnrollmentCreated, error) {
	return doJSONTyped[api.AdminEnrollmentCreated](ctx, c, http.MethodPost, "/api/admin/enrollments", req, "admin create enrollment", http.StatusCreated)
}

// AdminDeleteEnrollment calls DELETE /api/admin/enrollments/{id}.
func (c *Client) AdminDeleteEnrollment(ctx context.Context, id string) error {
	return c.doJSON(ctx, http.MethodDelete, "/api/admin/enrollments/"+url.PathEscape(id), nil, nil, "admin revoke enrollment", http.StatusNoContent)
}

// Enroll redeems a one-time enrollment code. The client must have been built with the code
// as its Bearer value; the bridge takes identity and scope from the stored enrollment.
func (c *Client) Enroll(ctx context.Context) (api.EnrollResponse, error) {
	return doJSONTyped[api.EnrollResponse](ctx, c, http.MethodPost, "/api/enroll", nil, "enroll", http.StatusCreated)
}
