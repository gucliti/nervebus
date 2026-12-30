package client

import (
	"context"
	"errors"
	"net/http"
	"net/url"

	"github.com/gucliti/nervebus/internal/api"
)

// WithdrawReview calls DELETE /api/reviews/{draftId}. The bridge answers 200 on success and
// 403 (out of scope), 404 (unknown) or 409 (already decided); those surface as errors.
func (c *Client) WithdrawReview(ctx context.Context, draftID string) (api.WithdrawReviewResponse, error) {
	if draftID == "" || draftID == "." || draftID == ".." {
		return api.WithdrawReviewResponse{}, errors.New("withdraw review: invalid draft id")
	}
	return doJSONTyped[api.WithdrawReviewResponse](ctx, c, http.MethodDelete,
		"/api/reviews/"+url.PathEscape(draftID), nil, "withdraw review", http.StatusOK)
}
