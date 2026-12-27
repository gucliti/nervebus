package client

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"

	"github.com/gucliti/nervebus/internal/api"
)

// HubJoin opens (or refreshes) this agent's hub team lease. Identity is derived from the
// token on the bridge; over-cap joins return a 400 HTTPStatusError.
func (c *Client) HubJoin(ctx context.Context) error {
	return c.doJSON(ctx, http.MethodPost, "/hub/join", nil, nil, "hub join", http.StatusAccepted)
}

// HubLeave marks the agent gone and releases its queue ownership for rerouting.
func (c *Client) HubLeave(ctx context.Context) error {
	return c.doJSON(ctx, http.MethodPost, "/hub/leave", nil, nil, "hub leave", http.StatusOK)
}

// HubAck submits a batch of delivered frame IDs and returns the subset the hub accepted.
func (c *Client) HubAck(ctx context.Context, ids api.AgentAckBatch) (api.AgentAckBatch, error) {
	var applied api.AgentAckBatch
	err := c.doJSON(ctx, http.MethodPost, "/hub/ack", ids, &applied, "hub ack", http.StatusOK)
	return applied, err
}

// AgentStream is one persistent chunked-HTTP NDJSON delivery stream for an agent. The
// HTTP request context owns the stream lifetime; Close releases it.
type AgentStream struct {
	client *Client
	resp   *http.Response
	dec    *json.Decoder
}

// OpenAgentStream starts GET /hub/agent and returns a frame-by-frame reader. The request
// uses no client timeout (the stream is long-lived) and its context cancels the stream.
func (c *Client) OpenAgentStream(ctx context.Context) (*AgentStream, error) {
	streamHTTP := &http.Client{CheckRedirect: noRedirect}
	resp, err := c.doWithAuthRetry(ctx, streamHTTP, func(tok string) (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.baseURL+"/hub/agent", nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "application/x-ndjson")
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		return req, nil
	})
	if err != nil {
		return nil, err
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		_ = resp.Body.Close()
		return nil, &AuthError{Status: resp.StatusCode, Op: "hub agent stream", Body: string(bytes.TrimSpace(raw))}
	}
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		_ = resp.Body.Close()
		return nil, &HTTPStatusError{Status: resp.StatusCode, Op: "hub agent stream", Body: string(bytes.TrimSpace(raw))}
	}
	return &AgentStream{client: c, resp: resp, dec: json.NewDecoder(resp.Body)}, nil
}

// Next reads the next AgentFrame, blocking until one arrives or the stream ends.
func (s *AgentStream) Next() (api.AgentFrame, error) {
	var f api.AgentFrame
	if err := s.dec.Decode(&f); err != nil {
		return f, err
	}
	return f, nil
}

// Ack sends a batch through this stream's bridge client.
func (s *AgentStream) Ack(ctx context.Context, ids api.AgentAckBatch) (api.AgentAckBatch, error) {
	return s.client.HubAck(ctx, ids)
}

// Close closes the underlying HTTP response body and ends the delivery stream.
func (s *AgentStream) Close() error {
	if s == nil || s.resp == nil || s.resp.Body == nil {
		return nil
	}
	return s.resp.Body.Close()
}
