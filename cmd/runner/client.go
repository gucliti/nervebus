package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

type InboxItem struct {
	Seq          uint64          `json:"seq"`
	Subject      string          `json:"subject"`
	NumDelivered uint64          `json:"num_delivered"`
	AckToken     string          `json:"ack_token"`
	Envelope     json.RawMessage `json:"envelope"`
}

type InboxResponse struct {
	Consumer   string      `json:"consumer"`
	MaxDeliver int         `json:"max_deliver"`
	Messages   []InboxItem `json:"messages"`
}

// BridgeClient talks to bus-bridge's HTTP inbox and ack endpoints.
type BridgeClient struct {
	baseURL string
	token   string
	http    *http.Client
}

func NewBridgeClient(baseURL, token string, timeout time.Duration) *BridgeClient {
	return &BridgeClient{
		baseURL: baseURL,
		token:   token,
		http:    &http.Client{Timeout: timeout},
	}
}

func (c *BridgeClient) buildInboxURL(cfg *Config, maxMsgs int) string {
	q := url.Values{}
	if cfg.Team != "" {
		q.Set("team", cfg.Team)
		q.Set("consumer", cfg.Consumer)
	} else {
		q.Set("ws", cfg.WS)
		q.Set("agent", cfg.Agent)
	}
	q.Set("max", strconv.Itoa(maxMsgs))
	q.Set("wait", cfg.PollWait.String())
	q.Set("auto_ack", "false")
	return c.baseURL + "/api/inbox?" + q.Encode()
}

func (c *BridgeClient) Pull(ctx context.Context, cfg *Config, maxMsgs int) (InboxResponse, error) {
	var out InboxResponse
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.buildInboxURL(cfg, maxMsgs), nil)
	if err != nil {
		return out, err
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return out, err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return out, fmt.Errorf("inbox pull status %d: %s", resp.StatusCode, bytes.TrimSpace(body))
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return out, fmt.Errorf("decode inbox response: %w", err)
	}
	return out, nil
}

func (c *BridgeClient) Ack(ctx context.Context, ackToken, action string) error {
	payload, err := json.Marshal(map[string]string{
		"ack_token": ackToken,
		"action":    action,
	})
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/api/inbox/ack", bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("inbox %s status %d: %s", action, resp.StatusCode, bytes.TrimSpace(body))
	}
	return nil
}
