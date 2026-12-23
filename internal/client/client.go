package client

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/bus"
)

type rawSinkKey struct{}

// WithRawSink attaches a per-call sink that receives trimmed JSON bytes from doJSON.
func WithRawSink(ctx context.Context, dst *json.RawMessage) context.Context {
	return context.WithValue(ctx, rawSinkKey{}, dst)
}

// ErrAuthFailed indicates a non-retryable 401/403 response from bus-bridge.
var ErrAuthFailed = errors.New("authentication failed")

// Client talks to bus-bridge over plain HTTP/JSON.
type Client struct {
	baseURL           string
	token             atomic.Value // string
	tokenFile         string
	http              *http.Client
	reloadMu          sync.Mutex
	lastReloadAttempt time.Time
	reloadCooldown    time.Duration
	readToken         func(string) (string, error)
	now               func() time.Time
}

// New creates a bridge HTTP client with a static Bearer token. Trailing slashes are trimmed from baseURL.
func New(baseURL, token string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 45 * time.Second
	}
	c := &Client{
		baseURL:        trimRightSlash(baseURL),
		http:           &http.Client{Timeout: timeout},
		reloadCooldown: defaultReloadCooldown,
	}
	c.token.Store(token)
	return c
}

// NewWithTokenFile creates a bridge HTTP client that reads its initial Bearer
// token from tokenFile and reloads it on 401 responses (ADR-0014 S2.F).
func NewWithTokenFile(baseURL, tokenFile string, timeout time.Duration) (*Client, error) {
	tok, err := ReadTokenFile(tokenFile)
	if err != nil {
		return nil, err
	}
	c := New(baseURL, tok, timeout)
	c.tokenFile = tokenFile
	return c, nil
}

func trimRightSlash(s string) string {
	for len(s) > 0 && s[len(s)-1] == '/' {
		s = s[:len(s)-1]
	}
	return s
}

func (c *Client) BaseURL() string { return c.baseURL }

func (c *Client) Token() string {
	if v, ok := c.token.Load().(string); ok {
		return v
	}
	return ""
}

// WhoAmIResponse describes the caller token identity returned by GET /api/whoami.
type WhoAmIResponse = api.WhoAmIResponse

// HealthResponse is returned by GET /healthz.
type HealthResponse = api.HealthResponse

// ProtocolMismatchWarning returns a non-empty warning when serverVersion differs
// from bus.ProtocolVersion. An omitted/zero version defaults to 1 (ADR-0014 S1.5).
func ProtocolMismatchWarning(serverVersion int) string {
	if serverVersion <= 0 {
		serverVersion = 1
	}
	if serverVersion != bus.ProtocolVersion {
		return fmt.Sprintf("protocol_version mismatch: bridge=%d cli=%d (consider upgrading)", serverVersion, bus.ProtocolVersion)
	}
	return ""
}

// PublishResponse is returned by POST /api/events.
type PublishResponse = api.PublishResponse

// InboxQuery specifies a durable team or per-agent inbox pull.
type InboxQuery struct {
	Team       string
	Consumer   string
	WS         string
	Agent      string
	Max        int
	Wait       time.Duration
	AutoAck    bool
	DeliverNew bool
}

// InboxItem represents a single pulled message from GET /api/inbox.
type InboxItem = api.InboxItem

// InboxResponse is returned by GET /api/inbox.
type InboxResponse = api.InboxResponse

// InboxAckResponse is returned by POST /api/inbox/ack.
type InboxAckResponse = api.InboxAckResponse

// Exceeds worst-case 50 * MaxMsgSize (3.2 MiB) even with 6x Go JSON HTML-escaping expansion (~19.2 MiB) + wrapper overhead.
const maxResponseBytes = 32 * 1024 * 1024

func readAndDecodeBody(ctx context.Context, body io.Reader, out any, op string) error {
	raw, err := io.ReadAll(io.LimitReader(body, maxResponseBytes+1))
	if err != nil {
		return fmt.Errorf("read %s response: %w", op, err)
	}
	if len(raw) > maxResponseBytes {
		return fmt.Errorf("read %s response: exceeds %d byte limit", op, maxResponseBytes)
	}
	if sink, ok := ctx.Value(rawSinkKey{}).(*json.RawMessage); ok && sink != nil {
		*sink = append(json.RawMessage(nil), bytes.TrimSpace(raw)...)
	}
	if out != nil {
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("decode %s response: %w", op, err)
		}
	}
	return nil
}

func doJSONTyped[T any](ctx context.Context, c *Client, method, path string, body any, op string, okStatuses ...int) (T, error) {
	var out T
	err := c.doJSON(ctx, method, path, body, &out, op, okStatuses...)
	return out, err
}

func (c *Client) doJSON(
	ctx context.Context,
	method, path string,
	body any,
	out any,
	op string,
	okStatuses ...int,
) error {
	var payload []byte
	if body != nil {
		var err error
		payload, err = json.Marshal(body)
		if err != nil {
			return err
		}
	}
	resp, err := c.doWithAuthRetry(ctx, c.http, func(tok string) (*http.Request, error) {
		var bodyReader io.Reader
		if payload != nil {
			bodyReader = bytes.NewReader(payload)
		}
		req, err := http.NewRequestWithContext(ctx, method, c.baseURL+path, bodyReader)
		if err != nil {
			return nil, err
		}
		if payload != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		return req, nil
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if !statusAllowed(resp.StatusCode, okStatuses) {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		msg := string(bytes.TrimSpace(raw))
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			return &AuthError{Status: resp.StatusCode, Op: op, Body: msg}
		}
		return fmt.Errorf("%s status %d: %s", op, resp.StatusCode, msg)
	}
	return readAndDecodeBody(ctx, resp.Body, out, op)
}

func statusAllowed(code int, allowed []int) bool {
	for _, ok := range allowed {
		if code == ok {
			return true
		}
	}
	return false
}

// Health calls GET /healthz.
func (c *Client) Health(ctx context.Context) (HealthResponse, error) {
	return doJSONTyped[HealthResponse](ctx, c, http.MethodGet, "/healthz", nil, "healthz", http.StatusOK)
}

// WhoAmI calls GET /api/whoami.
func (c *Client) WhoAmI(ctx context.Context) (WhoAmIResponse, error) {
	return doJSONTyped[WhoAmIResponse](ctx, c, http.MethodGet, "/api/whoami", nil, "whoami", http.StatusOK)
}

// PublishEvent calls POST /api/events, ensuring a client-generated ID/TS/schema_version
// so callers that retry on transient errors benefit from JetStream Msg-Id deduplication.
func (c *Client) PublishEvent(ctx context.Context, env *bus.Envelope) (PublishResponse, error) {
	if env != nil {
		env.FillDefaults(time.Now())
	}
	return doJSONTyped[PublishResponse](ctx, c, http.MethodPost, "/api/events", env, "publish event", http.StatusAccepted, http.StatusOK)
}

// StreamSSE subscribes to GET /api/stream starting strictly after sinceSeq.
// It uses a timeout-free HTTP client so callers control lifetime via ctx.
// Returning done=true from onEvent stops the stream cleanly with nil error.
func (c *Client) StreamSSE(
	ctx context.Context,
	sinceSeq uint64,
	onEvent func(seq uint64, raw json.RawMessage) (done bool, err error),
) error {
	reqURL := c.baseURL + "/api/stream?since_seq=" + strconv.FormatUint(sinceSeq, 10)
	streamHTTP := &http.Client{}
	resp, err := c.doWithAuthRetry(ctx, streamHTTP, func(tok string) (*http.Request, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, reqURL, nil)
		if err != nil {
			return nil, err
		}
		req.Header.Set("Accept", "text/event-stream")
		if tok != "" {
			req.Header.Set("Authorization", "Bearer "+tok)
		}
		return req, nil
	})
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return &AuthError{Status: resp.StatusCode, Op: "stream", Body: string(bytes.TrimSpace(raw))}
	}
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		return fmt.Errorf("stream status %d: %s", resp.StatusCode, bytes.TrimSpace(raw))
	}
	return scanSSEStream(resp.Body, onEvent)
}

type sseAccumulator struct {
	seq       uint64
	eventName string
	data      strings.Builder
}

func (a *sseAccumulator) feed(line string, onEvent func(seq uint64, raw json.RawMessage) (bool, error)) (bool, error) {
	if line == "" {
		evName, evSeq := a.eventName, a.seq
		a.eventName, a.seq = "", 0
		if a.data.Len() == 0 {
			return false, nil
		}
		raw := json.RawMessage(a.data.String())
		a.data.Reset()
		if evName != "" && evName != "msg" {
			return false, nil
		}
		return onEvent(evSeq, raw)
	}
	switch {
	case strings.HasPrefix(line, "event:"):
		a.eventName = strings.TrimSpace(line[6:])
	case strings.HasPrefix(line, "id:"):
		if v, err := strconv.ParseUint(strings.TrimSpace(line[3:]), 10, 64); err == nil {
			a.seq = v
		}
	case strings.HasPrefix(line, "data:"):
		a.data.WriteString(strings.TrimSpace(line[5:]))
	}
	return false, nil
}

func scanSSEStream(r io.Reader, onEvent func(seq uint64, raw json.RawMessage) (done bool, err error)) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)
	var acc sseAccumulator
	for scanner.Scan() {
		if done, err := acc.feed(scanner.Text(), onEvent); done || err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	_, err := acc.feed("", onEvent)
	return err
}

// PullInbox calls GET /api/inbox.
func (c *Client) PullInbox(ctx context.Context, query InboxQuery) (InboxResponse, error) {
	var out InboxResponse
	q := url.Values{}
	if query.Team != "" {
		q.Set("team", query.Team)
		if query.Consumer != "" {
			q.Set("consumer", query.Consumer)
		}
	} else {
		q.Set("ws", query.WS)
		q.Set("agent", query.Agent)
	}
	if query.Max > 0 {
		q.Set("max", strconv.Itoa(query.Max))
	}
	if query.Wait > 0 {
		q.Set("wait", query.Wait.String())
	}
	if query.AutoAck {
		q.Set("auto_ack", "true")
	} else {
		q.Set("auto_ack", "false")
	}
	if query.DeliverNew {
		q.Set("deliver_new", "true")
	}
	err := c.doJSON(ctx, http.MethodGet, "/api/inbox?"+q.Encode(), nil, &out, "inbox pull", http.StatusOK)
	return out, err
}

// Ack calls POST /api/inbox/ack with action "ack", "nak", or "in_progress".
func (c *Client) Ack(ctx context.Context, ackToken, action string) (InboxAckResponse, error) {
	return doJSONTyped[InboxAckResponse](ctx, c, http.MethodPost, "/api/inbox/ack",
		api.InboxAckRequest{AckToken: ackToken, Action: action}, "inbox "+action, http.StatusOK)
}
