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

// ErrAuthFailed indicates a 401/403 response from bus-bridge. It is final for one-shot calls;
// a token-file stream follower still retries a 401 with backoff, while a static-token 401 and
// every 403 are not retryable.
var ErrAuthFailed = errors.New("authentication failed")

// Client talks to bus-bridge over plain HTTP/JSON.
type Client struct {
	baseURL   string
	token     atomic.Value // string
	tokenFile string
	http      *http.Client
	reloadMu  sync.Mutex
	readToken func(string) (string, error)
}

// noRedirect stops the client from following 3xx responses, so the Bearer token and
// POST body are never replayed to a redirect target. The 3xx surfaces as a status error.
func noRedirect(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }

// idleConnTimeout is below the bridge's 60s idle close, so the client drops an idle
// keep-alive connection before the server does and never reuses one the server has closed.
const idleConnTimeout = 45 * time.Second

func newTransport() *http.Transport {
	t := http.DefaultTransport.(*http.Transport).Clone()
	t.IdleConnTimeout = idleConnTimeout
	return t
}

// New creates a bridge HTTP client with a static Bearer token. Trailing slashes are trimmed from baseURL.
func New(baseURL, token string, timeout time.Duration) *Client {
	if timeout <= 0 {
		timeout = 45 * time.Second
	}
	c := &Client{
		baseURL: trimRightSlash(baseURL),
		http:    &http.Client{Timeout: timeout, CheckRedirect: noRedirect, Transport: newTransport()},
	}
	c.token.Store(token)
	return c
}

// NewWithTokenFile creates a bridge HTTP client that reads its initial Bearer
// token from tokenFile and reloads it on 401 responses.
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

// PresenceResponse is the GET /api/presence snapshot.
type PresenceResponse = api.PresenceResponse

// ProtocolMismatchWarning returns a non-empty warning when serverVersion differs
// from bus.ProtocolVersion. An omitted/zero version defaults to 1.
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

// Exceeds worst-case 50 * MaxMsgSize (3.2 MiB) even with 6x Go JSON HTML-escaping expansion (~19.2 MiB) + wrapper overhead.
// maxResponseBytes caps one response body; a var so tests can shrink it.
var maxResponseBytes int64 = 32 * 1024 * 1024

func readAndDecodeBody(ctx context.Context, body io.Reader, out any, op string) error {
	raw, err := io.ReadAll(io.LimitReader(body, maxResponseBytes+1))
	if err != nil {
		return fmt.Errorf("read %s response: %w", op, err)
	}
	if int64(len(raw)) > maxResponseBytes {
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
	defer func() { _ = resp.Body.Close() }()

	if !statusAllowed(resp.StatusCode, okStatuses) {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		msg := errorText(raw)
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

// Delivery calls GET /api/delivery/{eventID}: a read-only receipt for one routed delivery.
func (c *Client) Delivery(ctx context.Context, eventID string) (api.DeliveryResponse, error) {
	return doJSONTyped[api.DeliveryResponse](ctx, c, http.MethodGet, "/api/delivery/"+url.PathEscape(eventID), nil, "delivery", http.StatusOK)
}

// Presence calls GET /api/presence (in-memory liveness leases, scoped to the token's workspaces).
func (c *Client) Presence(ctx context.Context) (PresenceResponse, error) {
	res, err := doJSONTyped[PresenceResponse](ctx, c, http.MethodGet, "/api/presence", nil, "presence", http.StatusOK)
	if res.Agents == nil {
		res.Agents = []api.PresenceEntry{} // typed callers never see a nil list
	}
	return res, err
}

// PublishEvent calls POST /api/events, ensuring a client-generated ID/TS/schema_version
// so callers that retry on transient errors benefit from JetStream Msg-Id deduplication.
func (c *Client) PublishEvent(ctx context.Context, env *bus.Envelope) (PublishResponse, error) {
	if env != nil {
		env.FillDefaults(time.Now())
	}
	return doJSONTyped[PublishResponse](ctx, c, http.MethodPost, "/api/events", env, "publish event", http.StatusAccepted, http.StatusOK)
}

// StreamFrame is one decoded SSE frame from GET /api/stream.
type StreamFrame struct {
	// Event is the SSE event name: "msg" for envelopes, "reset" for a cursor reset frame.
	Event string
	// Seq is the SSE id: sequence number (0 for reset frames).
	Seq  uint64
	Data json.RawMessage
}

// errorText renders an error response body for a message. The bridge answers {"error":"..."}
// and Go escapes < > & inside it, so a body that is exactly one string field "error" is
// shown as that string; anything else is shown as received (trimmed).
func errorText(raw []byte) string {
	trimmed := bytes.TrimSpace(raw)
	var obj map[string]json.RawMessage
	if json.Unmarshal(trimmed, &obj) != nil || len(obj) != 1 {
		return string(trimmed)
	}
	var msg string
	if v, ok := obj["error"]; !ok || json.Unmarshal(v, &msg) != nil {
		return string(trimmed)
	}
	return msg
}

// HTTPStatusError is returned for unexpected non-200 HTTP responses that are
// not authentication failures (401/403 yield *AuthError).
type HTTPStatusError struct {
	Status int
	Op     string
	Body   string
}

func (e *HTTPStatusError) Error() string {
	return e.Op + " status " + strconv.Itoa(e.Status) + ": " + e.Body
}

// StreamCursor selects the starting point for GET /api/stream.
type StreamCursor struct {
	// SinceSeq requests events strictly after this stream sequence when set.
	SinceSeq *uint64
	// LastN requests the last N events when SinceSeq is nil (0 = server default).
	LastN uint64
}

// StreamSSE subscribes to GET /api/stream starting strictly after sinceSeq.
// It uses a timeout-free HTTP client so callers control lifetime via ctx.
// Returning done=true from onEvent stops the stream cleanly with nil error.
// Reset frames are ignored; use StreamSSEFrames to observe them.
func (c *Client) StreamSSE(
	ctx context.Context,
	sinceSeq uint64,
	onEvent func(seq uint64, raw json.RawMessage) (done bool, err error),
) error {
	cursor := StreamCursor{SinceSeq: &sinceSeq}
	return c.StreamSSEFrames(ctx, cursor, func(f StreamFrame) (bool, error) {
		if f.Event != "msg" {
			return false, nil
		}
		return onEvent(f.Seq, f.Data)
	})
}

// StreamSSEFrames opens GET /api/stream with cursor and delivers every frame
// ("msg" envelopes and "reset" cursor frames). It is read-only and never creates
// or touches durable consumers. Returning done=true stops the stream cleanly.
func (c *Client) StreamSSEFrames(
	ctx context.Context,
	cursor StreamCursor,
	onFrame func(StreamFrame) (done bool, err error),
) error {
	return c.withStream(ctx, cursor, func(r io.Reader) error { return scanSSEFrames(r, onFrame) })
}

func (c *Client) withStream(ctx context.Context, cursor StreamCursor, consume func(io.Reader) error) error {
	body, err := c.openStreamSSE(ctx, cursor)
	if err != nil {
		return err
	}
	defer func() { _ = body.Close() }()
	return consume(body)
}

func (c *Client) openStreamSSE(ctx context.Context, cursor StreamCursor) (io.ReadCloser, error) {
	if cursor.SinceSeq != nil && cursor.LastN > 0 {
		return nil, fmt.Errorf("use either since_seq or last_n, not both")
	}
	q := url.Values{}
	if cursor.SinceSeq != nil {
		q.Set("since_seq", strconv.FormatUint(*cursor.SinceSeq, 10))
	}
	if cursor.LastN > 0 {
		q.Set("last_n", strconv.FormatUint(cursor.LastN, 10))
	}
	reqURL := c.baseURL + "/api/stream"
	if encoded := q.Encode(); encoded != "" {
		reqURL += "?" + encoded
	}
	streamHTTP := &http.Client{CheckRedirect: noRedirect}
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
		return nil, err
	}
	if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		_ = resp.Body.Close()
		return nil, &AuthError{Status: resp.StatusCode, Op: "stream", Body: errorText(raw)}
	}
	if resp.StatusCode != http.StatusOK {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256))
		_ = resp.Body.Close()
		return nil, &HTTPStatusError{Status: resp.StatusCode, Op: "stream", Body: errorText(raw)}
	}
	return resp.Body, nil
}

type sseAccumulator struct {
	seq       uint64
	eventName string
	data      strings.Builder
}

func (a *sseAccumulator) feed(line string, onFrame func(StreamFrame) (bool, error)) (bool, error) {
	if line == "" {
		evName, evSeq := a.eventName, a.seq
		a.eventName, a.seq = "", 0
		if a.data.Len() == 0 {
			return false, nil
		}
		data := json.RawMessage(a.data.String())
		a.data.Reset()
		if evName == "" {
			evName = "msg"
		}
		return onFrame(StreamFrame{Event: evName, Seq: evSeq, Data: data})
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

func scanSSEFrames(r io.Reader, onFrame func(StreamFrame) (bool, error)) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 2*1024*1024)
	var acc sseAccumulator
	for scanner.Scan() {
		if done, err := acc.feed(scanner.Text(), onFrame); done || err != nil {
			return err
		}
	}
	if err := scanner.Err(); err != nil {
		return err
	}
	// Per the WHATWG SSE spec, a frame still buffered at EOF has no blank-line
	// terminator and is discarded rather than dispatched.
	return nil
}
