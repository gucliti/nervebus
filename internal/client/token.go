package client

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"
)

const maxTokenFileBytes = 4096

// AuthError is returned for HTTP 401/403 responses and wraps ErrAuthFailed.
type AuthError struct {
	Status int
	Op     string
	Body   string
}

func (e *AuthError) Error() string {
	return fmt.Sprintf("%s status %d: %s", e.Op, e.Status, e.Body)
}

func (e *AuthError) Unwrap() error { return ErrAuthFailed }

// ValidateToken rejects ASCII control characters (including CR, LF, and NUL) in Bearer tokens.
func ValidateToken(tok string) error {
	for _, r := range tok {
		if r < 0x20 || r == 0x7f {
			return fmt.Errorf("token contains invalid control character")
		}
	}
	return nil
}

// ReadTokenFile reopens path (following symlinks for K8s secret swaps), verifies
// it is a regular file within 4 KiB, trims whitespace, and rejects empty or
// control-character tokens.
func ReadTokenFile(path string) (string, error) {
	// Stat before Open (follows symlinks) so FIFOs/devices fail fast instead of blocking on Open.
	pre, err := os.Stat(path)
	if err != nil {
		return "", fmt.Errorf("stat token file: %w", err)
	}
	if !pre.Mode().IsRegular() {
		return "", fmt.Errorf("token file must be a regular file")
	}
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("read token file: %w", err)
	}
	defer func() { _ = f.Close() }()

	info, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("stat token file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("token file must be a regular file")
	}
	if info.Size() > maxTokenFileBytes {
		return "", fmt.Errorf("token file exceeds %d bytes", maxTokenFileBytes)
	}
	data, err := io.ReadAll(io.LimitReader(f, maxTokenFileBytes+1))
	if err != nil {
		return "", fmt.Errorf("read token file: %w", err)
	}
	if len(data) > maxTokenFileBytes {
		return "", fmt.Errorf("token file exceeds %d bytes", maxTokenFileBytes)
	}
	tok := strings.TrimSpace(string(data))
	if tok == "" {
		return "", fmt.Errorf("token file is empty")
	}
	if err := ValidateToken(tok); err != nil {
		return "", err
	}
	return strings.TrimSpace(tok), nil
}

// ResolveTokenSource resolves Bearer credentials with precedence:
// explicit -token flag > -token-file > MSGBUS_TOKEN environment variable.
func ResolveTokenSource(fs *flag.FlagSet, token, tokenFile string) (staticTok, file string) {
	explicitToken := false
	if fs != nil {
		fs.Visit(func(f *flag.Flag) {
			if f.Name == "token" {
				explicitToken = true
			}
		})
	}
	if explicitToken {
		return token, ""
	}
	if tokenFile != "" {
		return "", tokenFile
	}
	return os.Getenv("MSGBUS_TOKEN"), ""
}

// NewFromTokenFlags constructs a Client using ResolveTokenSource precedence.
func NewFromTokenFlags(baseURL string, fs *flag.FlagSet, token, tokenFile string, timeout time.Duration) (*Client, error) {
	staticTok, tokFile := ResolveTokenSource(fs, token, tokenFile)
	if tokFile != "" {
		return NewWithTokenFile(baseURL, tokFile, timeout)
	}
	if err := ValidateToken(staticTok); err != nil {
		return nil, err
	}
	return New(baseURL, staticTok, timeout), nil
}

func (c *Client) readTokenFn(path string) (string, error) {
	if c.readToken != nil {
		return c.readToken(path)
	}
	return ReadTokenFile(path)
}

// ErrTokenReload marks a failed or partial token file read after a 401. The cached token is
// kept, so the failure is transient: the next attempt reads the file again.
var ErrTokenReload = errors.New("token file reload failed")

// TokenReloadError carries the read or parse failure behind ErrTokenReload.
type TokenReloadError struct{ Err error }

func (e *TokenReloadError) Error() string { return "token file reload failed: " + e.Err.Error() }
func (e *TokenReloadError) Unwrap() []error {
	return []error{ErrTokenReload, e.Err}
}

// HasTokenFile reports whether the client re-reads a token file on 401.
func (c *Client) HasTokenFile() bool { return c.tokenFile != "" }

// reloadToken re-reads the token file after a 401 made with used. The file is the source of
// truth at the moment of the 401, so there is no time-based suppression. Calls are serialized:
// a caller that finds the cached token already replaced by another goroutine just uses it.
// It returns a token to retry with, or "" when the file holds nothing new.
func (c *Client) reloadToken(used string) (string, error) {
	if c.tokenFile == "" {
		return "", nil
	}
	c.reloadMu.Lock()
	defer c.reloadMu.Unlock()
	if cur := c.Token(); cur != used && cur != "" {
		return cur, nil
	}
	next, err := c.readTokenFn(c.tokenFile)
	if err != nil {
		return "", &TokenReloadError{Err: err}
	}
	if next == "" || next == used {
		return "", nil
	}
	c.token.Store(next)
	return next, nil
}

// doWithAuthRetry sends the request; on 401 with a token file it reloads and retries once
// with a freshly built request (same method, headers and replayable body).
func (c *Client) doWithAuthRetry(
	ctx context.Context,
	httpCli *http.Client,
	makeReq func(tok string) (*http.Request, error),
) (*http.Response, error) {
	used := c.Token()
	req, err := makeReq(used)
	if err != nil {
		return nil, err
	}
	resp, err := httpCli.Do(req)
	if err != nil || resp.StatusCode != http.StatusUnauthorized {
		return resp, err
	}
	next, rerr := c.reloadToken(used)
	if rerr != nil {
		drainClose(resp)
		return nil, rerr
	}
	if next == "" {
		return resp, nil
	}
	drainClose(resp)
	retryReq, err := makeReq(next)
	if err != nil {
		return nil, err
	}
	return httpCli.Do(retryReq)
}

func drainClose(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	_ = resp.Body.Close()
}
