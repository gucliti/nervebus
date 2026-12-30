package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/gucliti/nervebus/internal/api"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/runner"
)

const (
	streamBackoffInitial = 250 * time.Millisecond
	streamBackoffCap     = 5 * time.Second
)

// permanentStreamError marks local failures (decode, stdout) that reconnecting cannot fix.
type permanentStreamError struct{ err error }

func (e *permanentStreamError) Error() string { return e.err.Error() }

func permanentStream(err error) error {
	if err == nil {
		return nil
	}
	return &permanentStreamError{err: err}
}

// nextCursorOnReset returns the since_seq to resume from after a reset frame.
// The result may be lower than the previous cursor.
func nextCursorOnReset(ev api.StreamResetEvent) uint64 {
	if ev.FirstSeq > 0 {
		return ev.FirstSeq - 1
	}
	return 0
}

// isRetryableStreamErr reports whether a finished stream attempt should be retried.
// A nil error means the server closed the stream (EOF) and is retryable.
func isRetryableStreamErr(err error) bool { return streamErrRetryable(err, false) }

// streamErrRetryable is isRetryableStreamErr with the token-file policy: when the client
// re-reads a token file, a 401 (the file may be mid-rotation) and a failed file read are
// retried with the follower's bounded backoff. A static token's 401 and every 403 stay fatal.
func streamErrRetryable(err error, tokenFile bool) bool {
	if err == nil {
		return true
	}
	var perm *permanentStreamError
	if errors.As(err, &perm) {
		return false
	}
	if tokenFile {
		var ae *client.AuthError
		if errors.Is(err, client.ErrTokenReload) || (errors.As(err, &ae) && ae.Status == http.StatusUnauthorized) {
			return true
		}
	}
	if errors.Is(err, client.ErrAuthFailed) {
		return false
	}
	var se *client.HTTPStatusError
	if errors.As(err, &se) {
		return se.Status >= 500 || se.Status == 429
	}
	return true
}

// streamFollower tracks the resume cursor across reconnects of GET /api/stream.
type streamFollower struct {
	cli     *client.Client
	initial client.StreamCursor
	seq     uint64
	have    bool
	// reconnects counts stream attempts that ended and were retried; resets counts reset
	// frames. Either means the store may have been recreated while following.
	reconnects int
	resets     int
}

func newStreamFollower(cli *client.Client, initial client.StreamCursor) *streamFollower {
	f := &streamFollower{cli: cli, initial: initial}
	if initial.SinceSeq != nil {
		f.seq, f.have = *initial.SinceSeq, true
	}
	return f
}

// cursor returns since_seq once a position is known, otherwise the initial cursor.
func (s *streamFollower) cursor() client.StreamCursor {
	if !s.have {
		return s.initial
	}
	v := s.seq
	return client.StreamCursor{SinceSeq: &v}
}

// observe updates the resume position from a frame before any caller filtering.
func (s *streamFollower) observe(f client.StreamFrame) (*api.StreamResetEvent, error) {
	switch f.Event {
	case "msg":
		if f.Seq > 0 && (!s.have || f.Seq > s.seq) {
			s.seq, s.have = f.Seq, true
		}
	case "reset":
		var ev api.StreamResetEvent
		if err := json.Unmarshal(f.Data, &ev); err != nil {
			return nil, permanentStream(fmt.Errorf("decode reset frame: %w", err))
		}
		s.seq, s.have = nextCursorOnReset(ev), true
		s.resets++
		return &ev, nil
	}
	return nil, nil
}

// run streams frames, reconnecting with backoff until handle returns done,
// a non-retryable error occurs, or ctx ends (returns ctx.Err()).
// handle receives the decoded reset event for reset frames, else nil.
func (s *streamFollower) run(ctx context.Context, handle func(client.StreamFrame, *api.StreamResetEvent) (bool, error)) error {
	backoff := streamBackoffInitial
	for {
		finished := false
		err := s.cli.StreamSSEFrames(ctx, s.cursor(), func(f client.StreamFrame) (bool, error) {
			backoff = streamBackoffInitial
			reset, err := s.observe(f)
			if err != nil {
				return false, err
			}
			done, err := handle(f, reset)
			finished = done
			return done, err
		})
		if finished && err == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if !streamErrRetryable(err, s.cli.HasTokenFile()) {
			return err
		}
		s.reconnects++
		if !runner.SleepCtx(ctx, backoff) {
			return ctx.Err()
		}
		backoff = min(backoff*2, streamBackoffCap)
	}
}
