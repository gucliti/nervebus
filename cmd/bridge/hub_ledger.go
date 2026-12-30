package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

type ledgerRec struct {
	Op    string `json:"op"` // own, ack, re, rel
	ID    string `json:"id"`
	Owner string `json:"owner,omitempty"`
	Seq   uint64 `json:"seq,omitempty"`
	K     string `json:"k,omitempty"`
}

type commitReq struct {
	recs []ledgerRec
	done chan error
}

// ledger is an append-only file with group-committed fsync: records are buffered and all
// pending groups are written and fdatasync'd together before any waiter is released.
// Queue ownership is the only durable hub state written here; direct/broadcast cursors
// use the lazy checkpoint path instead.
type ledger struct {
	ch      chan commitReq
	f       *os.File
	window  time.Duration
	timer   *time.Timer // group-window timer, owned by run()
	fsyncs  atomic.Int64
	batches atomic.Int64
	records atomic.Int64
	bytes   atomic.Int64
	nanos   atomic.Int64
	maxNs   atomic.Int64
	maxRecs atomic.Int64

	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	closeErr  error
}

func openLedger(path string, window time.Duration) (*ledger, error) {
	if path == "" {
		return nil, errors.New("hub ledger path is required")
	}
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR|os.O_APPEND, 0o600)
	if err != nil {
		return nil, err
	}
	if window <= 0 {
		window = 1500 * time.Microsecond
	}
	l := &ledger{
		ch: make(chan commitReq, 256), f: f, window: window,
		stop: make(chan struct{}), done: make(chan struct{}),
	}
	go l.run()
	return l, nil
}

// commit blocks until the records are written and fsync'd together with any other
// commits that arrive in the same group.
func (l *ledger) commit(recs []ledgerRec) error {
	if len(recs) == 0 {
		return nil
	}
	done := make(chan error, 1)
	select {
	case l.ch <- commitReq{recs: recs, done: done}:
	case <-l.done:
		return errors.New("ledger closed")
	}
	select {
	case err := <-done:
		return err
	case <-l.done:
		return errors.New("ledger closed")
	}
}

func (l *ledger) run() {
	defer close(l.done)
	for {
		var first commitReq
		select {
		case <-l.stop:
			return
		case first = <-l.ch:
		}
		batch, nrec, stopped := l.collectBatch(first)
		if stopped {
			return
		}
		l.flushBatch(batch, nrec)
	}
}

func (l *ledger) collectBatch(first commitReq) ([]commitReq, int, bool) {
	batch := []commitReq{first}
	nrec := len(first.recs)
	// group window: collect concurrent commits for a short slice of time. The timer is
	// reused across batches (stopped and drained before Reset) instead of spinning on sleep.
	if l.timer == nil {
		l.timer = time.NewTimer(l.window)
	} else {
		if !l.timer.Stop() {
			select {
			case <-l.timer.C:
			default:
			}
		}
		l.timer.Reset(l.window)
	}
	for nrec < 4000 {
		select {
		case <-l.stop:
			return nil, 0, true
		case r := <-l.ch:
			batch = append(batch, r)
			nrec += len(r.recs)
		case <-l.timer.C:
			return batch, nrec, false
		}
	}
	return batch, nrec, false
}

func encodeLedgerBatch(batch []commitReq) []byte {
	var buf bytes.Buffer
	for _, r := range batch {
		for _, rec := range r.recs {
			b, _ := json.Marshal(rec)
			buf.Write(b)
			buf.WriteByte('\n')
		}
	}
	return buf.Bytes()
}

func (l *ledger) flushBatch(batch []commitReq, nrec int) {
	raw := encodeLedgerBatch(batch)
	t0 := time.Now()
	_, err := l.f.Write(raw)
	if err == nil {
		err = syscall.Fdatasync(int(l.f.Fd()))
	}
	l.recordBatchStats(len(batch), nrec, len(raw), time.Since(t0))
	for _, r := range batch {
		r.done <- err
	}
}

func (l *ledger) recordBatchStats(batches, nrec, nbytes int, d time.Duration) {
	l.fsyncs.Add(1)
	l.batches.Add(int64(batches))
	l.records.Add(int64(nrec))
	l.bytes.Add(int64(nbytes))
	l.nanos.Add(int64(d))
	if int64(d) > l.maxNs.Load() {
		l.maxNs.Store(int64(d))
	}
	if int64(nrec) > l.maxRecs.Load() {
		l.maxRecs.Store(int64(nrec))
	}
}

// Close stops the group-commit goroutine and releases the ledger file.
func (l *ledger) Close() error {
	l.closeOnce.Do(func() {
		close(l.stop)
		<-l.done
		l.closeErr = l.f.Close()
	})
	return l.closeErr
}
