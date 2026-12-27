package main

import (
	"bufio"
	"fmt"
	"net"
	"net/http"
	"sort"
	"strings"
	"sync"
	"time"
)

// histogram buckets for nervebus_http_request_duration_seconds.
var httpDurationBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

// Long-lived and probe routes whose durations would skew latency buckets.
var httpHistogramExcluded = map[string]bool{
	"GET /api/stream": true,
	"GET /hub/agent":  true,
	"GET /healthz":    true,
	"/metrics":        true,
}

type httpCodeCount struct {
	route string
	code  int
}

type httpHistState struct {
	buckets []uint64 // cumulative counts per upper bound
	sum     float64
	count   uint64
}

type httpMetrics struct {
	mu       sync.Mutex
	requests map[httpCodeCount]uint64
	hist     map[string]*httpHistState
}

func (m *httpMetrics) observe(route string, code int, d time.Duration) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.requests == nil {
		m.requests = make(map[httpCodeCount]uint64)
		m.hist = make(map[string]*httpHistState)
	}
	m.requests[httpCodeCount{route: route, code: code}]++
	if httpHistogramExcluded[route] {
		return
	}
	h := m.hist[route]
	if h == nil {
		h = &httpHistState{buckets: make([]uint64, len(httpDurationBuckets))}
		m.hist[route] = h
	}
	secs := d.Seconds()
	for i, ub := range httpDurationBuckets {
		if secs <= ub {
			h.buckets[i]++
		}
	}
	h.sum += secs
	h.count++
}

func (m *httpMetrics) writeProm(b *strings.Builder) {
	m.mu.Lock()
	defer m.mu.Unlock()
	b.WriteString("# HELP nervebus_http_requests_total HTTP requests by matched route pattern and status code.\n")
	b.WriteString("# TYPE nervebus_http_requests_total counter\n")
	keys := make([]httpCodeCount, 0, len(m.requests))
	for k := range m.requests {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].route != keys[j].route {
			return keys[i].route < keys[j].route
		}
		return keys[i].code < keys[j].code
	})
	for _, k := range keys {
		fmt.Fprintf(b, "nervebus_http_requests_total{route=\"%s\",code=\"%d\"} %d\n", escapePromLabel(k.route), k.code, m.requests[k])
	}
	b.WriteString("# HELP nervebus_http_request_duration_seconds HTTP request duration (excludes long-lived and probe routes).\n")
	b.WriteString("# TYPE nervebus_http_request_duration_seconds histogram\n")
	routes := make([]string, 0, len(m.hist))
	for r := range m.hist {
		routes = append(routes, r)
	}
	sort.Strings(routes)
	for _, r := range routes {
		h := m.hist[r]
		label := escapePromLabel(r)
		for i, ub := range httpDurationBuckets {
			fmt.Fprintf(b, "nervebus_http_request_duration_seconds_bucket{route=\"%s\",le=\"%g\"} %d\n", label, ub, h.buckets[i])
		}
		fmt.Fprintf(b, "nervebus_http_request_duration_seconds_bucket{route=\"%s\",le=\"+Inf\"} %d\n", label, h.count)
		fmt.Fprintf(b, "nervebus_http_request_duration_seconds_sum{route=\"%s\"} %g\n", label, h.sum)
		fmt.Fprintf(b, "nervebus_http_request_duration_seconds_count{route=\"%s\"} %d\n", label, h.count)
	}
}

func (m *bridgeMetrics) observeHTTP(route string, code int, d time.Duration) {
	if m == nil {
		return
	}
	m.http.observe(route, code, d)
}

// statusRecorder captures the response status for metrics while keeping the
// original ResponseWriter reachable (Unwrap for ResponseController) and
// forwarding Flush so SSE streaming keeps working.
type statusRecorder struct {
	http.ResponseWriter
	status int
}

func (r *statusRecorder) WriteHeader(code int) {
	if r.status == 0 {
		r.status = code
	}
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

func (r *statusRecorder) Unwrap() http.ResponseWriter { return r.ResponseWriter }

func (r *statusRecorder) Flush() {
	if f, ok := r.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

// Hijack lets GET /hub/agent take over the connection for its chunked NDJSON stream
// through the metrics wrapper.
func (r *statusRecorder) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hj, ok := r.ResponseWriter.(http.Hijacker)
	if !ok {
		return nil, nil, fmt.Errorf("hijack not supported")
	}
	return hj.Hijack()
}

// instrumentRoute records RED counters for one static route pattern (bounded labels).
func (s *Server) instrumentRoute(pattern string, next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		rec := &statusRecorder{ResponseWriter: w}
		next(rec, r)
		code := rec.status
		if code == 0 {
			code = http.StatusOK
		}
		s.metrics.observeHTTP(pattern, code, time.Since(start))
	}
}
