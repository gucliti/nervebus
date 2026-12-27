package testutil

import (
	"bytes"
	"fmt"
	"os"
	"runtime/pprof"
	"strings"
)

// CheckGoroutineLeaks reports goroutines the runtime proves leaked: blocked forever on a
// channel or lock that no live goroutine can reach. It uses the goroutineleak profile, which
// runs a GC to decide, so a goroutine that is merely slow to exit is never reported.
func CheckGoroutineLeaks() error {
	p := pprof.Lookup("goroutineleak")
	if p == nil {
		return nil // runtime without the profile: nothing to check
	}
	var b bytes.Buffer
	if err := p.WriteTo(&b, 1); err != nil {
		return fmt.Errorf("goroutineleak profile: %w", err)
	}
	// The detection runs inside WriteTo, so the count comes from the profile it wrote.
	var n int
	if _, err := fmt.Sscanf(b.String(), "goroutineleak profile: total %d", &n); err != nil {
		return fmt.Errorf("goroutineleak profile header: %w", err)
	}
	if n == 0 {
		return nil
	}
	return fmt.Errorf("%d leaked goroutine(s):\n%s", n, strings.TrimSpace(b.String()))
}

// LeakCheckedExit runs the leak check after the tests passed and exits: a leak turns a
// passing run into a failure, a failing run keeps its own code.
func LeakCheckedExit(code int) {
	if code == 0 {
		if err := CheckGoroutineLeaks(); err != nil {
			fmt.Fprintln(os.Stderr, "FAIL:", err)
			code = 1
		}
	}
	os.Exit(code)
}
