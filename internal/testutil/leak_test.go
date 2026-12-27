package testutil

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"
)

const leakChildEnv = "TESTUTIL_LEAK_CHILD"

// TestCheckGoroutineLeaks leaks one goroutine in a child process, so the parent stays clean
// under -count=N.
func TestCheckGoroutineLeaks(t *testing.T) {
	if os.Getenv(leakChildEnv) == "1" {
		go func(ch chan int) { <-ch }(make(chan int)) // only this goroutine holds ch
		fmt.Print(CheckGoroutineLeaks())
		return
	}
	if err := CheckGoroutineLeaks(); err != nil {
		t.Fatalf("clean process reported: %v", err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestCheckGoroutineLeaks$")
	cmd.Env = append(os.Environ(), leakChildEnv+"=1")
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("child: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "1 leaked goroutine") || !strings.Contains(string(out), "TestCheckGoroutineLeaks.func1") {
		t.Fatalf("leak not reported:\n%s", out)
	}
}
