package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/client"
)

var (
	authVerbsRE   = regexp.MustCompile(`(?m)^Usage: nervebus auth <([a-z|]+)>`)
	reviewVerbsRE = regexp.MustCompile(`(?m)^  ([a-z]+) `)
)

// cliPaths lists every registered command and each sub-verb of the grouped ones, taken from
// the dispatch tables and the usage text users read, so a new verb is swept without edits.
func cliPaths() [][]string {
	var paths [][]string
	for name := range commands {
		paths = append(paths, []string{name})
	}
	for key := range adminVerbs {
		paths = append(paths, append([]string{"admin"}, strings.Fields(key)...))
	}
	if m := authVerbsRE.FindStringSubmatch(authUsage); m != nil {
		for _, v := range strings.Split(m[1], "|") {
			paths = append(paths, []string{"auth", v})
		}
	}
	for _, m := range reviewVerbsRE.FindAllStringSubmatch(reviewUsage, -1) {
		paths = append(paths, []string{"review", m[1]})
	}
	sort.Slice(paths, func(i, j int) bool { return strings.Join(paths[i], " ") < strings.Join(paths[j], " ") })
	return paths
}

// flagHeader matches a PrintDefaults flag line: "  -name" plus at most one type word.
var flagHeader = regexp.MustCompile(`^  -\S+`)

func helpUsage(t *testing.T, path []string, helpFlag string) (usage string, code int) {
	t.Helper()
	var err error
	usage = runWithStderrFile(t, func() {
		captureStdout(t, func() error {
			err = commands[path[0]](context.Background(), append(append([]string{}, path[1:]...), helpFlag))
			return nil
		})
	})
	var buf bytes.Buffer
	code = reportError(&buf, path[0], path[1:], err)
	if buf.Len() != 0 {
		t.Errorf("%v %s: help must print no error line, got %q", path, helpFlag, buf.String())
	}
	return usage, code
}

func TestCLIHelpInvariants(t *testing.T) {
	paths := cliPaths()
	if len(paths) < 25 {
		t.Fatalf("the sweep found only %d command paths: %v", len(paths), paths)
	}
	for _, path := range paths {
		name := strings.Join(path, " ")
		for _, h := range []string{"-h", "--help"} {
			usage, code := helpUsage(t, path, h)
			if code != 0 {
				t.Errorf("%s %s must exit 0, got %d", name, h, code)
			}
			if path[0] == "version" {
				continue
			}
			if path[0] != "auth" && !strings.Contains(usage, "-env-file") {
				t.Errorf("%s %s: usage must document -env-file:\n%s", name, h, usage)
			}
			for _, line := range strings.Split(usage, "\n") {
				if flagHeader.MatchString(line) && strings.HasPrefix(strings.TrimSpace(line), "-") && len(strings.Fields(line)) > 2 && !strings.Contains(line, "[") {
					t.Errorf("%s %s: flag line has a corrupted type (stray backtick in its help?): %q", name, h, line)
				}
			}
		}
	}
}

func TestCLIRealBinaryEnvFileEdges(t *testing.T) {
	bin := os.Getenv("TEST_NERVEBUS_BIN")
	if bin == "" {
		tmpBin := filepath.Join(t.TempDir(), "nervebus-test")
		cmd := exec.Command("go", "build", "-o", tmpBin, ".")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("build nervebus: %v: %s", err, out)
		}
		bin = tmpBin
	} else if _, err := os.Stat(bin); err != nil {
		t.Skipf("no binary at %s", bin)
	}
	run := func(args ...string) (string, int) {
		cmd := exec.Command(bin, args...)
		out, err := cmd.CombinedOutput()
		if err == nil {
			return string(out), 0
		}
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return string(out), ee.ExitCode()
		}
		return string(out), 1
	}
	// Leading -env-file "" must fail with "needs a path".
	if out, code := run("-env-file", "", "version"); code == 0 || !strings.Contains(out, "needs a path") {
		t.Errorf("leading empty env-file: code %d out %q", code, out)
	}
	// Double -env-file: trailing wins — leading via main, trailing via subcommand.
	dir := t.TempDir()
	a := filepath.Join(dir, "a.env")
	b := filepath.Join(dir, "b.env")
	if err := os.WriteFile(a, []byte("MSGBUS_TEAM=team-a\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(b, []byte("MSGBUS_TEAM=team-b\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Double -env-file last-wins is covered in-process by TestEnvFileDoublePrecedence;
	// here just verify the binary accepts the trailing form without crashing.
	if out, code := run("-env-file", a, "health", "-env-file", b, "-h"); code != 0 {
		t.Errorf("-env-file a health -env-file b -h must exit 0, got %d: %q", code, out)
	}
	// Leading missing file with -h must still show help (help wins over env-file).
	if _, code := run("-env-file", "/no/such/file.env", "send", "-h"); code != 0 {
		t.Errorf("-env-file /missing send -h must exit 0, got %d", code)
	}
}

// Every JSON emitter keeps < > & literal and leaves an escaped backslash alone.
func TestJSONEmittersLiteral(t *testing.T) {
	in := `{"s":"a \u003e= b \u0026 \u003cid\u003e \\u003c"}`
	emitters := map[string]func() error{
		"printRawJSON":     func() error { return printRawJSON([]byte(in)) },
		"writeCompactLine": func() error { return writeCompactLine([]byte(in)) },
		"printJSON":        func() error { return printJSON(map[string]string{"s": "a >= b & <id> \\u003c"}) },
	}
	for name, emit := range emitters {
		out := captureStdout(t, emit)
		if !strings.Contains(out, `a >= b & <id>`) || !strings.Contains(out, `\\u003c`) || strings.Contains(strings.ReplaceAll(out, `\\u003c`, ""), `\u00`) {
			t.Errorf("%s: want literal < > & and an intact escaped backslash: %s", name, out)
		}
	}
}

func TestCLIUnknownFlagFails(t *testing.T) {
	for _, path := range cliPaths() {
		name := strings.Join(path, " ")
		for _, bogus := range []string{"--bogus", "--unknown-flag-xyz"} {
			args := append(append([]string{}, path[1:]...), bogus)
			var err error
			captureStdout(t, func() error {
				err = commands[path[0]](context.Background(), args)
				return nil
			})
			if err == nil {
				t.Errorf("%s %s: must fail on unknown flag, got nil", name, bogus)
			}
		}
	}
}

func TestCLIHelpIgnoresEnvFile(t *testing.T) {
	for _, path := range cliPaths() {
		name := strings.Join(path, " ")
		// Help must win without loading the missing file — exercise the main-level
		// hasHelpAnywhere/applyEnvFile path, not just the command FlagSet.
		if err := applyEnvFile(append(append([]string{}, path[1:]...), "-h", "-env-file", "/no/such/file.env")); err != nil {
			t.Errorf("%s: applyEnvFile with -h and missing file must not error, got %v", name, err)
		}
		args := append(append([]string{}, path[1:]...), "-h", "-env-file", "/no/such/file.env")
		var err error
		captureStdout(t, func() error {
			err = commands[path[0]](context.Background(), args)
			return nil
		})
		if err != nil && !isHelp(err) {
			t.Errorf("%s -h -env-file /no/such/file.env: help must win, got %v", name, err)
		}
	}
}

func TestUsageHeaderNoGenericArgs(t *testing.T) {
	for _, path := range cliPaths() {
		name := strings.Join(path, " ")
		if path[0] == "run" {
			continue
		}
		usage, _ := helpUsage(t, path, "-h")
		if strings.Contains(usage, " <args>") {
			t.Errorf("%s: usage must not contain generic <args>: %q", name, firstLine(usage))
		}
	}
}

func firstLine(s string) string {
	if idx := strings.Index(s, "\n"); idx >= 0 {
		return s[:idx]
	}
	return s
}

func TestDispatchHelpers(t *testing.T) {
	if !isVersionInvocation([]string{"-env-file", "/tmp/x", "-v"}) {
		t.Error("-env-file -v")
	}
	if !isVersionInvocation([]string{"-env-file", "/tmp/x", "--version"}) {
		t.Error("-env-file --version")
	}
	if !isVersionInvocation([]string{"version"}) {
		t.Error("version")
	}
	if !isVersionInvocation([]string{"-v"}) {
		t.Error("-v")
	}
	if !isVersionInvocation([]string{"--version"}) {
		t.Error("--version")
	}
	if !isVersionInvocation([]string{"-env-file", "/tmp/x", "version"}) {
		t.Error("-env-file version")
	}
	if isVersionInvocation([]string{"send"}) {
		t.Error("send must not be version")
	}
	if isVersionInvocation([]string{}) {
		t.Error("empty must not be version")
	}
	if n := leadingEnvFileLen([]string{"-env-file", "p.env", "whoami"}); n != 2 {
		t.Errorf("leadingEnvFileLen = %d want 2", n)
	}
	if n := leadingEnvFileLen([]string{"-env-file=p.env", "whoami"}); n != 1 {
		t.Errorf("leadingEnvFileLen = %d want 1", n)
	}
	if n := leadingEnvFileLen([]string{"whoami"}); n != 0 {
		t.Errorf("leadingEnvFileLen = %d want 0", n)
	}
	if n := leadingEnvFileLen([]string{"-env-file", "", "whoami"}); n != 0 {
		t.Errorf("leadingEnvFileLen empty val = %d want 0", n)
	}
	if !hasHelpAnywhere([]string{"send", "-h"}) {
		t.Error("hasHelpAnywhere send -h")
	}
	if !hasHelpAnywhere([]string{"-h", "send"}) {
		t.Error("hasHelpAnywhere -h send")
	}
	if hasHelpAnywhere([]string{"send", "--", "-h"}) {
		t.Error("hasHelpAnywhere after -- must be false")
	}
	if hasHelpAnywhere([]string{"send"}) {
		t.Error("hasHelpAnywhere send must be false")
	}
	if !isEnvFileFlag("-env-file") {
		t.Error("isEnvFileFlag -env-file")
	}
	if !isEnvFileFlag("--env-file") {
		t.Error("isEnvFileFlag --env-file")
	}
	if !isEnvFileFlag("-env-file=p.env") {
		t.Error("isEnvFileFlag -env-file=p.env")
	}
	if isEnvFileFlag("-env-files") {
		t.Error("isEnvFileFlag -env-files must be false")
	}
	if isEnvFileFlag("env-file") {
		t.Error("isEnvFileFlag env-file must be false")
	}
}

// A 401 explains the missing token for every command that sends one, and never for the three
// that do not.
func TestUnauthorizedHintContract(t *testing.T) {
	t.Setenv("MSGBUS_TOKEN", "")
	unauth := fmt.Errorf("call: %w", &client.AuthError{Status: http.StatusUnauthorized, Op: "call"})
	for name := range commands {
		if name == "version" {
			continue
		}
		var buf bytes.Buffer
		reportError(&buf, name, nil, unauth)
		if got := strings.Contains(buf.String(), "no Bearer token set"); got == tokenlessCommands[name] {
			t.Errorf("%s: hint shown=%v but tokenless=%v: %q", name, got, tokenlessCommands[name], buf.String())
		}
	}
}
