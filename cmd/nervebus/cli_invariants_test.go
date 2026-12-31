package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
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
