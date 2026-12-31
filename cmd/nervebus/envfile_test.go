package main

import (
	"context"
	"flag"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gucliti/nervebus/internal/client"
)

var envFileVars = []string{"MSGBUS_URL", "MSGBUS_TOKEN", "MSGBUS_TEAM", "MSGBUS_WS", "MSGBUS_AGENT"}

// clearEnvFileVars blanks the variables an env file may set; the cleanup restores them, also
// after applyEnvFile set one.
func clearEnvFileVars(t *testing.T) {
	t.Helper()
	for _, k := range envFileVars {
		t.Setenv(k, "")
	}
}

func TestParseEnvFile(t *testing.T) {
	in := strings.Join([]string{
		"# comment",
		"",
		"MSGBUS_URL=http://127.0.0.1:9",
		"export MSGBUS_TOKEN='tok with space'",
		`  MSGBUS_TEAM = "team-a"  `,
		"MSGBUS_WS=ws1 # inline note",
		"MSGBUS_AGENT=a#b",
		"UNRELATED=ignored",
		"MSGBUS_EVENT_ID=not-allowlisted",
		"MSGBUS_URL=http://last.example\r",
		"HOME_COPY=$HOME `id` $(id)",
	}, "\n")
	got, err := parseEnvFile(strings.NewReader(in))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"MSGBUS_URL": "http://last.example", "MSGBUS_TOKEN": "tok with space", "MSGBUS_TEAM": "team-a", "MSGBUS_WS": "ws1", "MSGBUS_AGENT": "a#b"}
	if len(got) != len(want) {
		t.Fatalf("got %v, want %v", got, want)
	}
	for k, v := range want {
		if got[k] != v {
			t.Errorf("%s = %q, want %q", k, got[k], v)
		}
	}
	lit, err := parseEnvFile(strings.NewReader("MSGBUS_TEAM=$HOME`id`$(id)"))
	if err != nil || lit["MSGBUS_TEAM"] != "$HOME`id`$(id)" {
		t.Fatalf("no expansion: %q %v", lit["MSGBUS_TEAM"], err)
	}
}

// A malformed line is named by number only: the line may hold a token.
func TestParseEnvFileErrors(t *testing.T) {
	for name, tc := range map[string]struct{ in, want string }{
		"no equals":     {"MSGBUS_TOKEN tok-SECRET1", "line 1: expected KEY=VALUE"},
		"empty key":     {"# c\n=tok-SECRET2", "line 2: expected KEY=VALUE"},
		"open quote":    {"MSGBUS_TOKEN=\"tok-SECRET3", "line 1: unterminated quote"},
		"mixed quote":   {"MSGBUS_TOKEN='tok-SECRET4\"", "line 1: unterminated quote"},
		"control chars": {"MSGBUS_TOKEN=tok-SECRET5\x01x", "line 1: value has a control"},
	} {
		_, err := parseEnvFile(strings.NewReader(tc.in))
		if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "SECRET") {
			t.Errorf("%s: err %v, want %q without the secret", name, err, tc.want)
		}
	}
}

func TestEnvFileArg(t *testing.T) {
	for name, tc := range map[string]struct {
		args  []string
		path  string
		found bool
	}{
		"space":          {[]string{"-team", "a", "-env-file", "p.env", "x"}, "p.env", true},
		"double dash":    {[]string{"--env-file", "p.env"}, "p.env", true},
		"equals":         {[]string{"-env-file=p.env"}, "p.env", true},
		"last wins":      {[]string{"-env-file", "a", "-env-file=b"}, "b", true},
		"none":           {[]string{"-team", "a", "hello"}, "", false},
		"stops at --":    {[]string{"-team", "a", "--", "-env-file", "p.env"}, "", false},
		"similar prefix": {[]string{"-env-files", "x"}, "", false},
	} {
		path, found, err := envFileArg(tc.args)
		if err != nil || path != tc.path || found != tc.found {
			t.Errorf("%s: got %q %v %v, want %q %v", name, path, found, err, tc.path, tc.found)
		}
	}
	for _, bad := range [][]string{{"-env-file"}, {"-env-file="}} {
		if _, _, err := envFileArg(bad); err == nil {
			t.Errorf("%v must need a path", bad)
		}
	}
}

// writeEnvFiles writes each name -> text pair into one temp dir and returns name -> path.
func writeEnvFiles(t *testing.T, texts map[string]string) map[string]string {
	t.Helper()
	dir, paths := t.TempDir(), map[string]string{}
	for name, text := range texts {
		paths[name] = filepath.Join(dir, name)
		if err := os.WriteFile(paths[name], []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	return paths
}

// resolved is what a command would use after applyEnvFile: the flag set, then its token source.
func resolved(t *testing.T, args []string) (o *commonOpts, token, tokenFile string) {
	t.Helper()
	if err := applyEnvFile(args); err != nil {
		t.Fatal(err)
	}
	fs := flag.NewFlagSet("x", flag.ContinueOnError)
	o = bindCommonFlags(fs)
	if err := fs.Parse(args); err != nil {
		t.Fatal(err)
	}
	token, tokenFile = client.ResolveTokenSource(fs, o.token, o.tokenFile)
	return o, token, tokenFile
}

// Precedence: flag > process environment > env file, and -token-file beats the file's token.
func TestEnvFilePrecedence(t *testing.T) {
	files := writeEnvFiles(t, map[string]string{
		"agent.env": "MSGBUS_URL=http://file.example\nMSGBUS_TOKEN=tok-file\nMSGBUS_TEAM=team-file\nMSGBUS_WS=ws-file\nMSGBUS_AGENT=agent-file\n",
		"tok":       "tok-from-token-file\n",
		"p.env":     "MSGBUS_TEAM=only-team\n",
	})
	envFile, tokFile := files["agent.env"], files["tok"]
	for name, tc := range map[string]struct {
		env       map[string]string
		args      []string
		url, tok  string
		tokenFile string
		team, ws  string
		agent     string
	}{
		"env file only":    {nil, []string{"-env-file", envFile}, "http://file.example", "tok-file", "", "team-file", "ws-file", "agent-file"},
		"process env wins": {map[string]string{"MSGBUS_URL": "http://env.example", "MSGBUS_TOKEN": "tok-env", "MSGBUS_TEAM": "team-env", "MSGBUS_WS": "ws-env", "MSGBUS_AGENT": "agent-env"}, []string{"--env-file=" + envFile}, "http://env.example", "tok-env", "", "team-env", "ws-env", "agent-env"},
		"flags win":        {map[string]string{"MSGBUS_TOKEN": "tok-env"}, []string{"-env-file", envFile, "-url", "http://flag.example", "-token", "tok-flag", "-team", "team-flag", "-ws", "ws-flag", "-agent", "agent-flag"}, "http://flag.example", "tok-flag", "", "team-flag", "ws-flag", "agent-flag"},
		"token-file wins":  {nil, []string{"-env-file", envFile, "-token-file", tokFile}, "http://file.example", "", tokFile, "team-file", "ws-file", "agent-file"},
		"partial file":     {map[string]string{"MSGBUS_TOKEN": "tok-env"}, []string{"-env-file", files["p.env"]}, defaultBridgeURL, "tok-env", "", "only-team", "", ""},
	} {
		clearEnvFileVars(t)
		for k, v := range tc.env {
			t.Setenv(k, v)
		}
		o, tok, tokenFile := resolved(t, tc.args)
		got := []string{o.url, tok, tokenFile, o.team, o.ws, o.agent}
		want := []string{tc.url, tc.tok, tc.tokenFile, tc.team, tc.ws, tc.agent}
		for i := range want {
			if got[i] != want[i] {
				t.Errorf("%s: field %d = %q, want %q (all: %q)", name, i, got[i], want[i], got)
			}
		}
	}
}

// runCommand loads the file before the command runs, and a bad file stops it with no secret in the error.
func TestEnvFileRunCommand(t *testing.T) {
	clearEnvFileVars(t)
	files := writeEnvFiles(t, map[string]string{"ok.env": "MSGBUS_TOKEN=tok-file\n", "bad.env": "MSGBUS_TOKEN tok-SECRET9\n"})
	var seen string
	fn := func(context.Context, []string) error { seen = os.Getenv("MSGBUS_TOKEN"); return nil }
	if err := runCommand(context.Background(), fn, []string{"-env-file", files["ok.env"]}); err != nil || seen != "tok-file" {
		t.Fatalf("the command must see the file's token: %q %v", seen, err)
	}
	clearEnvFileVars(t)
	seen = ""
	for name, tc := range map[string]struct{ arg, want string }{
		"missing file": {filepath.Join(filepath.Dir(files["ok.env"]), "nope.env"), "nope.env"},
		"bad line":     {files["bad.env"], "line 1: expected KEY=VALUE"},
	} {
		called := false
		err := runCommand(context.Background(), func(context.Context, []string) error { called = true; return nil }, []string{"-env-file", tc.arg})
		if err == nil || !strings.Contains(err.Error(), tc.want) || strings.Contains(err.Error(), "SECRET") || called {
			t.Errorf("%s: err %v called %v, want an error naming %q and no command run", name, err, called, tc.want)
		}
	}
	if os.Getenv("MSGBUS_TOKEN") != "" {
		t.Fatal("a rejected file must not set anything")
	}
}

// A token from the env file counts as a token: a 401 then gets no "no token" hint.
func TestEnvFileTokenHint(t *testing.T) {
	files := writeEnvFiles(t, map[string]string{"token.env": "MSGBUS_TOKEN=tok-stale\n", "plain.env": "MSGBUS_TEAM=t\n"})
	unauth := &client.AuthError{Status: http.StatusUnauthorized, Op: "whoami"}
	for name, tc := range map[string]struct {
		file     string
		wantHint bool
	}{
		"file has a token": {"token.env", false},
		"file has none":    {"plain.env", true},
	} {
		clearEnvFileVars(t)
		args := []string{"-env-file", files[tc.file]}
		if err := applyEnvFile(args); err != nil {
			t.Fatal(err)
		}
		hint := missingTokenHint(unauth, args, os.Getenv("MSGBUS_TOKEN"))
		if (hint != "") != tc.wantHint || strings.Contains(hint, "tok-stale") {
			t.Errorf("%s: hint %q, want hint=%v and no token text", name, hint, tc.wantHint)
		}
	}
}
