package main

import (
	"bytes"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/client"
)

func TestTokenPrecedenceAndHelp(t *testing.T) {
	const envSecret = "super_secret_env_tok"
	t.Setenv("MSGBUS_TOKEN", envSecret)

	dir := t.TempDir()
	tokFile := filepath.Join(dir, "tok")
	_ = os.WriteFile(tokFile, []byte("file_tok"), 0o600)

	// Help output must never leak MSGBUS_TOKEN.
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	var buf bytes.Buffer
	fs.SetOutput(&buf)
	_ = bindCommonFlags(fs)
	fs.PrintDefaults()
	if strings.Contains(buf.String(), envSecret) {
		t.Fatalf("help output leaked MSGBUS_TOKEN:\n%s", buf.String())
	}

	// -token-file overrides MSGBUS_TOKEN env.
	fs1 := flag.NewFlagSet("t1", flag.ContinueOnError)
	o1 := bindCommonFlags(fs1)
	if err := fs1.Parse([]string{"-token-file", tokFile}); err != nil {
		t.Fatal(err)
	}
	c1, err := o1.newClient(time.Second)
	if err != nil || c1.Token() != "file_tok" {
		t.Fatalf("expected file_tok overriding env, got %v err=%v", c1, err)
	}

	// Explicit -token beats -token-file (including explicit empty -token "").
	fs2 := flag.NewFlagSet("t2", flag.ContinueOnError)
	o2 := bindCommonFlags(fs2)
	if err := fs2.Parse([]string{"-token", "flag_tok", "-token-file", tokFile}); err != nil {
		t.Fatal(err)
	}
	c2, err := o2.newClient(time.Second)
	if err != nil || c2.Token() != "flag_tok" {
		t.Fatalf("expected flag_tok, got %v err=%v", c2, err)
	}
	fs3 := flag.NewFlagSet("t3", flag.ContinueOnError)
	o3 := bindCommonFlags(fs3)
	if err := fs3.Parse([]string{"-token", "", "-token-file", tokFile}); err != nil {
		t.Fatal(err)
	}
	c3, err := o3.newClient(time.Second)
	if err != nil || c3.Token() != "" {
		t.Fatalf("expected explicit empty token, got %v err=%v", c3, err)
	}

	// Bad -token-file must fail startup instead of falling back to MSGBUS_TOKEN.
	fs4 := flag.NewFlagSet("t4", flag.ContinueOnError)
	o4 := bindCommonFlags(fs4)
	if err := fs4.Parse([]string{"-token-file", filepath.Join(dir, "missing")}); err != nil {
		t.Fatal(err)
	}
	if _, err := o4.newClient(time.Second); err == nil {
		t.Fatal("missing -token-file must fail instead of falling back to env")
	}

	// Env fallback applies when neither flag is set.
	fs5 := flag.NewFlagSet("t5", flag.ContinueOnError)
	o5 := bindCommonFlags(fs5)
	if err := fs5.Parse(nil); err != nil {
		t.Fatal(err)
	}
	c5, err := o5.newClient(time.Second)
	if err != nil || c5.Token() != envSecret {
		t.Fatalf("expected env fallback token, got %v err=%v", c5, err)
	}

	// parseRunFlags retains tokenFile source for cmdRun.
	opts, _, err := parseRunFlags([]string{"-token-file", tokFile, "-team", "t1", "--", "true"})
	if err != nil {
		t.Fatal(err)
	}
	staticTok, resolvedFile := client.ResolveTokenSource(opts.fs, opts.token, opts.tokenFile)
	if staticTok != "" || resolvedFile != tokFile {
		t.Fatalf("expected token-file preserved, got static=%q file=%q", staticTok, resolvedFile)
	}
}
