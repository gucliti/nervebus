package main

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/authfile"
	"github.com/gucliti/nervebus/internal/client"
	"github.com/gucliti/nervebus/internal/testutil"
)

func TestReadEnrollCode(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	good := filepath.Join(dir, "code")
	if err := os.WriteFile(good, []byte("nb_enr_abc\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if c, err := readEnrollCode(good, false, nil); err != nil || c != "nb_enr_abc" {
		t.Fatalf("file: %q %v", c, err)
	}
	if c, err := readEnrollCode("", true, strings.NewReader("nb_enr_xyz\nmore\n")); err != nil || c != "nb_enr_xyz" {
		t.Fatalf("stdin: %q %v", c, err)
	}
	for name, run := range map[string]func() error{
		"neither":    func() error { _, err := readEnrollCode("", false, nil); return err },
		"both":       func() error { _, err := readEnrollCode(good, true, strings.NewReader("")); return err },
		"not a code": func() error { _, err := readEnrollCode("", true, strings.NewReader("nb_plain\n")); return err },
		"missing":    func() error { _, err := readEnrollCode(filepath.Join(dir, "none"), false, nil); return err },
	} {
		if run() == nil {
			t.Errorf("%s must fail", name)
		}
	}
}

func TestEnrollRefusesCodeFlag(t *testing.T) {
	t.Parallel()
	err := cmdEnroll(context.Background(), []string{"-code", "nb_enr_secret"})
	if err == nil || !strings.Contains(err.Error(), "ps and shell history") {
		t.Fatalf("-code must be refused with an explanation: %v", err)
	}
	// The custom usage lists every accepted flag, -env-file included.
	var herr error
	usage := runWithStderrFile(t, func() { herr = cmdEnroll(context.Background(), []string{"-h"}) })
	if herr == nil || !strings.Contains(usage, "[-env-file FILE]") {
		t.Fatalf("enroll -h must list -env-file: err %v usage %q", herr, usage)
	}
}

// TestEnrollRemote drives the real CLI against a real kv-mode bridge process: an
// admin issues a code to a 0600 file, the invited side redeems it into a 0600 env file, the
// code cannot be replayed, and removing the entry kills the credential.
func TestEnrollRemote(t *testing.T) {
	natsURL := testutil.StartNATS(t)
	dir := t.TempDir()
	seed := filepath.Join(dir, "seed.json")
	if err := authfile.Write(seed, []authfile.Entry{{Token: "nb_rootrootrootroot", Name: "root", Role: authfile.RoleAdmin}}); err != nil {
		t.Fatal(err)
	}
	addr, _ := startBridgeProcess(t, natsURL, "-auth-file", seed, "-auth-source", "kv")
	url := "http://" + addr
	tokFile := filepath.Join(dir, "admin.tok")
	if err := os.WriteFile(tokFile, []byte("nb_rootrootrootroot\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	admin := func(args ...string) string {
		t.Helper()
		var err error
		out := captureStdout(t, func() error {
			err = cmdAdmin(ctx, append(args[:2:2], append([]string{"-url", url, "-token-file", tokFile}, args[2:]...)...))
			return err
		})
		if err != nil {
			t.Fatalf("admin %v: %v", args, err)
		}
		return out
	}

	codeFile, envFile := filepath.Join(dir, "code.txt"), filepath.Join(dir, "agent.env")
	out := admin("enroll", "create", "-role", "agent", "-name", "joiner", "-team", "team-x", "-ws", "ws1", "-ttl", "2m", "-out-code", codeFile)
	if strings.Contains(out, "nb_enr_") {
		t.Fatalf("the code must go to the file, not stdout: %s", out)
	}
	if fi, err := os.Stat(codeFile); err != nil || fi.Mode().Perm() != 0o600 {
		t.Fatalf("code file: %v %v", fi, err)
	}
	if got := admin("enroll", "list"); strings.Contains(got, "nb_enr_") || !strings.Contains(got, "joiner") {
		t.Fatalf("enroll list: %s", got)
	}

	var enrollErr error
	redeem := captureStdout(t, func() error {
		enrollErr = cmdEnroll(ctx, []string{"-url", url, "-code-file", codeFile, "-out", envFile})
		return enrollErr
	})
	if enrollErr != nil || strings.Contains(redeem, "nb_") {
		t.Fatalf("enroll: %v (stdout must not carry the token)\n%s", enrollErr, redeem)
	}
	env, err := os.ReadFile(envFile)
	if err != nil {
		t.Fatal(err)
	}
	var token string
	for _, line := range strings.Split(string(env), "\n") {
		if v, ok := strings.CutPrefix(line, "MSGBUS_TOKEN="); ok {
			token = v
		}
	}
	for _, want := range []string{"MSGBUS_URL=" + url, "MSGBUS_AGENT=joiner", "MSGBUS_TEAM=team-x", "MSGBUS_WS=ws1"} {
		if !strings.Contains(string(env), want) {
			t.Fatalf("env file lacks %q:\n%s", want, env)
		}
	}
	if fi, _ := os.Stat(envFile); fi.Mode().Perm() != 0o600 || !strings.HasPrefix(token, "nb_") {
		t.Fatalf("env file mode %v token %q", fi.Mode(), token)
	}
	who, err := client.New(url, token, 5*time.Second).WhoAmI(ctx)
	if err != nil || who.Role != authfile.RoleAgent || who.Team != "team-x" || who.AuthSource != "kv" {
		t.Fatalf("whoami with the new credential: %+v %v", who, err)
	}
	if err := cmdEnroll(ctx, []string{"-url", url, "-code-file", codeFile, "-out", filepath.Join(dir, "again.env")}); err == nil {
		t.Fatal("a redeemed code must not work twice")
	}
	if err := cmdEnroll(ctx, []string{"-url", url, "-code-file", codeFile, "-out", envFile}); err == nil {
		t.Fatal("an existing env file must never be overwritten")
	}

	list := admin("entries", "list")
	if strings.Contains(list, token) {
		t.Fatalf("entries list leaks a token: %s", list)
	}
	var parsed struct {
		Entries []struct{ ID, Name string }
	}
	if err := json.Unmarshal([]byte(list), &parsed); err != nil {
		t.Fatal(err)
	}
	for _, e := range parsed.Entries {
		if e.Name == "joiner" {
			admin("entries", "rm", "-id", e.ID)
		}
	}
	if _, err := client.New(url, token, 5*time.Second).WhoAmI(ctx); err == nil {
		t.Fatal("the removed entry's token still works")
	}
}
