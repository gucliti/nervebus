package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/gucliti/nervebus/internal/authfile"
	"github.com/gucliti/nervebus/internal/testutil"
)

// binEnv runs the real compiled nervebus binary against an isolated bridge: a temp dir,
// ephemeral loopback ports, no MSGBUS_* variable and a private HOME.
type binEnv struct {
	t   *testing.T
	cli string
	dir string
	url string
}

type binRun struct {
	stdout, stderr string
	code           int
}

func (e *binEnv) env() []string {
	var out []string
	for _, kv := range os.Environ() {
		if !strings.HasPrefix(kv, "MSGBUS_") && !strings.HasPrefix(kv, "HOME=") {
			out = append(out, kv)
		}
	}
	return append(out, "HOME="+e.dir)
}

func (e *binEnv) command(stdin string, args ...string) (*exec.Cmd, *bytes.Buffer, *bytes.Buffer) {
	cmd := exec.CommandContext(context.Background(), e.cli, args...)
	cmd.Env = e.env()
	cmd.Dir = e.dir
	cmd.SysProcAttr = testutil.ChildAttr()
	var so, se bytes.Buffer
	cmd.Stdin, cmd.Stdout, cmd.Stderr = strings.NewReader(stdin), &so, &se
	return cmd, &so, &se
}

func (e *binEnv) run(stdin string, args ...string) binRun {
	e.t.Helper()
	cmd, so, se := e.command(stdin, args...)
	done := make(chan error, 1)
	if err := cmd.Start(); err != nil {
		e.t.Fatalf("start nervebus %v: %v", args, err)
	}
	go func() { done <- cmd.Wait() }()
	select {
	case <-done:
	case <-time.After(60 * time.Second):
		_ = cmd.Process.Kill()
		e.t.Fatalf("nervebus %v timed out", args)
	}
	return binRun{so.String(), se.String(), cmd.ProcessState.ExitCode()}
}

// mustRun runs the command and requires exit 0; refuse requires a failure whose stderr has want.
func (e *binEnv) mustRun(stdin string, args ...string) string {
	e.t.Helper()
	r := e.run(stdin, args...)
	if r.code != 0 {
		e.t.Fatalf("nervebus %v: exit %d\nstdout: %s\nstderr: %s", args, r.code, r.stdout, r.stderr)
	}
	return r.stdout
}

func (e *binEnv) refuse(want string, args ...string) binRun {
	e.t.Helper()
	return e.refuseWith("", want, args...)
}

func (e *binEnv) refuseWith(stdin, want string, args ...string) binRun {
	e.t.Helper()
	r := e.run(stdin, args...)
	if r.code == 0 || !strings.Contains(r.stderr, want) {
		e.t.Fatalf("nervebus %v: want failure naming %q, got exit %d\nstdout: %s\nstderr: %s", args, want, r.code, r.stdout, r.stderr)
	}
	return r
}

func (e *binEnv) file(name string) string { return filepath.Join(e.dir, name) }

func (e *binEnv) object(out string) map[string]any {
	e.t.Helper()
	return decodeObject(e.t, out)
}

func (e *binEnv) lastSeq() float64 {
	e.t.Helper()
	return e.object(e.mustRun("", "health", "-url", e.url))["last_seq"].(float64)
}

func eventually(t *testing.T, what string, cond func() bool) {
	t.Helper()
	for deadline := time.Now().Add(15 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if cond() {
			return
		}
	}
	t.Fatalf("timed out waiting for %s", what)
}

func buildNervebus(t *testing.T) string {
	t.Helper()
	bin := filepath.Join(t.TempDir(), "nervebus")
	cmd := exec.CommandContext(context.Background(), "go", "build", "-o", bin, ".")
	cmd.Dir = filepath.Join(testutil.RepoRoot(), "cmd", "nervebus")
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build nervebus: %v\n%s", err, out)
	}
	return bin
}

func newBinEnv(t *testing.T) *binEnv {
	t.Helper()
	dir := t.TempDir()
	seed := filepath.Join(dir, "seed.json")
	if err := authfile.Write(seed, []authfile.Entry{{Token: "nb_e2eadminadminadmin", Name: "root", Role: authfile.RoleAdmin}}); err != nil {
		t.Fatal(err)
	}
	natsURL := testutil.StartNATS(t)
	addr := testutil.StartBridge(t, "-nats", natsURL, "-hub-ledger", filepath.Join(dir, "hub.log"), "-auth-file", seed, "-auth-source", "kv").Addr
	e := &binEnv{t: t, cli: buildNervebus(t), dir: dir, url: "http://" + addr}
	if err := os.WriteFile(e.file("admin.env"), []byte("MSGBUS_URL="+e.url+"\nMSGBUS_TOKEN=nb_e2eadminadminadmin\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	return e
}

// enroll admits an agent through a one-time code and returns its env file and the used code.
func (e *binEnv) enroll(name, team, ws string, targets ...string) (envFile, code string) {
	e.t.Helper()
	args := []string{"admin", "enroll", "create", "-env-file", e.file("admin.env"), "-role", "agent", "-name", name, "-team", team, "-ws", ws, "-out-code", e.file(name + ".code")}
	for _, tt := range targets {
		args = append(args, "-allowed-target-teams", tt)
	}
	e.mustRun("", args...)
	raw, err := os.ReadFile(e.file(name + ".code"))
	if err != nil {
		e.t.Fatal(err)
	}
	envFile = e.file(name + ".env")
	e.mustRun(string(raw), "enroll", "-url", e.url, "-code-stdin", "-out", envFile)
	return envFile, string(raw)
}

func (e *binEnv) sendID(envFile string, args ...string) string {
	e.t.Helper()
	out := e.mustRun("", append([]string{"send", "-env-file", envFile}, args...)...)
	return e.object(out)["id"].(string)
}

// watchLines returns the NDJSON envelopes a -once snapshot after seq prints for envFile.
func (e *binEnv) watchLines(envFile string, since float64) []map[string]any {
	e.t.Helper()
	out := e.mustRun("", "watch", "-env-file", envFile, "-since", fmtSeq(since), "-once")
	var res []map[string]any
	for _, l := range outLines(out) {
		res = append(res, e.object(l))
	}
	return res
}

func fmtSeq(v float64) string { return strconv.FormatUint(uint64(v), 10) }

func TestBinaryE2E(t *testing.T) {
	e := newBinEnv(t)
	adminEnv := e.file("admin.env")

	list := e.mustRun("", "admin", "entries", "list", "-env-file", adminEnv)
	if strings.Contains(list, "null") || strings.Contains(list, `\u00`) {
		t.Fatalf("admin entries list must be clean JSON: %s", list)
	}
	aEnv, aCode := e.enroll("agent-a", "team-a", "wa", "team-b", "team-s")
	sEnv, _ := e.enroll("agent-s", "team-s", "ws")
	if r := e.refuseWith(aCode, "401", "enroll", "-url", e.url, "-code-stdin", "-out", e.file("again.env")); strings.Contains(r.stderr, "no Bearer token set") {
		t.Fatalf("a replayed code must not suggest setting a token: %s", r.stderr)
	}

	t.Run("egress", func(t *testing.T) { e.checkEgress(aEnv) })
	t.Run("review", func(t *testing.T) { e.checkReview(aEnv) })
	t.Run("wait_reply_watch", func(t *testing.T) { e.checkWaitReplyWatch(aEnv, sEnv) })
	t.Run("lease", func(t *testing.T) { e.checkLease(aEnv) })
	var bEnv string
	t.Run("runner", func(t *testing.T) { bEnv = e.checkRunner(sEnv) })
	t.Run("revoke", func(t *testing.T) { e.checkRevoke(bEnv) })
}

func (e *binEnv) checkEgress(aEnv string) {
	e.mustRun("", "send", "-env-file", aEnv, "-delivery", "queue", "-to-team", "team-b", "-no-reply", "egress ok")
	e.refuse("403", "send", "-env-file", aEnv, "-delivery", "queue", "-to-team", "team-c", "-no-reply", "egress blocked")
	e.refuse("403", "send", "-env-file", aEnv, "-delivery", "queue", "-to-team", "team-b", "-reply-to-team", "team-c", "-reply-to-mode", "queue", "reply_to blocked")
}

func (e *binEnv) checkReview(aEnv string) {
	m := e.object(e.mustRun("", "send", "-env-file", aEnv, "-delivery", "queue", "-to-team", "team-b", "-artifact-type", "e2e_probe", "-review", "draft"))
	id, _ := m["draft_id"].(string)
	if m["review_required"] != true || id == "" || id != m["id"] {
		e.t.Fatalf("send -review must echo review_required and draft_id: %v", m)
	}
	if got := e.object(e.mustRun("", "review", "withdraw", "-env-file", aEnv, id)); got["status"] != "withdrawn" {
		e.t.Fatalf("withdraw: %v", got)
	}
	e.refuse("409", "review", "withdraw", "-env-file", aEnv, id)
}

func (e *binEnv) checkWaitReplyWatch(aEnv, sEnv string) {
	base := e.lastSeq()
	id1 := e.sendID(sEnv, "-delivery", "direct", "-to-team", "team-a", "-to-ws", "wa", "-to", "agent-a", "-trace", "trc_e2e", "-corr", "c_e2e_1", "first")
	id2 := e.sendID(sEnv, "-delivery", "direct", "-to-team", "team-a", "-to-ws", "wa", "-to", "agent-a", "-trace", "trc_e2e", "-corr", "c_e2e_2", "second")
	wakeGlob := e.file("wake-{seq}.json")
	out := e.mustRun("", "wait", "-env-file", aEnv, "-since", fmtSeq(base), "-max", "5", "-timeout", "15s", "-out", wakeGlob)
	files, _ := filepath.Glob(e.file("wake-*.json"))
	if len(files) != 1 || strings.Contains(files[0], "{seq}") {
		e.t.Fatalf("-out {seq} must name one file by the highest seq: %v", files)
	}
	if disk, err := os.ReadFile(files[0]); err != nil || string(disk) != out {
		e.t.Fatalf("the wake file must hold exactly what wait printed (err %v)", err)
	}
	wake := files[0]
	before := e.lastSeq()
	e.refuse("missing -to-ws", "reply", "-env-file", aEnv, "-in", wake, "-event-id", id1, "-delivery", "direct", "-to-team", "team-s", "-to", "agent-s", "x")
	e.refuse("yourself", "reply", "-env-file", aEnv, "-in", wake, "-event-id", id1, "-delivery", "direct", "-to-team", "team-a", "-to-ws", "wa", "-to", "agent-a", "x")
	if got := e.lastSeq(); got != before {
		e.t.Fatalf("refused replies must publish nothing: last_seq %v -> %v", before, got)
	}
	e.mustRun("STATUS: INFO - ok\nsaw a >= b & <id>\n", "reply", "-env-file", aEnv, "-in", wake, "-event-id", id2, "-summary-file", "-")

	start := time.Now()
	raw := e.mustRun("", "watch", "-env-file", sEnv, "-since", fmtSeq(base), "-once")
	if time.Since(start) > 5*time.Second || strings.Contains(raw, `\u003`) || strings.Contains(raw, `\u0026`) || !strings.Contains(raw, "saw a >= b & <id>") {
		e.t.Fatalf("watch -once must exit fast with literal < > &: %s", raw)
	}
	if !strings.Contains(raw, `"parent_id":"`+id2+`"`) {
		e.t.Fatalf("the reply must answer the picked message %s: %s", id2, raw)
	}
}

func (e *binEnv) checkLease(aEnv string) {
	e.mustRun("", "leave", "-env-file", aEnv, "bye")
	e.refuse("released", "heartbeat", "-env-file", aEnv, "idle", "after leave")
	gen := fmtSeq(e.object(e.mustRun("", "rejoin", "-env-file", aEnv))["seq"].(float64))
	e.mustRun("", "heartbeat", "-env-file", aEnv, "-gen", gen, "idle", "back")
}

const e2eWrapper = `#!/bin/bash
echo "$MSGBUS_EVENT_ID $MSGBUS_DELIVERY" >> "$(dirname "$0")/children.log"
printf '{"summary":"STATUS: DONE - handled %s","payload":{"handled":"%s"},"refs":[{"uri":"file:///tmp/e2e"}]}' "$MSGBUS_EVENT_ID" "$MSGBUS_EVENT_ID" > "$MSGBUS_REPLY_FILE"
`

func (e *binEnv) startRunner(bEnv string) (*exec.Cmd, string) {
	wrapper := e.file("wrapper.sh")
	if err := os.WriteFile(wrapper, []byte(e2eWrapper), 0o700); err != nil {
		e.t.Fatal(err)
	}
	cmd, _, _ := e.command("", "run", "-env-file", bEnv, "-report-state", "-dedup-file", e.file("dedup.jsonl"), "--", wrapper)
	logf, err := os.Create(e.file("runner.log"))
	if err != nil {
		e.t.Fatal(err)
	}
	defer logf.Close()
	cmd.Stdout, cmd.Stderr = logf, logf // a file, not a buffer: the child writes while the test reads
	if err := cmd.Start(); err != nil {
		e.t.Fatal(err)
	}
	e.t.Cleanup(func() { _ = cmd.Process.Kill() })
	eventually(e.t, "the runner to open its hub stream", func() bool {
		raw, _ := os.ReadFile(e.file("runner.log"))
		return strings.Contains(string(raw), "hub_stream_open")
	})
	return cmd, filepath.Join(e.dir, "children.log")
}

func (e *binEnv) children(path string) []string {
	raw, _ := os.ReadFile(path)
	return outLines(string(raw))
}

func (e *binEnv) checkRunner(sEnv string) string {
	bEnv, _ := e.enroll("agent-b", "team-a", "wa", "team-s")
	cmd, log := e.startRunner(bEnv)
	base := e.lastSeq()
	q := e.sendID(sEnv, "-delivery", "queue", "-to-team", "team-a", "-trace", "trc_e2e_run", "-corr", "c_run_q", "queue work")
	d := e.sendID(sEnv, "-delivery", "direct", "-to-team", "team-a", "-to-ws", "wa", "-to", "agent-b", "-trace", "trc_e2e_run", "-corr", "c_run_d", "direct work")
	var replies []map[string]any
	eventually(e.t, "both runner replies", func() bool {
		replies = nil
		for _, l := range e.watchLines(sEnv, base) {
			if env, _ := l["envelope"].(map[string]any); env != nil && env["from"] == "agent-b" && env["kind"] == "response" {
				replies = append(replies, env)
			}
		}
		return len(replies) == 2
	})
	for _, env := range replies {
		if env["hop"] != float64(1) || env["payload"] == nil || env["refs"] == nil {
			e.t.Fatalf("a runner reply must carry hop 1, payload and refs: %v", env)
		}
	}
	for _, id := range []string{q, d} {
		if st := e.object(e.mustRun("", "delivery", "-env-file", sEnv, id))["status"]; st != "acked" {
			e.t.Fatalf("delivery %s: %v", id, st)
		}
	}
	self := e.sendID(bEnv, "-delivery", "direct", "-to-team", "team-a", "-to-ws", "wa", "-to", "agent-b", "-no-reply", "self probe")
	eventually(e.t, "the self probe to be acked", func() bool {
		return e.object(e.mustRun("", "delivery", "-env-file", bEnv, self))["status"] == "acked"
	})
	if kids := e.children(log); len(kids) != 2 {
		e.t.Fatalf("the runner must skip its own direct mail; children: %v", kids)
	}
	if err := cmd.Process.Signal(syscall.SIGTERM); err != nil {
		e.t.Fatal(err)
	}
	_ = cmd.Wait()
	e.refuse("released", "heartbeat", "-env-file", bEnv, "idle", "after SIGTERM")
	return bEnv
}

func (e *binEnv) checkRevoke(bEnv string) {
	var id string
	entries, _ := e.object(e.mustRun("", "admin", "entries", "list", "-env-file", e.file("admin.env")))["entries"].([]any)
	for _, raw := range entries {
		if m, _ := raw.(map[string]any); m["name"] == "agent-b" {
			id, _ = m["id"].(string)
		}
	}
	if id == "" {
		e.t.Fatalf("agent-b missing from the entries: %v", entries)
	}
	e.mustRun("", "admin", "entries", "rm", "-env-file", e.file("admin.env"), "-id", id)
	e.refuse("401", "whoami", "-env-file", bEnv)
}
