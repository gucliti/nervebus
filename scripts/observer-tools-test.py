#!/usr/bin/env python3
"""End-to-end test for examples/observer-tools against a throwaway stack (not in make gate).

Uses the throwaway nats-server + bus-bridge helpers in scripts/backup-restore-drill.py
(-auth-source=kv, random loopback ports, temporary directories) and seeds an observer
token plus agents/operator, then drives both tools:

  nervebus_notify.py: only L1/L2 alerts, sanitized summaries, <epoch> <seq> cursor
    (0600, no duplicate after restart), SSE reset handling, --notify-cmd with scrubbed
    MSGBUS_* environment, zero token leaks.
  nervebus_digest.py: real `nervebus watch -last-n` NDJSON, open vs closed threads, L2
    pending and blocked/error counts, malformed lines, text/json/file input.

Usage: make test-observer   (or python3 scripts/observer-tools-test.py)
Needs: Python 3.8+ (stdlib only), nats-server (bin/ or PATH or NATS_SERVER_BIN), and go
(or prebuilt bin/bus-bridge and bin/nervebus).
"""
import importlib.util
import json
import os
import secrets
import shutil
import stat
import subprocess
import sys
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NOTIFY = os.path.join(ROOT, "examples", "observer-tools", "nervebus_notify.py")
DIGEST = os.path.join(ROOT, "examples", "observer-tools", "nervebus_digest.py")
sys.dont_write_bytecode = True
DRILL_PATH = os.path.join(ROOT, "scripts", "backup-restore-drill.py")
_SPEC = importlib.util.spec_from_file_location("nb_observer_drill", DRILL_PATH)
drill = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(drill)
REPORT = drill.Report()
SECRETS = []
TOOLS = []
API = None


class Skip(Exception):
    pass


def secret(prefix):
    value = "nb_%s_%s" % (prefix, secrets.token_hex(12))
    SECRETS.append(value)
    return value


def nervebus_binary(tmp):
    if shutil.which("go"):
        out = os.path.join(tmp, "nervebus")
        subprocess.check_call(["go", "build", "-o", out, "./cmd/nervebus"], cwd=ROOT,
                              stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, timeout=600)
        return out
    for cand in (os.path.join(ROOT, "bin", "nervebus"), shutil.which("nervebus")):
        if cand and os.path.exists(cand):
            return cand
    raise Skip("bin/nervebus missing and go not found (run make build)")


def spawn_tool(cmd, env, out_path, err_path):
    proc = subprocess.Popen(cmd, env=env, stdin=subprocess.DEVNULL,
                            stdout=open(out_path, "wb"), stderr=open(err_path, "wb"))
    TOOLS.append(proc)
    return proc


def stop_tool(proc):
    if proc.poll() is None:
        proc.terminate()
        try:
            proc.wait(10)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait()


def parse_cursor(path):
    fields = read_text(path).split()
    if len(fields) == 2:
        return fields[0], int(fields[1])
    if len(fields) == 1:
        return "", int(fields[0])
    return "", -1


def read_text(path):
    try:
        with open(path, "r", encoding="utf-8", errors="replace") as fh:
            return fh.read()
    except OSError:
        return ""


def stack_url(stack):
    return "http://%s:%d" % (stack.host, stack.port)


def notify_env(stack, token_file=None, token=None):
    env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"),
           "HOME": os.path.dirname(token_file or stack.tmp)}
    env["MSGBUS_URL"] = stack_url(stack)
    if token_file:
        env["MSGBUS_TOKEN_FILE"] = token_file
    if token:
        env["MSGBUS_TOKEN"] = token
    return env


def alert_lines(path):
    out = []
    for line in read_text(path).splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            out.append(json.loads(line))
        except ValueError:
            out.append({"invalid": line})
    return out


def envelope(ident, team, ws, sender, **extra):
    base = {"id": ident, "team": team, "ws": ws, "from": sender, "kind": "request", "delivery": "queue"}
    base.update(extra)
    return base


def publish(token, env, expect=202):
    if env.get("kind") == "event":
        env.pop("delivery", None)
    status, body = API.call("POST", "/api/events", token, env)
    REPORT.check("publish %s %s" % (env.get("id", "?"), env.get("state", env.get("kind", ""))), status == expect, (status, body))
    return (body or {}).get("seq", 0)


def test_notify(stack, tmp, tokens):
    tok_file = os.path.join(tmp, "observer.token")
    with open(tok_file, "w") as fh:
        fh.write(tokens["observer"] + "\n")
    os.chmod(tok_file, 0o600)
    health = API.call("GET", "/healthz")[1]
    epoch = health.get("stream_epoch") or ""
    REPORT.check("healthz exposes stream_epoch", bool(epoch), health)
    cursor = os.path.join(tmp, "observer.cursor")
    with open(cursor, "w") as fh:
        fh.write("%s 0\n" % epoch)
    os.chmod(cursor, 0o600)

    out1, err1 = os.path.join(tmp, "notify1.out"), os.path.join(tmp, "notify1.err")
    marker, ref_marker = "PAYLOAD_SECRET_MARKER", "REF_SECRET_MARKER"
    fake_token = "nb_fake_" + secrets.token_hex(8)
    summary = "blocked\t@team\n`code` *bold* _it_ [x] " + fake_token
    n1 = spawn_tool([sys.executable, NOTIFY, "--url", stack_url(stack), "--cursor-file", cursor],
                    notify_env(stack, tok_file), out1, err1)
    time.sleep(0.4)
    seqs = [
        publish(tokens["sender"], envelope("evt_noise_1", "team-a", "wa", "sender", kind="event", state="idle", summary="normal chatter")),
        publish(tokens["sender"], envelope("evt_l1_block", "team-a", "wa", "sender", kind="event", state="blocked", summary=summary)),
        publish(tokens["sender"], envelope("evt_l1_error", "team-a", "wa", "sender", kind="event", state="error", summary="build broke")),
        publish(tokens["sender"], envelope("evt_l2_draft", "team-a", "wa", "sender", kind="artifact", artifact_type="spec",
                                           state="pending_review", to_team="team-b", delivery="queue", summary="draft for review",
                                           payload={"note": marker},
                                           refs=[{"uri": "https://example.invalid/" + ref_marker}])),
    ]
    latest = max(seqs)
    got = drill.wait_until(lambda: len(alert_lines(out1)) >= 3, 6)
    REPORT.check("L1 and L2 alerts arrive", got, len(alert_lines(out1)))
    drill.wait_until(lambda: parse_cursor(cursor)[1] >= latest, 4)
    stop_tool(n1)
    alerts = alert_lines(out1)
    ids = [a.get("id") for a in alerts]
    REPORT.check("alerts are exactly blocked, error and pending_review", ids == ["evt_l1_block", "evt_l1_error", "evt_l2_draft"], ids)
    REPORT.check("noise, heartbeats and ordinary requests are ignored", "evt_noise_1" not in ids)
    REPORT.check("alert levels and states", [(a.get("alert"), a.get("state")) for a in alerts] ==
                 [("l1", "blocked"), ("l1", "error"), ("l2", "pending_review")])
    blocked_alert = alerts[0]
    REPORT.check("summary redacts token-shaped strings", "[redacted]" in blocked_alert["summary"] and fake_token not in blocked_alert["summary"], blocked_alert["summary"])
    REPORT.check("summary escapes Markdown and mentions", "\\@team" in blocked_alert["summary"] and "\\`code\\`" in blocked_alert["summary"]
                 and "\\*bold\\*" in blocked_alert["summary"] and "\\_it\\_" in blocked_alert["summary"]
                 and "\\[x\\]" in blocked_alert["summary"], blocked_alert["summary"])
    REPORT.check("summary strips control characters and caps length", "\t" not in blocked_alert["summary"]
                 and "\n" not in blocked_alert["summary"] and len(blocked_alert["summary"]) <= 240)
    whole = read_text(out1) + read_text(err1)
    REPORT.check("payload, refs and tokens never appear in alerts", marker not in whole and ref_marker not in whole
                 and tokens["observer"] not in whole and fake_token not in whole and "Bearer " not in whole)
    REPORT.check("alert payload has no payload/refs fields", all("payload" not in a and "refs" not in a for a in alerts))
    REPORT.check("cursor file is 0600", stat.S_IMODE(os.stat(cursor).st_mode) == 0o600)
    cur_epoch, cur_seq = parse_cursor(cursor)
    REPORT.check("cursor stores <epoch> <seq> at the last processed seq", cur_epoch == epoch and cur_seq >= latest, (cur_epoch, cur_seq, latest))

    # ESC and bidi stripping on the sanitizer itself (the bridge rejects them in summaries).
    spec = importlib.util.spec_from_file_location("nb_notify", NOTIFY)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    cleaned = mod.clean_text("a\x1b[31m b\u202e c")
    REPORT.check("sanitizer strips ESC and bidi marks", "\x1b" not in cleaned and "\u202e" not in cleaned, repr(cleaned))

    # Restart with the saved cursor: no duplicate alert, then one new alert.
    out2, err2 = os.path.join(tmp, "notify2.out"), os.path.join(tmp, "notify2.err")
    n2 = spawn_tool([sys.executable, NOTIFY, "--url", stack_url(stack), "--cursor-file", cursor],
                    notify_env(stack, tok_file), out2, err2)
    time.sleep(0.8)
    REPORT.check("restart with cursor emits no duplicate alert", alert_lines(out2) == [], read_text(out2))
    new_seq = publish(tokens["sender"], envelope("evt_l1_after", "team-a", "wa", "sender", kind="event", state="error", summary="after restart"))
    got = drill.wait_until(lambda: len(alert_lines(out2)) >= 1, 6)
    drill.wait_until(lambda: parse_cursor(cursor)[1] >= new_seq, 4)
    stop_tool(n2)
    after = alert_lines(out2)
    REPORT.check("new alert after restart only carries the new event", len(after) == 1 and after[0].get("id") == "evt_l1_after", after)
    REPORT.check("cursor advanced after restart", parse_cursor(cursor)[1] >= new_seq)

    # SSE reset: cursor ahead of last_seq -> bridge sends event: reset, listener recovers.
    with open(cursor, "w") as fh:
        fh.write("%s 99999\n" % epoch)
    os.chmod(cursor, 0o600)
    out3, err3 = os.path.join(tmp, "notify3.out"), os.path.join(tmp, "notify3.err")
    n3 = spawn_tool([sys.executable, NOTIFY, "--url", stack_url(stack), "--cursor-file", cursor],
                    notify_env(stack, tok_file), out3, err3)
    reset_seen = drill.wait_until(lambda: "SSE reset" in read_text(err3), 6)
    REPORT.check("event: reset is handled and reported", reset_seen, read_text(err3)[-200:])
    REPORT.check("cursor rewritten after reset", parse_cursor(cursor)[1] < 99999, parse_cursor(cursor))
    seq_after_reset = publish(tokens["sender"], envelope("evt_l1_reset", "team-a", "wa", "sender", kind="event", state="blocked", summary="after reset"))
    got = drill.wait_until(lambda: any(a.get("id") == "evt_l1_reset" for a in alert_lines(out3)), 6)
    drill.wait_until(lambda: parse_cursor(cursor)[1] >= seq_after_reset, 4)
    stop_tool(n3)
    REPORT.check("listener continues after reset and replays the visible stream",
                 got and alert_lines(out3)[-1].get("id") == "evt_l1_reset", read_text(out3))
    REPORT.check("cursor after reset points at the new event", parse_cursor(cursor)[1] >= seq_after_reset)

    # --notify-cmd: shell=False, JSON on stdin, MSGBUS_* scrubbed, token never passed.
    cmd_out = os.path.join(tmp, "notify-cmd.json")
    cmd_env = os.path.join(tmp, "notify-cmd.env")
    cmd_args = os.path.join(tmp, "notify-cmd.args")
    cmd_script = os.path.join(tmp, "notify-cmd.sh")
    with open(cmd_script, "w") as fh:
        fh.write("#!%s\n" % sys.executable)
        fh.write("import json, os, sys\n")
        fh.write("data = sys.stdin.read()\n")
        fh.write("open(%r, 'w').write(data)\n" % cmd_out)
        fh.write("open(%r, 'w').write('\\n'.join(sorted(os.environ)))\n" % cmd_env)
        fh.write("open(%r, 'w').write(json.dumps(sys.argv))\n" % cmd_args)
    os.chmod(cmd_script, 0o700)
    tok_file2 = os.path.join(tmp, "observer2.token")
    with open(tok_file2, "w") as fh:
        fh.write(tokens["observer"] + "\n")
    os.chmod(tok_file2, 0o600)
    cursor2 = os.path.join(tmp, "notify-cmd.cursor")
    health = API.call("GET", "/healthz")[1]
    with open(cursor2, "w") as fh:
        fh.write("%s %d\n" % (health.get("stream_epoch") or "", health.get("last_seq") or 0))
    os.chmod(cursor2, 0o600)
    out4, err4 = os.path.join(tmp, "notify4.out"), os.path.join(tmp, "notify4.err")
    n4 = spawn_tool([sys.executable, NOTIFY, "--url", stack_url(stack), "--cursor-file", cursor2, "--notify-cmd", cmd_script],
                    notify_env(stack, tok_file2, tokens["observer"]), out4, err4)
    time.sleep(0.4)
    publish(tokens["sender"], envelope("evt_l1_cmd", "team-a", "wa", "sender", kind="event", state="error", summary="notify cmd"))
    got = drill.wait_until(lambda: os.path.exists(cmd_out) and os.path.getsize(cmd_out) > 0, 6)
    stop_tool(n4)
    REPORT.check("--notify-cmd receives alert JSON on stdin", got, read_text(err4)[-200:])
    passed = json.loads(read_text(cmd_out) or "{}")
    REPORT.check("--notify-cmd gets the right alert", passed.get("id") == "evt_l1_cmd" and passed.get("alert") == "l1", passed)
    REPORT.check("--notify-cmd stdout mode emits nothing", read_text(out4) == "")
    env_names = read_text(cmd_env).splitlines()
    REPORT.check("MSGBUS_* variables are scrubbed from notify-cmd", not any(n.startswith("MSGBUS_") for n in env_names), env_names)
    REPORT.check("notify-cmd argv has no token or extra args", json.loads(read_text(cmd_args)) == [cmd_script], read_text(cmd_args))
    REPORT.check("notify-cmd JSON carries no token", tokens["observer"] not in read_text(cmd_out))

    # 5. Failing --notify-cmd: retries, exits non-zero, cursor stays before the alert.
    fail_script = os.path.join(tmp, "notify-fail.sh")
    with open(fail_script, "w") as fh:
        fh.write("#!%s\nimport sys\nsys.stdin.read()\nsys.exit(1)\n" % sys.executable)
    os.chmod(fail_script, 0o700)
    cursor5 = os.path.join(tmp, "fail.cursor")
    health = API.call("GET", "/healthz")[1]
    before_seq = health.get("last_seq") or 0
    with open(cursor5, "w") as fh:
        fh.write("%s %d\n" % (health.get("stream_epoch") or "", before_seq))
    os.chmod(cursor5, 0o600)
    out5, err5 = os.path.join(tmp, "notify5.out"), os.path.join(tmp, "notify5.err")
    n5 = spawn_tool([sys.executable, NOTIFY, "--url", stack_url(stack), "--cursor-file", cursor5, "--notify-cmd", fail_script],
                    notify_env(stack, tok_file2), out5, err5)
    time.sleep(0.4)
    fail_seq = publish(tokens["sender"], envelope("evt_l1_fail", "team-a", "wa", "sender", kind="event", state="blocked", summary="poison alert"))
    exited = drill.wait_until(lambda: n5.poll() is not None, 10)
    stop_tool(n5)
    REPORT.check("failing notify-cmd exits non-zero after 3 attempts", exited and n5.returncode == 1 and "cursor not advanced" in read_text(err5),
                 (n5.returncode, read_text(err5)[-240:]))
    REPORT.check("failing notify-cmd leaves the cursor before the undelivered alert", parse_cursor(cursor5)[1] < fail_seq
                 and parse_cursor(cursor5)[1] == before_seq, (parse_cursor(cursor5), before_seq, fail_seq))
    out6 = os.path.join(tmp, "notify6.out")
    n6 = spawn_tool([sys.executable, NOTIFY, "--url", stack_url(stack), "--cursor-file", cursor5],
                    notify_env(stack, tok_file2), out6, os.path.join(tmp, "notify6.err"))
    got = drill.wait_until(lambda: any(a.get("id") == "evt_l1_fail" for a in alert_lines(out6)), 6)
    drill.wait_until(lambda: parse_cursor(cursor5)[1] >= fail_seq, 4)
    stop_tool(n6)
    REPORT.check("restart with the same cursor redelivers the failed alert", got and parse_cursor(cursor5)[1] >= fail_seq,
                 (read_text(out6), parse_cursor(cursor5)))


def test_digest(stack, tmp, tokens, nervebus_bin):
    rq_open = "req_open_" + secrets.token_hex(3)
    publish(tokens["sender"], envelope("evt_req_open", "team-a", "wa", "sender", kind="request",
                                       to_team="team-b", corr_id=rq_open, summary="still waiting for answer"))
    rq_closed = "req_closed_" + secrets.token_hex(3)
    publish(tokens["sender"], envelope("evt_req_closed", "team-a", "wa", "sender", kind="request",
                                       to_team="team-b", corr_id=rq_closed, summary="closed question"))
    status, body = API.call("POST", "/api/events", tokens["receiver"],
                            envelope("evt_resp_closed", "team-b", "wb", "receiver", kind="response",
                                     to_team="team-a", corr_id=rq_closed, parent_id="evt_req_closed", summary="here is the answer"))
    REPORT.check("response closes the request", status == 202, (status, body))
    rq_noreply = "req_noreply_" + secrets.token_hex(3)
    publish(tokens["sender"], envelope("evt_req_noreply", "team-a", "wa", "sender", kind="request",
                                       to_team="team-b", corr_id=rq_noreply, no_reply=True, summary="done notice, no reply"))
    rq_parent = "req_parent_" + secrets.token_hex(3)
    publish(tokens["sender"], envelope("evt_req_parent", "team-a", "wa", "sender", kind="request",
                                       to_team="team-b", corr_id=rq_parent, summary="closed by parent_id only"))
    status, body = API.call("POST", "/api/events", tokens["receiver"],
                            envelope("evt_resp_parent", "team-b", "wb", "receiver", kind="response",
                                     to_team="team-a", parent_id="evt_req_parent", summary="reply without corr"))
    REPORT.check("parent_id-only response closes the request", status == 202, (status, body))

    tok_file = os.path.join(tmp, "observer-watch.token")
    with open(tok_file, "w") as fh:
        fh.write(tokens["observer"] + "\n")
    os.chmod(tok_file, 0o600)
    cmd = [nervebus_bin, "watch", "-url", stack_url(stack), "-token-file", tok_file, "-last-n", "50", "-timeout", "300ms"]
    res = subprocess.run(cmd, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=20)
    watch_out = res.stdout.decode("utf-8", "replace")
    REPORT.check("nervebus watch emits NDJSON", res.returncode == 0 and '{"seq":' in watch_out, res.stderr.decode("utf-8", "replace")[-200:])
    REPORT.check("watch output has no token", tokens["observer"] not in watch_out)

    dump = subprocess.run([sys.executable, DIGEST, "--format", "json"], input=res.stdout,
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=20)
    REPORT.check("digest json exits 0", dump.returncode == 0, dump.stderr.decode("utf-8", "replace"))
    doc = json.loads(dump.stdout.decode("utf-8"))
    open_corrs = [t["corr_id"] for t in doc.get("open_threads", [])]
    REPORT.check("open thread lists unanswered corr_id and owner/target", rq_open in open_corrs, open_corrs)
    REPORT.check("answered corr_id is closed", rq_closed not in open_corrs, open_corrs)
    REPORT.check("no_reply request is not owed a reply", rq_noreply not in open_corrs, open_corrs)
    REPORT.check("response with only parent_id closes the thread", rq_parent not in open_corrs, open_corrs)
    item = next((t for t in doc["open_threads"] if t["corr_id"] == rq_open), {})
    REPORT.check("open thread names who owes whom", item.get("team") == "team-a" and item.get("from") == "sender"
                 and item.get("to_team") == "team-b" and item.get("kind") == "request", item)
    pending_ids = [d["draft_id"] for d in doc.get("l2", {}).get("pending", [])]
    REPORT.check("digest lists the pending L2 draft", "evt_l2_draft" in pending_ids, pending_ids)
    counts = doc.get("counts", {})
    REPORT.check("digest counts blocked and error events", counts.get("blocked", 0) >= 2 and counts.get("error", 0) >= 2, counts)
    REPORT.check("digest reports skipped=0 on clean NDJSON", counts.get("skipped") == 0, counts)

    noisy = b"not json\n\n" + res.stdout + b'{"event":"reset","reason":"reset","first_seq":1,"last_seq":9}\n{"only":"noise"}\n'
    dump2 = subprocess.run([sys.executable, DIGEST, "--format", "json"], input=noisy,
                           stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=20)
    doc2 = json.loads(dump2.stdout.decode("utf-8"))
    REPORT.check("malformed lines are skipped and counted", doc2["counts"]["skipped"] == 2 and doc2["counts"]["resets"] == 1
                 and rq_open in [t["corr_id"] for t in doc2["open_threads"]], doc2["counts"])

    ndjson_path = os.path.join(tmp, "watch.ndjson")
    with open(ndjson_path, "w") as fh:
        fh.write(watch_out)
    text = subprocess.run([sys.executable, DIGEST, "--format", "text", ndjson_path],
                          stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=20)
    tdoc = text.stdout.decode("utf-8")
    REPORT.check("digest text shows open threads, L2 and alerts", text.returncode == 0 and "Open threads" in tdoc and rq_open in tdoc
                 and "L2 review:" in tdoc and "Alerts:" in tdoc and "pending" in tdoc, tdoc[:300])
    clean = tdoc + dump.stdout.decode("utf-8")
    REPORT.check("digest output contains no tokens or payload markers", all(s not in clean for s in SECRETS)
                 and "PAYLOAD_SECRET_MARKER" not in clean and "REF_SECRET_MARKER" not in clean)


def main():
    global API
    old = os.umask(0o077)
    tmp = tempfile.mkdtemp(prefix="nb-observer-test-")
    os.chmod(tmp, 0o700)
    try:
        nats_bin = drill.find_binary("NATS_SERVER_BIN", "nats-server", ("nats-server",))
        if not nats_bin:
            raise Skip("nats-server not found (NATS_SERVER_BIN, bin/nats-server or PATH)")
        bridge_bin = drill.bridge_binary(tmp)
        nervebus_bin = nervebus_binary(tmp)
        tokens = {k: secret(k) for k in ("admin", "operator", "sender", "receiver", "observer")}
        state = os.path.join(tmp, "state")
        os.mkdir(state, 0o700)
        auth_path = os.path.join(state, "auth.json")
        with open(auth_path, "w") as fh:
            json.dump([
                {"token": tokens["admin"], "name": "obs_admin", "role": "admin"},
                {"token": tokens["operator"], "name": "obs_operator", "role": "operator", "team": "team-a",
                 "allowed_workspaces": ["*"]},
                {"token": tokens["sender"], "name": "sender", "role": "agent", "team": "team-a",
                 "allowed_workspaces": ["wa"]},
                {"token": tokens["receiver"], "name": "receiver", "role": "agent", "team": "team-b",
                 "allowed_workspaces": ["wb"]},
                {"token": tokens["observer"], "name": "observer_tool", "role": "observer",
                 "allowed_teams": ["team-a", "team-b"], "allowed_workspaces": ["wa", "wb"]},
            ], fh)
        os.chmod(auth_path, 0o600)
        stack = drill.Stack(tmp, "obs", state, nats_bin, bridge_bin)
        stack.start()
        API = drill.Api(stack)
        test_notify(stack, tmp, tokens)
        test_digest(stack, tmp, tokens, nervebus_bin)
        health = API.call("GET", "/healthz")[1]
        REPORT.check("stack stayed healthy through the run", health.get("ok") is True and health.get("auth_source") == "kv", health)
        logs = read_text(os.path.join(tmp, "bridge-obs.log"))
        REPORT.check("no token appears in bridge log", all(s not in logs for s in SECRETS))
    except Skip as skip:
        print("test-observer: SKIP: %s" % skip)
        return 0
    except Exception as err:
        REPORT.check("observer test completed", False, "%s: %s" % (type(err).__name__, err))
    finally:
        for proc in reversed(TOOLS):
            try:
                stop_tool(proc)
            except Exception:
                pass
        drill.reap_children()
        shutil.rmtree(tmp, ignore_errors=True)
        os.umask(old)
    total = REPORT.passed + REPORT.failed
    print("test-observer: %d/%d checks passed" % (REPORT.passed, total))
    return 0 if REPORT.failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
