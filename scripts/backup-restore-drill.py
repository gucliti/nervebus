#!/usr/bin/env python3
"""Cold backup and restore drill for a Nervebus Hub (not part of make gate).

Starts a throwaway nats-server + bus-bridge (-auth-source=kv) on random loopback ports, writes
every kind of state the Hub keeps, stops both gracefully, takes a cold backup (one tar.gz plus a
SHA-256 file), wipes the state, verifies and restores the backup, restarts on fresh ports and
asserts that the state survived. It never touches :4222, :8080, :8081 or any real data dir.

Covers the cold backup and restore path only (not the upgrade or rollback bundle switches).
State covered (the four pieces that must stay consistent): the JetStream store, the hub ledger,
its .ckpt checkpoint and the auth seed file (auth.json is archived and its restored copy is
checked byte-for-byte; in -auth-source=kv mode it only seeds an empty KV).

Usage: make drill-backup   (or python3 scripts/backup-restore-drill.py)
Needs: Python 3.8+ (stdlib only), nats-server (bin/ or PATH or NATS_SERVER_BIN) and bin/bus-bridge
(or `go`, which then builds one). Exit 0 = all checks passed or SKIP, 1 = a check failed.
"""
import hashlib
import http.client
import json
import os
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import tempfile
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
WORKSPACE = "w"
SENDER = ("drill_send", "team-a")
RECEIVER = ("drill_recv", "team-b")
STATE_MEMBERS = ("jetstream", "hub-ledger.log", "hub-ledger.log.ckpt", "auth.json")
# The tarball must hold every one of these members (a directory entry ends with "/").
ARCHIVE_REQUIRED = ("jetstream/", "hub-ledger.log", "hub-ledger.log.ckpt", "auth.json")


class Skip(Exception):
    pass


class Report:
    """Collects check results and every printed line so the leak scan can read them back."""

    def __init__(self):
        self.lines, self.passed, self.failed = [], 0, 0

    def say(self, text):
        self.lines.append(text)
        print(text, flush=True)

    def check(self, name, ok, detail=""):
        self.passed += bool(ok)
        self.failed += not ok
        self.say("  %s %s%s" % ("ok  " if ok else "FAIL", name, "" if ok or not detail else ": " + str(detail)))
        return bool(ok)


REPORT = Report()
SECRETS = []


def secret(prefix):
    value = "nb_%s_%s" % (prefix, secrets.token_hex(12))
    SECRETS.append(value)
    return value


# ---- processes ---------------------------------------------------------------------------
CHILDREN = []


class Child:
    def __init__(self, cmd, log_path):
        self.log_path = log_path
        env = {"PATH": os.environ.get("PATH", "/usr/bin:/bin"), "HOME": os.path.dirname(log_path), "LANG": "C"}
        self.log = open(log_path, "wb")
        self.proc = subprocess.Popen(cmd, env=env, stdin=subprocess.DEVNULL, stdout=self.log,
                                     stderr=subprocess.STDOUT, cwd=ROOT)
        CHILDREN.append(self)

    def text(self):
        with open(self.log_path, "rb") as fh:
            return fh.read().decode("utf-8", "replace")

    def stop(self, timeout=20):
        """SIGTERM and wait. Returns the exit code, or None when it had to be killed."""
        code = self.proc.poll()
        if code is None:
            self.proc.terminate()
            try:
                code = self.proc.wait(timeout)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                self.proc.wait()
        self.log.close()
        return code


def reap_children():
    """Leave no orphan: stop anything still running (bridge before nats-server)."""
    for child in reversed(CHILDREN):
        if child.proc.poll() is None:
            child.stop(10)


def wait_until(fn, timeout, step=0.05):
    end = time.time() + timeout
    while time.time() < end:
        got = fn()
        if got:
            return got
        time.sleep(step)
    return None


def find_binary(env_name, local, names):
    """First existing executable among $env_name, bin/<local> and PATH names, else None."""
    cands = (os.environ.get(env_name), os.path.join(ROOT, "bin", local)) + tuple(names)
    return next((p for p in (shutil.which(c) for c in cands if c) if p), None)


def bridge_binary(tmp):
    exe = find_binary("BUS_BRIDGE_BIN", "bus-bridge", ())
    if exe:
        return exe
    if not shutil.which("go"):
        raise Skip("bin/bus-bridge missing and go not found (run make build)")
    out = os.path.join(tmp, "bus-bridge")
    subprocess.check_call(["go", "build", "-o", out, "./cmd/bridge"], cwd=ROOT, timeout=600,
                          stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL)
    return out


class Stack:
    """One nats-server + bus-bridge pair on fresh loopback ports over a given state dir."""

    def __init__(self, tmp, tag, state, nats_bin, bridge_bin):
        self.tmp, self.tag, self.state = tmp, tag, state
        self.nats_bin, self.bridge_bin = nats_bin, bridge_bin
        self.nats = self.bridge = None
        self.host, self.port = "127.0.0.1", 0

    def start(self):
        ports = os.path.join(self.tmp, "ports-" + self.tag)
        os.mkdir(ports, 0o700)
        self.nats = Child([self.nats_bin, "-a", "127.0.0.1", "-p", "-1", "-js", "-sd",
                           os.path.join(self.state, "jetstream"), "--ports_file_dir", ports],
                          os.path.join(self.tmp, "nats-%s.log" % self.tag))
        nats_url = wait_until(lambda: self._nats_url(ports), 10)
        if not nats_url:
            raise RuntimeError("nats-server wrote no ports file")
        self.bridge = Child([self.bridge_bin, "-addr", "127.0.0.1:0", "-nats", nats_url,
                             "-auth-file", os.path.join(self.state, "auth.json"), "-auth-dir", "",
                             "-auth-source=kv", "-cors-origins", "",
                             "-hub-ledger", os.path.join(self.state, "hub-ledger.log"),
                             "-log-format", "json"],
                            os.path.join(self.tmp, "bridge-%s.log" % self.tag))
        addr = wait_until(self._bridge_addr, 20)
        if not addr:
            raise RuntimeError("bridge did not start: " + self.bridge.text()[-300:])
        self.host, self.port = addr.rsplit(":", 1)[0], int(addr.rsplit(":", 1)[1])
        if not wait_until(lambda: Api(self).call("GET", "/healthz")[0] == 200, 20, 0.1):
            raise RuntimeError("bridge /healthz never became ready")

    @staticmethod
    def _nats_url(ports):
        for name in os.listdir(ports):
            try:
                with open(os.path.join(ports, name)) as fh:
                    return json.load(fh)["nats"][0]
            except (ValueError, KeyError, IndexError, OSError):
                continue
        return None

    def _bridge_addr(self):
        for line in self.bridge.text().splitlines():
            try:
                rec = json.loads(line)
            except ValueError:
                continue
            if rec.get("msg") == "bridge.listening":
                return rec.get("addr")
        return None

    def stop(self):
        """Graceful stop, bridge first. Returns (bridge_rc, nats_rc)."""
        return (self.bridge.stop() if self.bridge else 0, self.nats.stop() if self.nats else 0)

    def logs(self):
        return [c.text() for c in (self.bridge, self.nats) if c]


# ---- HTTP ---------------------------------------------------------------------------------
class Api:
    def __init__(self, stack):
        self.host, self.port = stack.host, stack.port

    def call(self, method, path, token=None, body=None):
        conn = http.client.HTTPConnection(self.host, self.port, timeout=10)
        headers = {}
        if token:
            headers["Authorization"] = "Bearer " + token
        data = None
        if body is not None:
            headers["Content-Type"] = "application/json"
            data = json.dumps(body)
        try:
            conn.request(method, path, body=data, headers=headers)
            resp = conn.getresponse()
            raw = resp.read()
            try:
                return resp.status, json.loads(raw) if raw else None
            except ValueError:
                return resp.status, None
        finally:
            conn.close()

    def frames(self, token, idle=2.0, limit=15.0):
        """Open /hub/agent and collect NDJSON frames until the stream is idle for `idle` seconds."""
        conn = http.client.HTTPConnection(self.host, self.port, timeout=10)
        got, end = [], time.time() + limit
        try:
            conn.request("GET", "/hub/agent", headers={"Authorization": "Bearer " + token})
            resp = conn.getresponse()
            if resp.status != 200:
                return got
            conn.sock.settimeout(idle)
            while time.time() < end:
                try:
                    line = resp.readline()
                except (socket.timeout, OSError):
                    break
                if not line:
                    break
                if line.strip():
                    got.append(json.loads(line))
        finally:
            conn.close()
        return got


def envelope(**extra):
    base = {"team": SENDER[1], "ws": WORKSPACE, "from": SENDER[0], "to_team": RECEIVER[1], "kind": "request"}
    base.update(extra)
    return base


def seed_auth(path, tokens):
    entries = [
        {"token": tokens["admin"], "name": "drill_admin", "role": "admin"},
        {"token": tokens["op"], "name": "drill_op", "role": "operator", "team": SENDER[1],
         "allowed_workspaces": ["*"]},
        {"token": tokens["send"], "name": SENDER[0], "role": "agent", "team": SENDER[1],
         "allowed_workspaces": [WORKSPACE]},
    ]
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    with os.fdopen(fd, "w") as fh:
        json.dump(entries, fh)


# ---- state writers --------------------------------------------------------------------------
def enroll_receiver(api, tokens):
    status, body = api.call("POST", "/api/admin/enrollments", tokens["admin"],
                            {"role": "agent", "name": RECEIVER[0], "team": RECEIVER[1],
                             "allowed_workspaces": [WORKSPACE], "ttl_seconds": 300})
    code = (body or {}).get("code") if status == 201 else None
    if code:
        SECRETS.append(code)
    status2, redeemed = api.call("POST", "/api/enroll", code) if code else (0, None)
    token = (redeemed or {}).get("token") if status2 == 201 else None
    if token:
        SECRETS.append(token)
    REPORT.check("dynamic agent enrolled through the admin API", bool(token), (status, status2))
    return token


def send(api, tokens, label, **extra):
    status, body = api.call("POST", "/api/events", tokens["send"], envelope(id="evt_drill_" + label, **extra))
    REPORT.check("sent %s" % label, status == 202, status)
    return (body or {}).get("id")


def write_state(api, tokens):
    """Returns the ids of the messages the restored Hub must still hold or must not replay."""
    recv = tokens["recv"]
    send(api, tokens, "d1", delivery="direct", to_ws=WORKSPACE, to=RECEIVER[0], summary="direct acked before backup")
    api.call("POST", "/hub/join", recv)
    first = api.frames(recv)
    ids = [f["id"] for f in first]
    REPORT.check("receiver got the first direct", ids == ["evt_drill_d1"], ids)
    status, applied = api.call("POST", "/hub/ack", recv, ids)
    REPORT.check("first direct acked before backup", applied == ids, (status, applied))
    api.call("POST", "/hub/leave", recv)
    send(api, tokens, "d2", delivery="direct", to_ws=WORKSPACE, to=RECEIVER[0], summary="direct left unacked")
    send(api, tokens, "q1", delivery="queue", summary="queue message left unacked")
    send(api, tokens, "draft", kind="artifact", artifact_type="spec", state="pending_review",
         delivery="queue", summary="L2 draft awaiting review")


# ---- backup, wipe, restore ----------------------------------------------------------------------
def sha256_file(path):
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            digest.update(chunk)
    return digest.hexdigest()


def mode(path):
    return os.stat(path).st_mode & 0o777


def cold_backup(state, out_dir):
    old = os.umask(0o077)
    try:
        os.mkdir(out_dir, 0o700)
        archive = os.path.join(out_dir, "nervebus-state.tar.gz")
        with tarfile.open(archive, "w:gz") as tar:
            for rel in STATE_MEMBERS:
                tar.add(os.path.join(state, rel), arcname=rel)
        sums = os.path.join(out_dir, "SHA256SUMS")
        with open(sums, "w") as fh:
            fh.write("%s  %s\n" % (sha256_file(archive), os.path.basename(archive)))
    finally:
        os.umask(old)
    return archive, sums


def archive_has(archive, required):
    """Return the members from `required` missing from the tarball (empty = none missing)."""
    with tarfile.open(archive, "r:gz") as tar:
        names = tar.getnames()
    missing = []
    for rel in required:
        found = any(n.startswith(rel) for n in names) if rel.endswith("/") else rel in names
        if not found:
            missing.append(rel)
    return missing


def verify_sums(archive, sums):
    with open(sums) as fh:
        want, name = fh.read().split()
    return name == os.path.basename(archive) and want == sha256_file(archive)


def safe_extract(archive, dest):
    with tarfile.open(archive, "r:gz") as tar:
        for member in tar.getmembers():
            parts = member.name.split("/")
            if member.name.startswith("/") or ".." in parts or not (member.isfile() or member.isdir()):
                raise RuntimeError("unsafe archive member: %r" % member.name)
        extra = {"filter": "data"} if hasattr(tarfile, "data_filter") else {}
        tar.extractall(dest, **extra)


def enforce_modes(state):
    for base, dirs, files in os.walk(state):
        os.chmod(base, 0o700)
        for name in files:
            os.chmod(os.path.join(base, name), 0o600)


def restore(archive, sums, state):
    old = os.umask(0o077)
    try:
        if not verify_sums(archive, sums):
            raise RuntimeError("SHA-256 mismatch: refusing to restore")
        os.mkdir(state, 0o700)
        safe_extract(archive, state)
        enforce_modes(state)
    finally:
        os.umask(old)


def loose_modes(state):
    bad = []
    for base, dirs, files in os.walk(state):
        bad += [p for p in [base] if mode(p) != 0o700]
        bad += [os.path.join(base, f) for f in files if mode(os.path.join(base, f)) != 0o600]
    return bad


# ---- assertions after restore -----------------------------------------------------------------
def find_review(api, tokens, draft_id):
    status, body = api.call("GET", "/api/reviews", tokens["op"])
    for item in (body or {}).get("reviews") or []:
        if item.get("draft_id") == draft_id:
            return status, item
    return status, None


def assert_restored(api, tokens):
    status, health = api.call("GET", "/healthz")
    health = health or {}
    REPORT.check("healthz ok, review_kv ok, auth_source kv",
                 status == 200 and health.get("ok") and health.get("review_kv") == "ok"
                 and health.get("auth_source") == "kv", health)
    status, who = api.call("GET", "/api/whoami", tokens["recv"])
    REPORT.check("enrolled agent token still authenticates",
                 status == 200 and (who or {}).get("name") == RECEIVER[0], status)
    status, entries = api.call("GET", "/api/admin/entries", tokens["admin"])
    names = [e.get("name") for e in (entries or {}).get("entries") or []]
    REPORT.check("enrolled agent listed in admin entries", RECEIVER[0] in names, names)
    status, item = find_review(api, tokens, "evt_drill_draft")
    REPORT.check("L2 draft still pending", bool(item) and item.get("status") == "pending", status)
    api.call("POST", "/hub/join", tokens["recv"])
    frames = api.frames(tokens["recv"])
    seen = sorted((f["kind"], f["id"]) for f in frames)
    REPORT.check("unacked direct and queue are delivered again",
                 seen == [("d", "evt_drill_d2"), ("q", "evt_drill_q1")], seen)
    REPORT.check("acked direct is not redelivered", all(f["id"] != "evt_drill_d1" for f in frames))
    status, _ = api.call("POST", "/api/reviews/evt_drill_draft/approve", tokens["op"], {})
    REPORT.check("restored L2 draft approves with 202", status == 202, status)


def leak_check(logs):
    haystack = "\n".join(REPORT.lines + logs)
    leaked = [s[:7] + "..." for s in SECRETS if s in haystack]
    REPORT.check("no token or enrollment code in output or process logs", not leaked, leaked)


# ---- driver ---------------------------------------------------------------------------------
def drill(tmp):
    nats_bin = find_binary("NATS_SERVER_BIN", "nats-server", ("nats-server",))
    if not nats_bin:
        raise Skip("nats-server not found (NATS_SERVER_BIN, bin/nats-server or PATH)")
    bridge_bin = bridge_binary(tmp)
    tokens = {k: secret(k) for k in ("admin", "op", "send")}
    live = os.path.join(tmp, "live")
    os.mkdir(live, 0o700)
    seed_auth(os.path.join(live, "auth.json"), tokens)
    logs = []

    stack = Stack(tmp, "a", live, nats_bin, bridge_bin)
    stack.start()
    api = Api(stack)
    tokens["recv"] = enroll_receiver(api, tokens)
    if not tokens["recv"]:
        raise RuntimeError("cannot continue without the enrolled agent")
    write_state(api, tokens)
    rcs = stack.stop()
    logs += stack.logs()
    REPORT.check("graceful SIGTERM stop of bridge and nats-server", rcs == (0, 0), rcs)
    present = [os.path.exists(os.path.join(live, m)) for m in STATE_MEMBERS]
    REPORT.check("all four state pieces exist after stop", all(present), dict(zip(STATE_MEMBERS, present)))

    auth_sha = sha256_file(os.path.join(live, "auth.json"))
    archive, sums = cold_backup(live, os.path.join(tmp, "backup"))
    missing = archive_has(archive, ARCHIVE_REQUIRED)
    REPORT.check("archive contains jetstream, hub-ledger.log, hub-ledger.log.ckpt and auth.json", not missing, missing)
    REPORT.check("archive and SHA256SUMS are 0600", mode(archive) == 0o600 and mode(sums) == 0o600,
                 (oct(mode(archive)), oct(mode(sums))))
    REPORT.check("archive SHA-256 verifies", verify_sums(archive, sums))
    shutil.rmtree(live)
    REPORT.check("state wiped before restore", not os.path.exists(live))

    restore(archive, sums, live)
    bad = loose_modes(live)
    REPORT.check("restored tree is 0700 dirs and 0600 files", not bad, bad[:3])
    restored_auth = os.path.join(live, "auth.json")
    REPORT.check("auth.json restored byte-for-byte",
                 os.path.isfile(restored_auth) and sha256_file(restored_auth) == auth_sha)
    stack = Stack(tmp, "b", live, nats_bin, bridge_bin)
    stack.start()
    assert_restored(Api(stack), tokens)
    rcs = stack.stop()
    logs += stack.logs()
    REPORT.check("graceful stop after restore", rcs == (0, 0), rcs)
    leak_check(logs)


def main():
    old_umask = os.umask(0o077)
    tmp = tempfile.mkdtemp(prefix="nb-drill-")
    os.chmod(tmp, 0o700)
    signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
    try:
        drill(tmp)
    except Skip as skip:
        print("drill-backup: SKIP: %s" % skip)
        return 0
    except Exception as err:  # reported, then cleanup runs in finally
        REPORT.check("drill completed", False, "%s: %s" % (type(err).__name__, err))
    finally:
        reap_children()
        shutil.rmtree(tmp, ignore_errors=True)
        os.umask(old_umask)
    total = REPORT.passed + REPORT.failed
    print("drill-backup: %d/%d checks passed" % (REPORT.passed, total))
    return 0 if REPORT.failed == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
