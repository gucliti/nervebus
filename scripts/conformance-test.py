#!/usr/bin/env python3
"""Black-box conformance harness for the Nervebus wire contract (Python 3.8+, stdlib only).

Part 1 drives a freshly built bus-bridge through docs/PROTOCOL.md section 10 (profiles 1-3).
Part 2 drives examples/reference-shim/nervebus_shim.py as a separate process (never imported)
through a fault-injecting loopback proxy in front of the same bridge.

Everything runs on loopback in a private 0700 temp dir with random per-run tokens, a scrubbed
child environment and a hard timeout. The temp bridge is built here and bin/ is never used.

Third-party clients: set CONFORMANCE_SHIM=/path/to/client to run Part 2 against it. The client
is started (python3 for *.py, else directly) with the minimal contract of the reference shim:
  send --id ID --to-team T --summary S [--no-reply] [--retry-delay S] [--delivery D]
  delivery EVENT_ID
  worker [--backoff-initial S] [--backoff-max S] [--idle-timeout S] [--inherit-token] -- CMD...
configured by MSGBUS_URL and MSGBUS_TOKEN_FILE or MSGBUS_TOKEN, JSON on stdout, one JSON event
per line on stderr (stream_open, reconnect{reason}, duplicate_skipped, ack_not_applied,
own_direct_skipped, own_broadcast_skipped), exit codes 0 clean, 1 runtime, 2 usage/config.
"""
import argparse
import contextlib
import glob
import hashlib
import http.client
import http.server
import json
import os
import secrets
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import traceback

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SHIM = os.environ.get("CONFORMANCE_SHIM") or os.path.join(
    ROOT, "examples", "reference-shim", "nervebus_shim.py")
HARD_TIMEOUT = int(os.environ.get("CONFORMANCE_TIMEOUT", "240"))
TEAM, WORKSPACE = "conf-team", "conf-ws"
NAMES = {"agent": "conf_agent", "helper": "conf_helper", "scoped": "conf_scoped"}
FRIEND, STRANGER = "conf-friend", "conf-stranger"  # a team the scoped token may address, and one it may not
UNI = "h\u00e9llo-\u4e16\u754c"
STRIP_PREFIXES = ("MSGBUS_", "BRIDGE_")
STRIP_NAMES = {"NATS_URL", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY", "NO_PROXY"}

TMP = ""
CHILDREN = []
SECRETS = []
OUT = []
PASSED = []
FAILED = []

RECORDER_SRC = """import hashlib, json, os, sys
env = json.loads(sys.stdin.readline() or "{}")
sha = os.environ.get("CONF_TOKEN_SHA", "")
hashed = any(hashlib.sha256(v.encode()).hexdigest() == sha for v in os.environ.values())
leaked = hashed or any(k.startswith("MSGBUS_TOKEN") for k in os.environ)
rec = {"id": env.get("id"), "summary": env.get("summary"), "argv": sys.argv[1:],
       "leaked": leaked, "delivery": os.environ.get("MSGBUS_DELIVERY")}
with open(os.environ["CONF_REC"], "a") as fh:
    fh.write(json.dumps(rec) + "\\n")
"""

HANG_SRC = """import os, subprocess, time
kid = subprocess.Popen(["sleep", "300"])
with open(os.environ["CONF_REC"], "w") as fh:
    fh.write("%d %d\\n" % (os.getpid(), kid.pid))
time.sleep(300)
"""


class Abort(Exception):
    """Harness-level failure (setup problem, hard timeout, signal)."""


# ---- reporting ------------------------------------------------------------------------
def scrub(text):
    for secret in SECRETS:
        text = text.replace(secret, "[redacted]")
    return text


def say(text):
    OUT.append(text)
    print(scrub(text), flush=True)


def check(name, ok, detail=""):
    if ok:
        PASSED.append(name)
        say("  ok   " + name)
    else:
        FAILED.append(name)
        say("  FAIL %s :: %s" % (name, detail))
    return bool(ok)


def jbody(raw):
    try:
        return json.loads(raw.decode("utf-8"))
    except (ValueError, AttributeError):
        return None


def uid(prefix):
    return "%s_%s" % (prefix, secrets.token_hex(4))


def wait_until(fn, timeout=10.0, step=0.05):
    end = time.monotonic() + timeout
    while True:
        val = fn()
        if val or time.monotonic() >= end:
            return val
        time.sleep(step)


# ---- files, env, child processes ------------------------------------------------------
def private_open(path, mode):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
    return os.fdopen(fd, mode)


def write_private(name, text):
    path = os.path.join(TMP, name)
    with private_open(path, "w") as fh:
        fh.write(text)
    return path


def clean_env(extra=None):
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(STRIP_PREFIXES) and k.upper() not in STRIP_NAMES}
    env.update(extra or {})
    return env


def read_text(path):
    try:
        with open(path, encoding="utf-8", errors="replace") as fh:
            return fh.read()
    except OSError:
        return ""


class Child:
    """A subprocess in its own session with stdout/stderr captured into private files."""

    def __init__(self, cmd, env, name, cwd=None):
        self.out = os.path.join(TMP, name + ".out")
        self.err = os.path.join(TMP, name + ".err")
        with private_open(self.out, "ab") as out, private_open(self.err, "ab") as err:
            self.proc = subprocess.Popen(cmd, env=env, cwd=cwd, stdin=subprocess.DEVNULL,
                                         stdout=out, stderr=err, start_new_session=True)
        CHILDREN.append(self)

    def text(self):
        return read_text(self.err)

    def signal_group(self, sig):
        try:
            os.killpg(self.proc.pid, sig)
        except (ProcessLookupError, PermissionError):
            pass

    def stop(self, grace=3.0):
        if self.proc.poll() is None:
            self.signal_group(signal.SIGTERM)
            try:
                self.proc.wait(grace)
            except subprocess.TimeoutExpired:
                self.signal_group(signal.SIGKILL)
                self.proc.wait(5)
        else:
            self.signal_group(signal.SIGKILL)


# ---- stack: nats-server + temp bridge --------------------------------------------------
def find_nats():
    for cand in (os.environ.get("NATS_SERVER_BIN"), os.path.join(ROOT, "bin", "nats-server"),
                 "nats-server"):
        found = shutil.which(cand) if cand else None
        if found:
            return found
    raise Abort("nats-server not found (NATS_SERVER_BIN, bin/nats-server or PATH)")


def read_ports(ports_dir):
    def poll():
        for path in glob.glob(os.path.join(ports_dir, "*.ports")):
            data = jbody(read_text(path).encode("utf-8")) or {}
            if data.get("nats"):
                return data["nats"][0]
        return None
    return wait_until(poll, 10.0, 0.05)


def start_nats():
    store, ports = os.path.join(TMP, "nats-store"), os.path.join(TMP, "nats-ports")
    os.mkdir(store, 0o700)
    os.mkdir(ports, 0o700)
    cmd = [find_nats(), "-a", "127.0.0.1", "-p", "-1", "-js", "-sd", store,
           "--ports_file_dir", ports]
    Child(cmd, clean_env(), "nats")
    url = read_ports(ports)
    if not url:
        raise Abort("nats-server wrote no ports file")
    return url


def build_bridge():
    exe = os.path.join(TMP, "bus-bridge")
    res = subprocess.run(["go", "build", "-trimpath", "-o", exe, "./cmd/bridge"], cwd=ROOT,
                         env=clean_env(), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT, timeout=600)
    if res.returncode != 0:
        raise Abort("go build failed: " + res.stdout.decode("utf-8", "replace")[-500:])
    return exe


def listening_addr(child):
    for line in child.text().splitlines():
        rec = jbody(line.encode("utf-8")) or {}
        if rec.get("msg") == "bridge.listening":
            return rec.get("addr")
    return None


def start_bridge(nats_url, auth_path):
    cmd = [build_bridge(), "-addr", "127.0.0.1:0", "-nats", nats_url, "-auth-file", auth_path,
           "-hub-ledger", os.path.join(TMP, "hub-ledger.log"), "-hub-ackwait", "1s",
           "-log-format", "json"]
    child = Child(cmd, clean_env(), "bridge")
    addr = wait_until(lambda: listening_addr(child) or child.proc.poll() is not None and "dead", 20)
    if not addr or addr == "dead":
        raise Abort("bridge did not start")
    host, port = addr.rsplit(":", 1)
    health = Api(host, int(port), "")
    if not wait_until(lambda: health.call("GET", "/healthz")[0] == 200, 20, 0.1):
        raise Abort("bridge /healthz never became ready")
    return host, int(port)


def principals(toks):
    agent = {"role": "agent", "team": TEAM, "allowed_workspaces": [WORKSPACE]}
    return [
        dict(agent, token=toks["agent"], name=NAMES["agent"]),
        dict(agent, token=toks["helper"], name=NAMES["helper"]),
        dict(agent, token=toks["scoped"], name=NAMES["scoped"], allowed_target_teams=[FRIEND]),
        {"role": "observer", "token": toks["observer"], "name": "conf_obs",
         "allowed_teams": [TEAM], "allowed_workspaces": ["*"]},
    ]


# ---- HTTP helpers for Part 1 ------------------------------------------------------------
class Api:
    def __init__(self, host, port, token):
        self.host, self.port, self.token = host, port, token

    def call(self, method, path, body=None, token=None, headers=None, raw=None, timeout=10):
        tok = self.token if token is None else token
        hdrs = {"Authorization": "Bearer " + tok} if tok else {}
        data = raw
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            hdrs["Content-Type"] = "application/json"
        hdrs.update(headers or {})
        conn = http.client.HTTPConnection(self.host, self.port, timeout=timeout)
        try:
            conn.request(method, path, body=data, headers=hdrs)
            resp = conn.getresponse()
            return resp.status, resp.read()
        except (OSError, http.client.HTTPException) as exc:
            return 0, repr(exc).encode("utf-8")
        finally:
            conn.close()


class Stream:
    """Line-buffered NDJSON/SSE reader over one GET."""

    def __init__(self, host, port, token, path="/hub/agent"):
        self.conn = http.client.HTTPConnection(host, port, timeout=5)
        self.conn.request("GET", path, headers={"Authorization": "Bearer " + token})
        self.sock = self.conn.sock
        self.resp = self.conn.getresponse()
        self.status = self.resp.status
        self.ctype = self.resp.getheader("Content-Type") or ""
        self.buf, self.eof = b"", None

    def pull(self, left):
        self.sock.settimeout(left)
        try:
            chunk = self.resp.read1(65536)
        except socket.timeout:
            return
        except (http.client.IncompleteRead, ConnectionError):
            self.eof = "abrupt"
            return
        if chunk:
            self.buf += chunk
        else:
            self.eof = "clean"

    def line(self, timeout):
        end = time.monotonic() + timeout
        while b"\n" not in self.buf:
            left = end - time.monotonic()
            if self.eof or left <= 0:
                return None
            self.pull(left)
        text, self.buf = self.buf.split(b"\n", 1)
        return text

    def frame(self, timeout=8.0):
        end = time.monotonic() + timeout
        while time.monotonic() < end:
            text = self.line(end - time.monotonic())
            if text is None:
                return None
            if text.strip():
                return jbody(text)
        return None

    def drain(self, timeout):
        end = time.monotonic() + timeout
        while not self.eof and time.monotonic() < end:
            self.line(max(0.05, end - time.monotonic()))

    def close(self):
        self.conn.close()


def envelope(eid, frm, delivery="queue", **extra):
    env = {"id": eid, "kind": "request", "delivery": delivery, "team": TEAM, "ws": WORKSPACE,
           "from": frm, "to_team": TEAM, "summary": "conformance", "no_reply": True}
    if delivery == "direct":
        env["to_ws"] = WORKSPACE
    env.update(extra)
    return env


class Ctx:
    def __init__(self, addr, toks, files):
        self.host, self.port = addr
        self.toks, self.files = toks, files
        self.agent = Api(self.host, self.port, toks["agent"])
        self.helper = Api(self.host, self.port, toks["helper"])
        self.scoped = Api(self.host, self.port, toks["scoped"])
        self.observer = Api(self.host, self.port, toks["observer"])
        self.caps, self.stream, self.p1id = [], None, ""

    def post(self, who, eid, delivery="queue", **extra):
        frm = extra.pop("frm", NAMES[who])
        env = envelope(eid, frm, delivery, **extra)
        return getattr(self, who).call("POST", "/api/events", env)

    def post_ok(self, who, eid, delivery="queue", **extra):
        status, raw = self.post(who, eid, delivery, **extra)
        if status != 202:
            raise Abort("publish %s failed: HTTP %d %s" % (eid, status, raw[:120]))

    def delivery_status(self, who, eid):
        status, raw = getattr(self, who).call("GET", "/api/delivery/" + eid)
        data = jbody(raw) or {}
        return data.get("status") if status == 200 else None

    def open_stream(self):
        self.stream = Stream(self.host, self.port, self.toks["agent"])
        return self.stream

    def ack(self, fid):
        status, raw = self.agent.call("POST", "/hub/ack", [fid])
        return status, jbody(raw)


# ---- Part 1: real bridge, PROTOCOL section 10 -------------------------------------------
def producer_checks(c):
    status, raw = c.agent.call("GET", "/healthz", token="")
    check("P1 healthz 200 ok:true", status == 200 and (jbody(raw) or {}).get("ok") is True, status)
    status, raw = c.agent.call("GET", "/api/whoami")
    me = jbody(raw) or {}
    c.caps = me.get("capabilities", [])
    ident = (me.get("team"), me.get("default_ws"), me.get("name"))
    check("P1 whoami team/default_ws/name", status == 200 and ident == (TEAM, WORKSPACE, NAMES["agent"]), ident)
    c.p1id = uid("p1")
    status, raw = c.post("agent", c.p1id)
    check("P1 publish 202 duplicate:false", status == 202 and (jbody(raw) or {}).get("duplicate") is False, status)
    status, raw = c.post("agent", c.p1id)
    check("P1 replay same id 202 duplicate:true", status == 202 and (jbody(raw) or {}).get("duplicate") is True, status)
    check("P1 whoami advertises delivery_v1", "delivery_v1" in c.caps, c.caps)
    states = ("unowned", "owned", "released", "acked")
    check("P1 delivery receipt 200 with a valid queue status",
          wait_until(lambda: c.delivery_status("agent", c.p1id) in states, 5))


def rejection_checks(c):
    status, _ = c.agent.call("GET", "/api/whoami", token="bad-" + secrets.token_hex(8))
    check("P1 invalid token -> 401", status == 401, status)
    status, _ = c.agent.call("POST", "/api/events", raw=b"{}", headers={"Content-Type": "text/plain"})
    check("P1 non-JSON Content-Type -> 415", status == 415, status)
    big = b'{"summary":"' + b"a" * 70000 + b'"}'
    status, _ = c.agent.call("POST", "/api/events", raw=big, headers={"Content-Type": "application/json"})
    check("P1 body over 64 KiB -> 413", status == 413, status)
    status, _ = c.post("agent", uid("sp"), frm=NAMES["helper"])
    check("P1 spoofed from -> 403", status == 403, status)


def target_team_checks(c):
    """A token with allowed_target_teams may address only its own team and the listed ones."""
    status, raw = c.scoped.call("GET", "/api/whoami")
    me = jbody(raw) or {}
    check("P1 whoami advertises target_teams_v1", status == 200 and "target_teams_v1" in me.get("capabilities", []), me.get("capabilities"))
    check("P1 whoami shows the scoped token's allowed_target_teams", me.get("allowed_target_teams") == [FRIEND], me.get("allowed_target_teams"))
    status, raw = c.post("scoped", uid("tt"), to_team=STRANGER)
    check("P1 scoped token to an unlisted team -> 403", status == 403 and STRANGER in raw.decode("utf-8", "replace") and FRIEND not in raw.decode("utf-8", "replace"), (status, raw[:120]))
    status, _ = c.post("scoped", uid("tt"), to_team=FRIEND)
    check("P1 scoped token to a listed team -> 202", status == 202, status)
    status, _ = c.post("scoped", uid("tt"))
    check("P1 scoped token to its own team -> 202", status == 202, status)
    status, _ = c.post("scoped", uid("tt"), reply_to={"team": STRANGER, "mode": "queue"})
    check("P1 scoped token with an unlisted reply_to.team -> 403", status == 403, status)
    status, _ = c.post("agent", uid("tt"), to_team=STRANGER)
    check("P1 an unscoped token may still address any team", status == 202, status)


def acked(c, fid):
    status, arr = c.ack(fid)
    return status == 200 and isinstance(arr, list) and fid in arr


def frame_checks(c, who, eid, want_kind, delivery="queue", **extra):
    c.post_ok(who, eid, delivery, **extra)
    frame = expect_frame(c.stream, eid)
    env = (frame or {}).get("env", {})
    return frame, frame and frame.get("kind") == want_kind and env.get("from") == NAMES[who]


def expect_frame(stream, eid, timeout=10.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        frame = stream.frame(end - time.monotonic())
        if frame is None:
            return None
        if frame.get("id") == eid:
            return frame
    return None


def worker_checks(c):
    status, raw = c.agent.call("GET", "/api/whoami")
    me = jbody(raw) or {}
    check("P2 whoami hub_v2, agent role, default_ws",
          "hub_v2" in me.get("capabilities", []) and me.get("role") == "agent" and me.get("default_ws"))
    status, raw = c.agent.call("POST", "/hub/join")
    join = jbody(raw) or {}
    check("P2 join 202 joined:true ttl_ms", status == 202 and join.get("joined") is True and join.get("ttl_ms"), status)
    stream = c.open_stream()
    check("P2 hub stream 200 application/x-ndjson", stream.status == 200 and "ndjson" in stream.ctype, stream.status)
    echo_checks(c)
    replay_check(c)
    leave_checks(c)


def echo_checks(c):
    frame = expect_frame(c.stream, c.p1id)
    own = frame and frame["kind"] == "q" and frame["env"]["from"] == NAMES["agent"]
    check("P2 own queue frame is delivered, not dropped", own, frame)
    check("P2 ack of own queue frame applied", acked(c, c.p1id))
    peer = uid("hq")
    frame, ok = frame_checks(c, "helper", peer, "q")
    check("P2 helper queue frame kind q from helper", ok, frame)
    check("P2 ack returns the applied id", acked(c, peer))
    own_d = uid("od")
    frame, ok = frame_checks(c, "agent", own_d, "d", "direct", to=NAMES["agent"])
    check("P2 own direct echoed back (kind d, from self)", ok, frame)
    check("P2 own direct ack applied", acked(c, own_d))
    own_b = uid("ob")
    frame, ok = frame_checks(c, "agent", own_b, "b", "broadcast")
    check("P2 own broadcast echoed back (kind b, from self)", ok, frame)
    status, arr = c.ack(own_b)
    check("P2 ack of broadcast frame omitted from result", status == 200 and arr == [], (status, arr))


def replay_check(c):
    rid = uid("rp")
    c.post_ok("helper", rid)
    first = expect_frame(c.stream, rid)
    c.stream.close()
    c.agent.call("POST", "/hub/join")
    c.open_stream()
    again = expect_frame(c.stream, rid)
    ok = first and again and first.get("replay") is False and again.get("replay") is True
    check("P2 unacked frame returns after reconnect with replay:true", ok, (first, again))
    check("P2 same env.id on redelivery", ok and again["env"]["id"] == rid)
    check("P2 ack after reconnect applied", acked(c, rid))


def leave_checks(c):
    status, raw = c.agent.call("POST", "/hub/leave")
    check("P2 leave 200 left:true", status == 200 and (jbody(raw) or {}).get("left") is True, status)
    c.stream.drain(5.0)
    check("P2 stream ends with clean EOF after leave", c.stream.eof == "clean", c.stream.eof)
    status, raw = c.agent.call("GET", "/hub/agent")
    check("P2 stream without join -> 403 join required", status == 403 and b"join required" in raw, status)
    status, raw = c.agent.call("POST", "/hub/ack", ["x"])
    check("P2 ack without join -> 403 join required", status == 403 and b"join required" in raw, status)
    bad = "bad-" + secrets.token_hex(8)
    check("P2 invalid token on stream -> 401", c.agent.call("GET", "/hub/agent", token=bad)[0] == 401)
    check("P2 invalid token on join -> 401", c.agent.call("POST", "/hub/join", token=bad)[0] == 401)
    check("P2 join recovers after 403", c.agent.call("POST", "/hub/join")[0] == 202)
    c.open_stream()
    status, raw = c.agent.call("POST", "/hub/leave")
    check("P2 final leave 200 left:true", status == 200 and (jbody(raw) or {}).get("left") is True, status)


def hub_cleanup(c):
    if c.stream:
        c.stream.close()
    c.agent.call("POST", "/hub/leave")


def observer_checks(c):
    status, raw = c.observer.call("GET", "/api/whoami")
    check("P3 whoami role observer", status == 200 and (jbody(raw) or {}).get("role") == "observer", status)
    sse = Stream(c.host, c.port, c.toks["observer"], "/api/stream?last_n=5")
    check("P3 /api/stream 200", sse.status == 200, sse.status)
    sse.close()
    check("P3 /api/history 200", c.observer.call("GET", "/api/history?limit=5")[0] == 200)
    status, _ = c.observer.call("POST", "/api/events", envelope(uid("ob"), "conf_obs"))
    check("P3 observer publish -> 403", status == 403, status)
    check("P3 observer hub join -> 403", c.observer.call("POST", "/hub/join")[0] == 403)


def run_real_bridge(c):
    producer_checks(c)
    rejection_checks(c)
    target_team_checks(c)
    try:
        worker_checks(c)
    finally:
        hub_cleanup(c)
    observer_checks(c)


# ---- Part 2: fault-injecting proxy ------------------------------------------------------
class Plan:
    """What the proxy does to one /hub/agent stream."""

    def __init__(self, blank=False, piece=0, dup=False, end_after=None, end_mode="clean"):
        self.blank, self.piece, self.dup = blank, piece, dup
        self.end_after, self.end_mode, self.sent = end_after, end_mode, 0


class ProxyHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *args):
        pass

    def do_GET(self):
        self.forward()

    def do_POST(self):
        self.forward()

    def route(self):
        return self.path.split("?", 1)[0]

    def fwd_headers(self):
        return {k: self.headers[k] for k in ("Authorization", "Content-Type", "Accept")
                if self.headers.get(k)}

    def forward(self):
        px = self.server.proxy
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        item = px.take_override(self.command, self.route())
        if item:
            px.record(self.command, self.route(), item[0], body)
            self.answer(*item)
        elif self.command == "GET" and self.route() == "/hub/agent":
            self.stream()
        else:
            self.relay(body)

    def answer(self, status, data=b"", headers=None):
        self.send_response(status)
        for key, val in (headers or {"Content-Type": "application/json"}).items():
            self.send_header(key, val)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def relay(self, body):
        px = self.server.proxy
        conn = http.client.HTTPConnection(*px.upstream, timeout=30)
        try:
            conn.request(self.command, self.path, body=body or None, headers=self.fwd_headers())
            resp = conn.getresponse()
            data = resp.read()
            px.record(self.command, self.route(), resp.status, body)
            ctype = resp.getheader("Content-Type") or "application/json"
            self.answer(resp.status, data, {"Content-Type": ctype})
        finally:
            conn.close()

    def stream(self):
        px = self.server.proxy
        plan = px.next_plan()
        conn = http.client.HTTPConnection(*px.upstream, timeout=60)
        px.track(conn)
        try:
            conn.request("GET", self.path, headers=self.fwd_headers())
            resp = conn.getresponse()
            px.record("GET", self.route(), resp.status)
            if resp.status != 200:
                self.answer(resp.status, resp.read(), {"Content-Type": "text/plain"})
                return
            self.start_stream()
            self.pump(resp, plan)
        except (OSError, http.client.HTTPException):
            pass
        finally:
            conn.close()
            self.close_connection = True

    def start_stream(self):
        self.send_response(200)
        self.send_header("Content-Type", "application/x-ndjson")
        self.send_header("Transfer-Encoding", "chunked")
        self.end_headers()

    def chunk(self, data):
        self.wfile.write(b"%x\r\n%s\r\n" % (len(data), data))

    def pump(self, resp, plan):
        buf = b""
        if plan.blank:
            self.chunk(b"\n\n")
        while True:
            data = resp.read1(65536)
            if not data:
                self.end("clean")
                return
            buf += data
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                if not self.emit(line + b"\n", plan):
                    return

    def emit(self, line, plan):
        if not line.strip():
            self.chunk(line)
            return True
        for _ in range(2 if plan.dup else 1):
            if plan.blank:
                self.chunk(b"\n")
            self.send_line(line, plan.piece)
        plan.sent += 1
        done = plan.end_after is not None and plan.sent >= plan.end_after
        if done:
            self.end(plan.end_mode)
        return not done

    def send_line(self, line, piece):
        if piece <= 0:
            self.chunk(line)
            return
        for i in range(0, len(line), piece):
            self.chunk(line[i:i + piece])
            time.sleep(0.003)

    def end(self, mode):
        if mode == "clean":
            self.wfile.write(b"0\r\n\r\n")
        else:
            self.connection.shutdown(socket.SHUT_RDWR)


class QuietServer(http.server.ThreadingHTTPServer):
    daemon_threads = True

    def handle_error(self, request, client_address):
        pass  # resets are the point of the fault injection


class Proxy:
    def __init__(self, upstream):
        self.upstream = upstream
        self.lock = threading.Lock()
        self.log, self.overrides, self.plans, self.conns, self.nstream = [], {}, [], [], 0
        self.server = QuietServer(("127.0.0.1", 0), ProxyHandler)
        self.server.proxy = self
        self.url = "http://127.0.0.1:%d" % self.server.server_address[1]
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def override(self, method, path, items):
        with self.lock:
            self.overrides[(method, path)] = list(items)

    def take_override(self, method, path):
        with self.lock:
            items = self.overrides.get((method, path))
            item = items.pop(0) if items else None
        return item() if callable(item) else item

    def next_plan(self):
        with self.lock:
            idx, self.nstream = self.nstream, self.nstream + 1
            return self.plans[idx] if idx < len(self.plans) else Plan()

    def track(self, conn):
        with self.lock:
            self.conns.append(conn)

    def record(self, method, path, status, body=None):
        try:
            rid = json.loads(body).get("id") if body else None
        except (ValueError, AttributeError):
            rid = None
        with self.lock:
            self.log.append((method, path, status, rid))

    def entries(self, method, path, status=None, rid=None):
        with self.lock:
            return [e for e in self.log if e[0] == method and e[1] == path
                    and (status is None or e[2] == status) and (rid is None or e[3] == rid)]

    def count(self, method, path, status=None, rid=None):
        return len(self.entries(method, path, status, rid))

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        with self.lock:
            for conn in self.conns:
                with contextlib.suppress(OSError, AttributeError):
                    conn.sock.shutdown(socket.SHUT_RDWR)


class SinkHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass

    def do_GET(self):
        self.server.hits.append(self.headers.get("Authorization"))
        self.send_response(200)
        self.send_header("Content-Length", "0")
        self.end_headers()


class Scenario:
    def __init__(self, c, name):
        self.c, self.name = c, name
        self.px = Proxy((c.host, c.port))
        self.rec = os.path.join(TMP, name + ".rec")
        self.shim = None

    def shim_env(self, extra=None, token=True):
        env = {"MSGBUS_URL": self.px.url, "CONF_REC": self.rec,
               "CONF_TOKEN_SHA": hashlib.sha256(self.c.toks["agent"].encode()).hexdigest()}
        if token:
            env["MSGBUS_TOKEN_FILE"] = self.c.files["agent"]
        env.update(extra or {})
        return clean_env(env)

    def start_worker(self, env=None, args=(), handler=None, token=True):
        fast = ["--backoff-initial", "0.05", "--backoff-max", "0.2", "--idle-timeout", "5"]
        tail = handler or [sys.executable, os.path.join(TMP, "recorder.py")]
        cmd = shim_cmd() + ["worker"] + fast + list(args) + ["--"] + tail
        self.shim = Child(cmd, self.shim_env(env, token), self.name + "-shim")

    def run_cli(self, args, token=True, timeout=40, env=None):
        res = subprocess.run(shim_cmd() + args, env=self.shim_env(env, token),
                             stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                             stderr=subprocess.PIPE, timeout=timeout)
        out, err = res.stdout.decode("utf-8", "replace"), res.stderr.decode("utf-8", "replace")
        OUT.extend([out, err])
        return res.returncode, out, err

    def wait_log(self, needle, timeout=10.0):
        return wait_until(lambda: needle in self.shim.text(), timeout)

    def wait_exit(self, timeout):
        try:
            return self.shim.proc.wait(timeout)
        except subprocess.TimeoutExpired:
            return None

    def records(self, eid=None):
        recs = [jbody(line.encode()) for line in read_text(self.rec).splitlines()]
        return [r for r in recs if r and (eid is None or r.get("id") == eid)]

    def wait_records(self, eid, timeout=15.0):
        if not wait_until(lambda: self.records(eid), timeout):
            return []
        time.sleep(0.5)
        return self.records(eid)

    def close(self):
        if self.shim:
            self.shim.stop(8.0)
        self.px.close()


@contextlib.contextmanager
def scenario(c, name, *plans):
    sc = Scenario(c, name)
    sc.px.plans = list(plans)
    try:
        yield sc
    finally:
        sc.close()


def shim_cmd():
    return [sys.executable, SHIM] if SHIM.endswith(".py") else [SHIM]


def write_scripts():
    write_private("recorder.py", RECORDER_SRC)
    write_private("hang.py", HANG_SRC)


BASIC = [
    ("framing", [Plan(blank=True, piece=7)], {}, "stream_open"),
    ("dup", [Plan(dup=True)], {}, "duplicate_skipped"),
    ("ack", [], {("POST", "/hub/ack"): [(200, b"[]"), (200, b'["other_id"]')]}, "ack_not_applied"),
    ("joinreq", [], {("GET", "/hub/agent"): [(403, b"join required before hub agent stream")]},
     "join_required"),
]


def basic_case(c, name, plans, overrides, needle):
    with scenario(c, name, *plans) as sc:
        for (method, path), items in overrides.items():
            sc.px.override(method, path, items)
        sc.start_worker()
        sc.wait_log("stream_open")
        eid = uid(name[:4])
        c.post_ok("helper", eid, summary=UNI)
        recs = sc.wait_records(eid)
        check("shim %s: handled once, payload intact" % name,
              len(recs) == 1 and recs[0]["summary"] == UNI, recs)
        check("shim %s: logged %s" % (name, needle), sc.wait_log(needle))
        check("shim %s: delivery ends acked" % name,
              wait_until(lambda: c.delivery_status("helper", eid) == "acked", 15))
        check("shim %s: still handled once after redelivery" % name, len(sc.records(eid)) == 1)


def reconnect_case(c):
    plans = [Plan(end_after=1, end_mode="clean"), Plan(end_after=1, end_mode="abrupt")]
    ids = [uid("eo") for _ in range(3)]
    for eid in ids:
        c.post_ok("helper", eid)
    with scenario(c, "eof", *plans) as sc:
        sc.start_worker()
        for eid in ids:
            check("shim eof: %s handled exactly once" % eid, len(sc.wait_records(eid)) == 1)
        log = sc.shim.text()
        check("shim eof: reconnected after clean EOF", '"reason": "eof"' in log)
        check("shim eof: reconnected after abrupt drop", '"reason": "transport_' in log)
        check("shim eof: rejoined before each stream", sc.px.count("POST", "/hub/join") >= 3)


TERMINAL = [(401, 1), (403, 1)]


def terminal_case(c, status, max_joins):
    with scenario(c, "term%d" % status) as sc:
        sc.px.override("POST", "/hub/join", [(status, b'{"error":"nope"}')] * 5)
        sc.start_worker()
        code = sc.wait_exit(10)
        joins = sc.px.count("POST", "/hub/join")
        check("shim join %d: exit 1, no reconnect loop" % status, code == 1 and joins <= max_joins,
              (code, joins))


def signal_case(c, sig):
    with scenario(c, "sig%d" % sig) as sc:
        sc.start_worker()
        sc.wait_log("stream_open")
        sc.shim.proc.send_signal(sig)
        code = sc.wait_exit(5)
        check("shim signal %d: exit 0 within 5s" % sig, code == 0, code)
        check("shim signal %d: POST /hub/leave 200" % sig, sc.px.count("POST", "/hub/leave", 200) == 1)


def own_case(c):
    ids = {n: uid(n) for n in ("ob", "od", "oq", "pd", "pb")}
    with scenario(c, "self") as sc:
        sc.start_worker()
        sc.wait_log("stream_open")
        c.post_ok("agent", ids["ob"], "broadcast")
        c.post_ok("agent", ids["od"], "direct", to=NAMES["agent"])
        c.post_ok("agent", ids["oq"])
        c.post_ok("helper", ids["pd"], "direct", to=NAMES["agent"])
        c.post_ok("helper", ids["pb"], "broadcast")
        for key, label in (("oq", "own queue"), ("pd", "peer direct"), ("pb", "peer broadcast")):
            check("shim self: %s is handled once" % label, len(sc.wait_records(ids[key])) == 1)
        check("shim self: own broadcast skipped", sc.records(ids["ob"]) == [] and sc.wait_log("own_broadcast_skipped"))
        check("shim self: own direct skipped", sc.records(ids["od"]) == [] and sc.wait_log("own_direct_skipped"))
        check("shim self: own direct acked before skip",
              wait_until(lambda: c.delivery_status("agent", ids["od"]) == "acked", 10))


TOKEN_CASES = [("env", (), False, True), ("inherit", ("--inherit-token",), True, True),
               ("envonly", (), False, False)]


def token_case(c, name, args, expect_leak, use_file):
    marker = os.path.join(TMP, name + ".pwned")
    meta = "x; touch %s; $(touch %s) `touch %s`" % (marker, marker, marker)
    with scenario(c, name) as sc:
        sc.start_worker(env={"MSGBUS_TOKEN": c.toks["agent"]}, args=args, token=use_file,
                        handler=[sys.executable, os.path.join(TMP, "recorder.py"), "--tag", meta])
        sc.wait_log("stream_open")
        eid = uid("en")
        c.post_ok("helper", eid)
        recs = sc.wait_records(eid)
        rec = recs[0] if recs else {}
        check("shim %s: handler token env present=%s" % (name, expect_leak), rec.get("leaked") is expect_leak, rec)
        check("shim %s: argv passed verbatim" % name, rec.get("argv") == ["--tag", meta], rec)
        check("shim %s: shell metacharacters not executed" % name, not os.path.exists(marker))


def send_args(eid, *more):
    return ["send", "--id", eid, "--to-team", TEAM, "--summary", "conformance", "--no-reply",
            "--retry-delay", "0.05"] + list(more)


def producer_case(c):
    with scenario(c, "producer") as sc:
        eid = uid("pr")
        code1, out1, _ = sc.run_cli(send_args(eid))
        code2, out2, _ = sc.run_cli(send_args(eid))
        check("shim send: first 202 duplicate:false", code1 == 0 and (jbody(out1.encode()) or {}).get("duplicate") is False, out1)
        check("shim send: repeat 202 duplicate:true", code2 == 0 and (jbody(out2.encode()) or {}).get("duplicate") is True, out2)
        code, out, _ = sc.run_cli(["delivery", eid])
        check("shim delivery: prints the receipt", code == 0 and (jbody(out.encode()) or {}).get("id") == eid, out)
        retry_checks(c, sc)
    rotation_case(c)


def retry_checks(c, sc):
    cases = (
        ("5xx retried with the same id", [(503, b"busy")] * 2, [], 0, 3),
        ("4xx not retried", [], ["--delivery", "bogus"], 1, 1),
        ("401 with an unchanged token file is not resent", [(401, b"no")] * 5, [], 1, 1),
    )
    for label, overrides, more, want_code, want_posts in cases:
        eid = uid("rt")
        sc.px.override("POST", "/api/events", overrides)
        code, _, _ = sc.run_cli(send_args(eid, *more))
        posts = sc.px.count("POST", "/api/events", rid=eid)
        check("shim send: " + label, code == want_code and posts == want_posts, (code, posts))
        sc.px.override("POST", "/api/events", [])


def rotate_to(path, token):
    tmp = path + ".new"
    with private_open(tmp, "w") as fh:
        fh.write(token + "\n")
    os.replace(tmp, path)
    return (401, b"expired")


def rotation_case(c):
    path = write_private("rotate.tok", "stale-" + secrets.token_hex(8) + "\n")
    me = {"team": TEAM, "default_ws": WORKSPACE, "name": NAMES["agent"]}
    with scenario(c, "rotate") as sc:
        sc.px.override("GET", "/api/whoami", [(200, json.dumps(me).encode())])
        sc.px.override("POST", "/api/events", [lambda: rotate_to(path, c.toks["agent"])])
        eid = uid("ro")
        code, out, _ = sc.run_cli(send_args(eid), env={"MSGBUS_TOKEN_FILE": path})
        posts = sc.px.entries("POST", "/api/events", rid=eid)
        check("shim send: 401 then rotated token file -> exactly one retry, 202",
              code == 0 and [e[2] for e in posts] == [401, 202], (code, posts, out))


def redirect_case(c):
    sink = http.server.ThreadingHTTPServer(("127.0.0.1", 0), SinkHandler)
    sink.hits = []
    threading.Thread(target=sink.serve_forever, daemon=True).start()
    try:
        with scenario(c, "redirect") as sc:
            loc = "http://127.0.0.1:%d/steal" % sink.server_address[1]
            sc.px.override("GET", "/api/whoami", [(302, b"", {"Location": loc})])
            code, _, _ = sc.run_cli(["delivery", "abc"])
            check("shim: 3xx is an error and is not followed", code == 1 and sink.hits == [], (code, sink.hits))
    finally:
        sink.shutdown()
        sink.server_close()


def cli_case(c):
    with scenario(c, "cli") as sc:
        code, _, err = sc.run_cli(["delivery", "abc"], token=False)
        check("shim: no token exits 2 without a request", code == 2 and not sc.px.log, (code, err))
        for label, args in (("--token flag", ["--token", "x", "delivery", "abc"]),
                            ("--insecure flag", ["--insecure", "delivery", "abc"]),
                            ("worker --insecure", ["worker", "--insecure", "--", "true"])):
            check("shim: %s refused" % label, sc.run_cli(args)[0] == 2)
        check("shim: refused flags made no request", not sc.px.log)


def hang_case(c):
    with scenario(c, "hang") as sc:
        sc.start_worker(handler=[sys.executable, os.path.join(TMP, "hang.py")])
        sc.wait_log("stream_open")
        c.post_ok("helper", uid("hg"))
        pids = wait_until(lambda: read_text(sc.rec).split(), 10)
        sc.shim.proc.send_signal(signal.SIGTERM)
        code = sc.wait_exit(10)
        gone = [wait_until(lambda p=int(p): not pid_alive(p), 5) for p in (pids or [])]
        check("shim: SIGTERM mid-handler exits 0", code == 0, code)
        check("shim: handler process group is gone", len(gone) == 2 and all(gone), (pids, gone))


def pid_alive(pid):
    try:
        with open("/proc/%d/stat" % pid) as fh:
            return fh.read().rsplit(")", 1)[1].split()[0] != "Z"
    except OSError:
        return False


def run_shim_cases(c):
    write_scripts()
    for case in BASIC:
        basic_case(c, *case)
    reconnect_case(c)
    for status, joins in TERMINAL:
        terminal_case(c, status, joins)
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal_case(c, sig)
    own_case(c)
    for case in TOKEN_CASES:
        token_case(c, *case)
    producer_case(c)
    redirect_case(c)
    cli_case(c)
    hang_case(c)


# ---- run --------------------------------------------------------------------------------
def leak_scan():
    keep = {os.path.join(TMP, n) for n in ("principals.json", "agent.tok", "helper.tok", "observer.tok", "scoped.tok", "rotate.tok")}
    hits = []
    for root, _, names in os.walk(TMP):
        for name in names:
            path = os.path.join(root, name)
            if path in keep or os.path.getsize(path) > 64 << 20:
                continue
            with open(path, "rb") as fh:
                data = fh.read()
            if any(s.encode() in data for s in SECRETS):
                hits.append(os.path.relpath(path, TMP))
    text = "\n".join(OUT)
    check("no token in any output or artifact", not hits and not any(s in text for s in SECRETS), hits)


def start_stack():
    toks = {n: "cf" + secrets.token_hex(24) for n in ("agent", "helper", "observer", "scoped")}
    SECRETS.extend(toks.values())
    files = {n: write_private(n + ".tok", t + "\n") for n, t in toks.items()}
    auth = write_private("principals.json", json.dumps(principals(toks)))
    return Ctx(start_bridge(start_nats(), auth), toks, files)


def run_all():
    c = start_stack()
    say("== Part 1: real bridge, PROTOCOL section 10")
    run_real_bridge(c)
    say("== Part 2: reference shim behind a fault-injecting proxy")
    run_shim_cases(c)
    leak_scan()


def on_signal(signum, _frame):
    raise Abort("interrupted (signal %d or hard timeout %ds)" % (signum, HARD_TIMEOUT))


def cleanup():
    signal.alarm(0)
    if FAILED:
        bridge = [ch for ch in CHILDREN if ch.err.endswith("bridge.err")]
        for ch in bridge:
            say("-- bridge log tail --\n" + "\n".join(ch.text().splitlines()[-15:]))
    for child in reversed(CHILDREN):
        child.stop(3.0)
    shutil.rmtree(TMP, ignore_errors=True)


def main():
    global TMP
    argparse.ArgumentParser(description=__doc__.split("\n")[0]).parse_args()
    TMP = tempfile.mkdtemp(prefix="nbconf-")
    os.chmod(TMP, 0o700)
    for sig in (signal.SIGALRM, signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, on_signal)
    signal.alarm(HARD_TIMEOUT)
    try:
        run_all()
    except Abort as exc:
        check("harness", False, exc)
    except Exception:  # report, then fail
        check("harness", False, traceback.format_exc())
    finally:
        cleanup()
    say("conformance: %d passed, %d failed" % (len(PASSED), len(FAILED)))
    return 1 if FAILED else 0


if __name__ == "__main__":
    sys.exit(main())
