#!/usr/bin/env python3
"""Reference Nervebus client shim (Python 3.8+, standard library only).

A readable reference for the PROTOCOL.md Profile 1 (producer) and Profile 2
(hub worker) wire behavior. It is not an SDK and not a supported client.

  nervebus_shim.py send --id ID --to-team T --summary S [...]
  nervebus_shim.py delivery EVENT_ID
  nervebus_shim.py worker [options] -- CMD [ARG ...]

Environment: MSGBUS_URL (default http://127.0.0.1:8081), and the bearer token
from MSGBUS_TOKEN_FILE (preferred) or MSGBUS_TOKEN. The token is never read
from argv and never printed.
"""
import argparse
import collections
import http.client
import json
import os
import random
import re
import signal
import socket
import ssl
import subprocess
import sys
import threading
import time
import urllib.parse

DEFAULT_URL = "http://127.0.0.1:8081"
ID_RE = re.compile(r"^[a-zA-Z0-9_-]{1,64}$")
NET_ERRORS = (OSError, http.client.HTTPException)
MAX_LINE = 1 << 20
SECRETS = set()


class Fatal(Exception):
    """Error that retrying cannot fix. code 2 = bad usage or configuration, 1 = runtime."""

    def __init__(self, message, code=1):
        super().__init__(message)
        self.code = code


class Terminal(Exception):
    """The bridge refused this identity for good (401 or a non-recoverable 403)."""


class Retry(Exception):
    """The current session is over; reconnect after a backoff."""


def redact(text):
    for secret in SECRETS:
        text = text.replace(secret, "[redacted]")
    return text


def log(event, **fields):
    fields["event"] = event
    line = json.dumps(fields, sort_keys=True, default=str)
    sys.stderr.write(redact(line) + "\n")
    sys.stderr.flush()


class TokenSource:
    """Bearer token from MSGBUS_TOKEN_FILE (re-read on demand) or MSGBUS_TOKEN."""

    def __init__(self, env):
        self.path = env.get("MSGBUS_TOKEN_FILE", "")
        self.static = env.get("MSGBUS_TOKEN", "")
        self.value = ""
        self.reload()

    def reload(self):
        """Re-read the token. Returns True when the value changed; fails closed on read errors."""
        old = self.value
        text = self.static
        if self.path:
            try:
                with open(self.path, encoding="utf-8") as fh:
                    text = fh.read()
            except OSError as exc:
                raise Fatal("cannot read MSGBUS_TOKEN_FILE: %s" % exc.strerror, 2)
        token = text.strip()
        if not token or re.search(r"\s", token):
            raise Fatal("no bearer token: set MSGBUS_TOKEN_FILE (preferred) or MSGBUS_TOKEN", 2)
        self.value = token
        SECRETS.add(token)
        return token != old


class Bridge:
    """HTTP access to one bridge. Redirects are errors; TLS is always verified."""

    def __init__(self, base_url, tokens):
        parts = urllib.parse.urlsplit(base_url)
        if parts.scheme not in ("http", "https") or not parts.hostname:
            raise Fatal("MSGBUS_URL must look like http(s)://host[:port]", 2)
        if parts.username or parts.password:
            raise Fatal("MSGBUS_URL must not carry credentials", 2)
        self.parts = parts
        self.prefix = parts.path.rstrip("/")
        self.tokens = tokens

    def _connect(self, timeout):
        host, port = self.parts.hostname, self.parts.port
        if self.parts.scheme == "https":
            ctx = ssl.create_default_context()
            return http.client.HTTPSConnection(host, port, timeout=timeout, context=ctx)
        return http.client.HTTPConnection(host, port, timeout=timeout)

    def _send(self, method, path, body, timeout):
        conn = self._connect(timeout)
        headers = {"Authorization": "Bearer " + self.tokens.value, "Accept": "application/json"}
        data = None
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        try:
            conn.request(method, self.prefix + path, body=data, headers=headers)
            conn.nb_sock = conn.sock  # http.client drops conn.sock on Connection: close
            return conn, conn.getresponse()
        except ssl.SSLCertVerificationError:
            conn.close()
            raise Fatal("TLS certificate verification failed")
        except BaseException:
            conn.close()
            raise

    def open(self, method, path, body=None, timeout=15.0):
        """Send a request. On 401 retry once, and only when MSGBUS_TOKEN_FILE now holds a different
        token (rotated). An unchanged file sends nothing more and the 401 is returned; an unreadable
        or empty file fails closed by raising Fatal. Returns (conn, resp)."""
        conn, resp = self._send(method, path, body, timeout)
        if resp.status == 401 and self.tokens.path:
            if self.rotated(conn):
                conn, resp = self._send(method, path, body, timeout)
        if 300 <= resp.status < 400:
            conn.close()
            raise Fatal("redirect refused (HTTP %d): not forwarding credentials" % resp.status)
        return conn, resp

    def rotated(self, conn):
        """True when the token file changed; closes conn then (the caller resends)."""
        try:
            changed = self.tokens.reload()
        except Fatal:
            conn.close()
            raise
        if changed:
            conn.close()
        return changed

    def call(self, method, path, body=None, timeout=15.0):
        """One complete request/response. Returns (status, raw body bytes)."""
        conn, resp = self.open(method, path, body, timeout)
        try:
            return resp.status, resp.read(MAX_LINE)
        finally:
            conn.close()

    def whoami(self):
        status, raw = self.call("GET", "/api/whoami")
        if status != 200:
            raise Fatal("whoami failed: HTTP %d" % status)
        return json.loads(raw.decode("utf-8"))


def build_envelope(args, me):
    env = {"id": args.id, "kind": args.kind, "delivery": args.delivery, "team": me["team"],
           "ws": args.ws or me["default_ws"], "from": me["name"], "to_team": args.to_team}
    optional = {"to_ws": args.to_ws, "to": args.to, "summary": args.summary,
                "trace_id": args.trace_id, "corr_id": args.corr_id}
    env.update({k: v for k, v in optional.items() if v})
    if args.no_reply:
        env["no_reply"] = True
    if args.payload_json:
        env["payload"] = json.loads(args.payload_json)
    return env


def cmd_send(args, bridge):
    if not ID_RE.match(args.id):
        raise Fatal("--id must match ^[a-zA-Z0-9_-]{1,64}$", 2)
    env = build_envelope(args, bridge.whoami())
    delay = args.retry_delay
    for attempt in range(args.retries + 1):
        status, raw = -1, b""
        try:
            status, raw = bridge.call("POST", "/api/events", env)
        except NET_ERRORS as exc:
            log("send_transport_error", attempt=attempt, error=type(exc).__name__)
        if status == 202:
            return report_accepted(raw)
        if 400 <= status < 500:
            raise Fatal("send rejected: HTTP %d %s" % (status, raw[:200].decode("utf-8", "replace")))
        log("send_retry", attempt=attempt, status=status)
        time.sleep(delay)
        delay *= 2
    raise Fatal("send failed after %d attempts" % (args.retries + 1))


def report_accepted(raw):
    text = raw.decode("utf-8").strip()
    log("send_accepted", duplicate=bool(json.loads(text).get("duplicate")))
    print(text)
    return 0


def cmd_delivery(args, bridge):
    if not ID_RE.match(args.event_id):
        raise Fatal("event id must match ^[a-zA-Z0-9_-]{1,64}$", 2)
    if "delivery_v1" not in bridge.whoami().get("capabilities", []):
        raise Fatal("bridge does not advertise delivery_v1")
    status, raw = bridge.call("GET", "/api/delivery/" + urllib.parse.quote(args.event_id, safe=""))
    if status != 200:
        raise Fatal("delivery lookup failed: HTTP %d" % status)
    print(raw.decode("utf-8").strip())
    return 0


class Backoff:
    def __init__(self, initial, cap):
        self.initial, self.cap, self.cur = initial, cap, initial

    def next(self):
        delay = random.uniform(self.cur / 2, self.cur)
        self.cur = min(self.cur * 2, self.cap)
        return delay

    def reset(self):
        self.cur = self.initial


class Dedup:
    """Bounded in-memory set of handled event ids, optionally mirrored to a 0600 file."""

    def __init__(self, path, limit=10000):
        self.ids = collections.OrderedDict()
        self.limit = limit
        self.fh = None
        if path:
            self._load(path)
            fd = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600)
            self.fh = os.fdopen(fd, "a", encoding="utf-8")

    def _load(self, path):
        try:
            with open(path, encoding="utf-8") as fh:
                for line in fh:
                    if ID_RE.match(line.strip()):
                        self.ids[line.strip()] = True
        except FileNotFoundError:
            pass

    def has(self, eid):
        return eid in self.ids

    def add(self, eid):
        if eid in self.ids:
            return
        self.ids[eid] = True
        while len(self.ids) > self.limit:
            self.ids.popitem(last=False)
        if self.fh:
            self.fh.write(eid + "\n")
            self.fh.flush()


def child_env(inherit_token, frame):
    env = dict(os.environ)
    if not inherit_token:
        env.pop("MSGBUS_TOKEN", None)
        env.pop("MSGBUS_TOKEN_FILE", None)
    names = {"q": "queue", "d": "direct", "b": "broadcast"}
    env["MSGBUS_EVENT_ID"] = str(frame["env"].get("id", frame["id"]))
    env["MSGBUS_DELIVERY"] = names[frame["kind"]]
    if frame["env"].get("no_reply"):
        env["MSGBUS_NO_REPLY"] = "1"
    return env


def kill_group(proc, grace=2.0):
    if proc.poll() is not None:
        return
    for sig, wait in ((signal.SIGTERM, grace), (signal.SIGKILL, 5.0)):
        try:
            os.killpg(proc.pid, sig)
        except (ProcessLookupError, PermissionError):
            return
        try:
            proc.wait(timeout=wait)
            return
        except subprocess.TimeoutExpired:
            continue


def feed_stdin(proc, data):
    try:
        proc.stdin.write(data)
    except OSError:
        pass
    finally:
        try:
            proc.stdin.close()
        except OSError:
            pass


class Worker:
    """Profile 2: join, stream, dedup, run the handler argv, ack, reconnect, leave."""

    def __init__(self, bridge, argv, opts):
        self.bridge, self.argv, self.opts = bridge, argv, opts
        self.stop = threading.Event()
        self.active = None
        self.joined = False
        self.me = None
        self.seen = Dedup(opts.dedup_file)

    # ---- lifecycle -------------------------------------------------------
    def request_stop(self, *_):
        self.stop.set()
        self.wake()

    def wake(self):
        sock = getattr(self.active, "nb_sock", None)
        if sock is not None:
            try:
                sock.shutdown(socket.SHUT_RDWR)
            except OSError:
                pass

    def preflight(self):
        me = self.bridge.whoami()
        ok = ("hub_v2" in me.get("capabilities", []) and me.get("role") == "agent"
              and me.get("default_ws") and me.get("allowed_workspaces") == [me.get("default_ws")])
        if not ok:
            raise Fatal("identity is not a hub worker: need hub_v2 and an agent token with exactly one workspace")
        self.me = (me["team"], me["default_ws"], me["name"])

    def run(self):
        self.preflight()
        try:
            return self.loop()
        finally:
            self.leave()

    def loop(self):
        backoff = Backoff(self.opts.backoff_initial, self.opts.backoff_max)
        code = 0
        while not self.stop.is_set():
            try:
                reason = self.session(backoff)
            except Terminal as exc:
                log("terminal", reason=str(exc))
                code = 1
                break
            except NET_ERRORS as exc:
                reason = "transport_" + type(exc).__name__
            except Retry as exc:
                reason = str(exc)
            if self.stop.is_set():
                break
            log("reconnect", reason=reason)
            self.stop.wait(backoff.next())
        return code

    def leave(self):
        if not self.joined:
            return
        try:
            status, _ = self.bridge.call("POST", "/hub/leave", timeout=5.0)
            log("left", status=status)
        except (Fatal,) + NET_ERRORS as exc:
            log("leave_failed", error=type(exc).__name__)
        self.joined = False

    # ---- one connection ---------------------------------------------------
    def join(self):
        status, raw = self.bridge.call("POST", "/hub/join")
        if status == 202:
            self.joined = True
            return
        if status in (401, 403):
            raise Terminal("join_%d" % status)
        raise Retry("join_%d" % status)

    def open_stream(self):
        conn, resp = self.bridge.open("GET", "/hub/agent", timeout=self.opts.idle_timeout)
        if resp.status == 200:
            return conn, resp
        body = resp.read(512)
        conn.close()
        if resp.status == 403 and b"join required" in body:
            raise Retry("join_required")
        if resp.status in (401, 403):
            raise Terminal("stream_%d" % resp.status)
        raise Retry("stream_%d" % resp.status)

    def session(self, backoff):
        self.join()
        conn, resp = self.open_stream()
        self.active = conn
        try:
            if self.stop.is_set():
                self.wake()
            backoff.reset()
            log("stream_open")
            return self.read_frames(resp)
        finally:
            self.active = None
            conn.close()

    def read_frames(self, resp):
        buf = b""
        while not self.stop.is_set():
            chunk = resp.read1(65536)
            if not chunk:
                return "eof"
            buf += chunk
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                self.on_line(line)
            if len(buf) > MAX_LINE:
                raise Retry("line_too_long")
        return "stopped"

    # ---- frames -----------------------------------------------------------
    def parse(self, line):
        if not line.strip():
            return None
        try:
            frame = json.loads(line.decode("utf-8"))
            if frame["kind"] in ("q", "d", "b") and isinstance(frame["env"], dict) \
                    and isinstance(frame["id"], str):
                return frame
        except (ValueError, KeyError, TypeError):
            pass
        log("bad_frame")
        return None

    def is_self(self, env):
        return (env.get("team"), env.get("ws"), env.get("from")) == self.me

    def on_line(self, line):
        frame = self.parse(line)
        if frame is None:
            return
        kind, fid, env = frame["kind"], frame["id"], frame["env"]
        eid = str(env.get("id") or fid)
        if self.is_self(env) and kind == "b":
            log("own_broadcast_skipped", id=fid)
        elif self.is_self(env) and kind == "d":
            self.seen.add(eid)
            self.ack(fid)
            log("own_direct_skipped", id=fid)
        elif self.seen.has(eid):
            log("duplicate_skipped", id=fid)
            if kind != "b":
                self.ack(fid)
        elif self.handle(frame):
            self.seen.add(eid)
            if kind != "b":
                self.ack(fid)

    def ack(self, fid):
        for _ in range(2):
            status, raw = self.bridge.call("POST", "/hub/ack", [fid])
            if status == 403 and b"join required" in raw:
                raise Retry("join_required")
            if status in (401, 403):
                raise Terminal("ack_%d" % status)
            if status == 200 and fid in applied_ids(raw):
                return True
        log("ack_not_applied", id=fid)
        return False

    def handle(self, frame):
        data = json.dumps(frame["env"]).encode("utf-8") + b"\n"
        try:
            proc = subprocess.Popen(self.argv, stdin=subprocess.PIPE, shell=False,
                                    env=child_env(self.opts.inherit_token, frame),
                                    start_new_session=True)
        except OSError as exc:
            log("handler_start_failed", error=exc.strerror)
            return False
        threading.Thread(target=feed_stdin, args=(proc, data), daemon=True).start()
        deadline = time.monotonic() + self.opts.cmd_timeout
        while proc.poll() is None:
            if self.stop.is_set() or time.monotonic() > deadline:
                kill_group(proc)
                log("handler_aborted", id=frame["id"], stopped=self.stop.is_set())
                return False
            time.sleep(0.02)
        log("handled", id=frame["id"], code=proc.returncode)
        return proc.returncode == 0


def applied_ids(raw):
    try:
        ids = json.loads(raw.decode("utf-8"))
    except ValueError:
        return []
    return ids if isinstance(ids, list) else []


def cmd_worker(args, bridge):
    argv = [a for a in args.cmd]
    if argv and argv[0] == "--":
        argv = argv[1:]
    if not argv:
        raise Fatal("worker needs a handler command after --", 2)
    worker = Worker(bridge, argv, args)
    signal.signal(signal.SIGTERM, worker.request_stop)
    signal.signal(signal.SIGINT, worker.request_stop)
    return worker.run()


def make_parser():
    top = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    top.add_argument("--url", default=os.environ.get("MSGBUS_URL", DEFAULT_URL))
    sub = top.add_subparsers(dest="command", required=True)
    send = sub.add_parser("send", help="publish one envelope (retries reuse --id)")
    send.add_argument("--id", required=True)
    send.add_argument("--to-team", required=True)
    send.add_argument("--kind", default="request")
    send.add_argument("--delivery", default="queue")
    for opt in ("ws", "to-ws", "to", "summary", "trace-id", "corr-id", "payload-json"):
        send.add_argument("--" + opt)
    send.add_argument("--no-reply", action="store_true")
    send.add_argument("--retries", type=int, default=3)
    send.add_argument("--retry-delay", type=float, default=0.5)
    delivery = sub.add_parser("delivery", help="read the delivery receipt of one event id")
    delivery.add_argument("event_id")
    worker = sub.add_parser("worker", help="run CMD for each message; envelope JSON on stdin")
    worker.add_argument("--dedup-file")
    worker.add_argument("--cmd-timeout", type=float, default=600.0)
    worker.add_argument("--idle-timeout", type=float, default=60.0)
    worker.add_argument("--backoff-initial", type=float, default=1.0)
    worker.add_argument("--backoff-max", type=float, default=30.0)
    worker.add_argument("--inherit-token", action="store_true",
                        help="pass MSGBUS_TOKEN* to the handler (off by default)")
    worker.add_argument("cmd", nargs=argparse.REMAINDER)
    return top


def main(argv=None):
    args = make_parser().parse_args(argv)
    handlers = {"send": cmd_send, "delivery": cmd_delivery, "worker": cmd_worker}
    try:
        bridge = Bridge(args.url, TokenSource(os.environ))
        return handlers[args.command](args, bridge)
    except Terminal as exc:
        log("error", message=str(exc))
        return 1
    except Fatal as exc:
        log("error", message=str(exc))
        return exc.code
    except ValueError as exc:
        log("error", message="invalid JSON: %s" % exc)
        return 2


if __name__ == "__main__":
    sys.exit(main())
