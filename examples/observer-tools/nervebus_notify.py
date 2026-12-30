#!/usr/bin/env python3
"""Read-only alert forwarder for a Nervebus observer token (Python 3.8+, stdlib only).

Watches GET /api/stream over SSE and emits compact JSON alerts for:

  L1: kind=event with state blocked or error
  L2: any envelope with state pending_review (a draft waiting for review)

Everything else (requests, responses, heartbeats, ordinary artifacts and events) is
ignored. It never publishes, acknowledges, approves, rejects or withdraws anything:
the only requests are GET /healthz and GET /api/stream.

Token: read only from MSGBUS_TOKEN_FILE or MSGBUS_TOKEN (never a CLI flag, never
printed). The cursor file stores "<epoch> <seq>" (0600, atomic) and also reads a legacy
"<seq>"; a changed stream_epoch or an SSE reset frame restarts from a safe cursor.

Output: one JSON line per alert on stdout (default), or pass --notify-cmd EXE to run
EXE with the alert JSON on stdin (shell=False, MSGBUS_* removed from its environment).
"""
import argparse
import http.client
import json
import os
import re
import signal
import socket
import ssl
import subprocess
import sys
import tempfile
import time
import unicodedata
import urllib.parse

DEFAULT_URL = "http://127.0.0.1:8081"
SUMMARY_MAX = 240
NOTIFY_TIMEOUT = 10
DELIVER_ATTEMPTS = 3
DELIVER_BACKOFF = 0.5
BACKOFF_INITIAL = 0.5
BACKOFF_MAX = 5.0
MAX_CURSOR_BYTES = 4096
TOKEN_SHAPE = re.compile(r"nb_[A-Za-z0-9_-]{6,}")
MARKDOWN_CHARS = ("@", "`", "*", "_", "[", "]")
SECRETS = []


class Fatal(Exception):
    def __init__(self, message, code=1):
        super().__init__(message)
        self.code = code


class Transient(Exception):
    """Connection or stream ended; reconnect after a bounded backoff."""


class StopRead(Exception):
    """A signal or the --timeout deadline: stop cleanly."""


class RedirectRefused(Fatal):
    def __init__(self, status):
        super().__init__("refusing HTTP %d redirect" % status, 1)


class AuthError(Fatal):
    def __init__(self, status):
        super().__init__("observer token refused with HTTP %d" % status, 1)


class DeliveryError(Fatal):
    def __init__(self):
        super().__init__("alert delivery failed after %d attempts; cursor not advanced (will retry on restart)" % DELIVER_ATTEMPTS, 1)


def redact(text):
    text = str(text)
    for value in SECRETS:
        if value:
            text = text.replace(value, "[redacted]")
    return TOKEN_SHAPE.sub("[redacted]", text)


def warn(msg):
    sys.stderr.write("nervebus_notify: " + redact(msg) + "\n")
    sys.stderr.flush()


def clean_text(text, limit=SUMMARY_MAX):
    """Strip control and bidi characters, redact secrets, escape Markdown, cap length."""
    out = []
    for ch in str(text):
        cat = unicodedata.category(ch)
        if cat in ("Cc", "Cf", "Cs", "Zl", "Zp"):
            out.append(" ")
        else:
            out.append(ch)
    flat = re.sub(r"\s+", " ", "".join(out)).strip()
    flat = redact(flat)
    # Keep the redaction marker readable; escape Markdown in the remaining text.
    flat = "[redacted]".join("".join("\\" + ch if ch in MARKDOWN_CHARS else ch for ch in part)
                             for part in flat.split("[redacted]"))
    if len(flat) > limit:
        flat = flat[: limit - 3].rstrip() + "..."
    return flat


class TokenSource:
    """Token from MSGBUS_TOKEN_FILE (preferred) or MSGBUS_TOKEN; never printed."""

    def __init__(self, env):
        self.path = env.get("MSGBUS_TOKEN_FILE", "")
        self.static = env.get("MSGBUS_TOKEN", "")
        self.value = ""
        if self.path:
            self.value = self._read_file()
        elif self.static:
            self.value = self.static.strip()
        if not self.value:
            raise Fatal("no token: set MSGBUS_TOKEN_FILE or MSGBUS_TOKEN", 2)
        SECRETS.append(self.value)

    def _read_file(self):
        self._warned_mode = getattr(self, "_warned_mode", False)
        if not self._warned_mode:
            try:
                mode = os.stat(self.path).st_mode & 0o777
                if mode & 0o077:
                    warn("token file is group/world readable (mode %o); chmod 600 it" % mode)
                self._warned_mode = True
            except OSError:
                pass
        try:
            with open(self.path, "r", encoding="utf-8") as fh:
                value = fh.read().strip()
        except OSError as err:
            raise Fatal("cannot read MSGBUS_TOKEN_FILE: %s" % err.strerror, 2)
        if not value:
            raise Fatal("MSGBUS_TOKEN_FILE is empty", 2)
        return value

    def reload(self):
        """Re-read a token file; return True only when the value actually changed."""
        if not self.path:
            return False
        try:
            value = self._read_file()
        except Fatal:
            return False
        if value == self.value:
            return False
        self.value = value
        SECRETS.append(value)
        return True


def is_loopback(host):
    return host in ("localhost", "::1") or host.startswith("127.")


def parse_url(raw):
    parts = urllib.parse.urlsplit(raw)
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise Fatal("invalid URL (expected http(s)://host[:port]): %r" % raw, 2)
    if parts.username or parts.password:
        raise Fatal("URL must not carry credentials; use MSGBUS_TOKEN_FILE", 2)
    if parts.query or parts.fragment or (parts.path not in ("", "/")):
        raise Fatal("URL must be the bridge base URL without path or query", 2)
    port = parts.port
    if port is None:
        port = 443 if parts.scheme == "https" else 80
    return parts.scheme, parts.hostname, port


def tls_context():
    # Strict default context: certificate and host name verification, no insecure switch.
    return ssl.create_default_context()


class Bridge:
    """Two read-only endpoints only: GET /healthz and GET /api/stream."""

    def __init__(self, base_url, tokens, timeout):
        self.scheme, self.host, self.port = parse_url(base_url)
        if self.scheme == "http" and not is_loopback(self.host):
            warn("plain http to a non-loopback host sends the Bearer token in clear; use https")
        self.tokens = tokens
        self.timeout = timeout

    def _connect(self, header_token, path):
        if self.scheme == "https":
            conn = http.client.HTTPSConnection(self.host, self.port, timeout=self.timeout, context=tls_context())
        else:
            conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        headers = {"Accept": "application/json" if path == "/healthz" else "text/event-stream"}
        if header_token:
            headers["Authorization"] = "Bearer " + header_token
        conn.request("GET", path, headers=headers)
        resp = conn.getresponse()
        if 300 <= resp.status < 400:
            conn.close()
            raise RedirectRefused(resp.status)
        if resp.status in (401, 403):
            conn.close()
            raise AuthError(resp.status)
        return conn, resp

    def health(self):
        conn, resp = self._connect("", "/healthz")
        try:
            raw = resp.read()
        finally:
            conn.close()
        if resp.status != 200:
            raise Transient("healthz returned HTTP %d" % resp.status)
        try:
            doc = json.loads(raw.decode("utf-8", "replace"))
        except ValueError:
            raise Transient("healthz returned invalid JSON")
        if not isinstance(doc, dict):
            raise Transient("healthz returned a non-object")
        return doc

    def stream(self, since_seq):
        path = "/api/stream?since_seq=%d" % since_seq
        conn, resp = self._connect(self.tokens.value, path)
        if resp.status != 200:
            conn.close()
            raise Transient("stream returned HTTP %d" % resp.status)
        if conn.sock is not None:
            # Blocking read; StopRead (signals/deadline) interrupts it, never a socket timeout.
            conn.sock.settimeout(None)
        return conn, resp


def read_cursor(path):
    """Return (epoch, seq, found). Accepts "<seq>" and "<epoch> <seq>"."""
    try:
        with open(path, "rb") as fh:
            raw = fh.read(MAX_CURSOR_BYTES + 1)
    except FileNotFoundError:
        return "", 0, False
    except OSError as err:
        raise Fatal("cannot read cursor file: %s" % err.strerror, 1)
    if len(raw) > MAX_CURSOR_BYTES:
        raise Fatal("cursor file is too large", 1)
    fields = raw.decode("utf-8", "replace").strip().split()
    try:
        if len(fields) == 1:
            return "", int(fields[0]), True
        if len(fields) == 2:
            seq = int(fields[1])
            if seq < 0:
                raise ValueError
            return fields[0], seq, True
    except ValueError:
        pass
    raise Fatal("invalid cursor file: want '<seq>' or '<epoch> <seq>'", 1)


def write_cursor(path, epoch, seq):
    if not path:
        return
    if any(ch.isspace() for ch in epoch):
        raise Fatal("invalid stream epoch", 1)
    text = ("%s %d\n" % (epoch, seq)) if epoch else ("%d\n" % seq)
    directory = os.path.dirname(os.path.abspath(path))
    os.makedirs(directory, exist_ok=True)
    fd, tmp = tempfile.mkstemp(prefix=".notify-cursor.", dir=directory)
    try:
        os.fchmod(fd, 0o600)
        with os.fdopen(fd, "w", encoding="utf-8") as fh:
            fh.write(text)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)
        try:
            dfd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(dfd)
            finally:
                os.close(dfd)
        except OSError:
            pass
    except BaseException:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def initial_cursor(path, health):
    epoch = str(health.get("stream_epoch") or "")
    last_seq = health.get("last_seq")
    last_seq = int(last_seq) if isinstance(last_seq, (int, float)) else 0
    if not path:
        return epoch, last_seq
    saved_epoch, saved_seq, found = read_cursor(path)
    if not found:
        return epoch, last_seq
    if saved_epoch and epoch and saved_epoch != epoch:
        warn("cursor stream_epoch changed (%s -> %s); replaying from 0" % (saved_epoch, epoch))
        return epoch, 0
    # A saved seq outside the stream is repaired by the bridge's SSE reset frame.
    return epoch, saved_seq


def alert_for(envelope, seq):
    kind = envelope.get("kind") or ""
    state = envelope.get("state") or ""
    level = ""
    if kind == "event" and state in ("blocked", "error"):
        level = "l1"
    elif state == "pending_review":
        level = "l2"
    if not level:
        return None
    alert = {
        "alert": level,
        "state": state,
        "seq": seq,
        "id": str(envelope.get("id") or ""),
        "kind": kind,
        "event_type": str(envelope.get("event_type") or ""),
        "team": str(envelope.get("team") or ""),
        "ws": str(envelope.get("ws") or ""),
        "from": str(envelope.get("from") or ""),
        "to_team": str(envelope.get("to_team") or ""),
        "to_ws": str(envelope.get("to_ws") or ""),
        "to": str(envelope.get("to") or ""),
        "trace_id": str(envelope.get("trace_id") or ""),
        "corr_id": str(envelope.get("corr_id") or ""),
        "ts": str(envelope.get("ts") or envelope.get("received_at") or ""),
        "summary": clean_text(envelope.get("summary") or ""),
    }
    return alert


def deliver(alert, args):
    line = json.dumps(alert, separators=(",", ":"), sort_keys=True)
    if args.mode == "stdout":
        sys.stdout.write(line + "\n")
        sys.stdout.flush()
        return
    env = {k: v for k, v in os.environ.items() if not k.startswith("MSGBUS_")}
    delay = DELIVER_BACKOFF
    for attempt in range(1, DELIVER_ATTEMPTS + 1):
        problem = ""
        try:
            res = subprocess.run([args.notify_cmd], input=(line + "\n").encode("utf-8"), env=env,
                                 shell=False, timeout=NOTIFY_TIMEOUT, stdout=subprocess.DEVNULL)
            if res.returncode == 0:
                return
            problem = "exited %d" % res.returncode
        except subprocess.TimeoutExpired:
            problem = "timed out after %ds" % NOTIFY_TIMEOUT
        except OSError as err:
            problem = "failed: %s" % err.strerror
        warn("notify command %s (attempt %d/%d)" % (problem, attempt, DELIVER_ATTEMPTS))
        if attempt < DELIVER_ATTEMPTS:
            time.sleep(delay)
            delay *= 2
    raise DeliveryError()


class Listener:
    def __init__(self, bridge, args, state):
        self.bridge = bridge
        self.args = args
        self.state = state

    def _persist(self, seq):
        write_cursor(self.args.cursor_file, self.state["epoch"], seq)

    def _handle_frame(self, event, data, frame_id):
        if event == "reset":
            try:
                doc = json.loads(data or "{}")
            except ValueError:
                doc = {}
            first = doc.get("first_seq") if isinstance(doc, dict) else None
            first = int(first) if isinstance(first, (int, float)) else 0
            new_seq = first - 1 if first > 0 else 0
            warn("SSE reset (%s); resuming from %d" % (doc.get("reason", "reset") if isinstance(doc, dict) else "reset", new_seq))
            self.state["seq"] = new_seq
            self._persist(new_seq)
            return False
        if event not in ("msg", "message"):
            return False
        if not data:
            return False
        seq = int(frame_id) if frame_id and frame_id.isdigit() else self.state["seq"]
        try:
            doc = json.loads(data)
        except ValueError:
            warn("skipping malformed event frame")
            return False
        if not isinstance(doc, dict):
            return False
        envelope = doc.get("envelope") if isinstance(doc.get("envelope"), dict) else doc
        alert = alert_for(envelope, seq)
        if alert is not None:
            # Advance the cursor only once the alert is delivered; a failed --notify-cmd
            # leaves the cursor before this event so a restart redelivers it.
            deliver(alert, self.args)
        if seq > self.state["seq"]:
            self.state["seq"] = seq
            self._persist(seq)
        return bool(self.args.once) if alert is not None else False

    def session(self, since_seq):
        conn, resp = self.bridge.stream(since_seq)
        event, data, frame_id = "message", [], ""
        try:
            while not self.state["stop"]:
                if self.args.deadline and time.monotonic() >= self.args.deadline:
                    return False
                raw = resp.readline()
                if raw == b"":
                    raise Transient("stream closed by server")
                line = raw.decode("utf-8", "replace").rstrip("\r\n")
                if line == "":
                    if data:
                        done = self._handle_frame(event, "\n".join(data), frame_id)
                        if done:
                            return True
                    event, data, frame_id = "message", [], ""
                    continue
                if line.startswith(":"):
                    continue
                name, _, value = line.partition(":")
                if value.startswith(" "):
                    value = value[1:]
                if name == "event":
                    event = value
                elif name == "data":
                    data.append(value)
                elif name == "id":
                    frame_id = value
        finally:
            conn.close()

    def run(self):
        backoff = BACKOFF_INITIAL
        connected = False
        while not self.state["stop"]:
            if self.args.deadline and time.monotonic() >= self.args.deadline:
                return 0
            try:
                health = self.bridge.health()
                if connected:
                    # Resume from what this run already processed; detect a store reset by epoch.
                    epoch = str(health.get("stream_epoch") or "")
                    start = self.state["seq"]
                    if self.state["epoch"] and epoch and self.state["epoch"] != epoch:
                        warn("cursor stream_epoch changed (%s -> %s); replaying from 0" % (self.state["epoch"], epoch))
                        start = 0
                    self.state["epoch"] = epoch
                else:
                    self.state["epoch"], start = initial_cursor(self.args.cursor_file, health)
                    connected = True
                self.state["seq"] = start
                if self.args.cursor_file:
                    self._persist(start)
                done = self.session(start)
                if done:
                    return 0
                if self.args.deadline and time.monotonic() >= self.args.deadline:
                    return 0
                backoff = BACKOFF_INITIAL
                raise Transient("stream ended")
            except RedirectRefused as err:
                warn(str(err))
                return 1
            except AuthError as err:
                if self.bridge.tokens.reload():
                    continue
                warn(str(err))
                return 1
            except Fatal as err:
                warn(str(err))
                return err.code
            except StopRead:
                return 0
            except (Transient, OSError, http.client.HTTPException) as err:
                if self.state["stop"]:
                    return 0
                if self.args.deadline and time.monotonic() >= self.args.deadline:
                    return 0
                warn("reconnecting in %.1fs: %s" % (backoff, err))
                delay = backoff
                if self.args.deadline:
                    delay = min(delay, max(0.0, self.args.deadline - time.monotonic()))
                time.sleep(delay)
                backoff = min(backoff * 2, BACKOFF_MAX)
        return 0


def parse_args(argv):
    parser = argparse.ArgumentParser(description="Read-only L1/L2 alert forwarder for a Nervebus observer token.")
    parser.add_argument("--url", default=os.environ.get("MSGBUS_URL", DEFAULT_URL), help="bridge base URL (default MSGBUS_URL or %s)" % DEFAULT_URL)
    parser.add_argument("--mode", choices=("stdout", "notify"), default=None, help="stdout (default) or notify via --notify-cmd")
    parser.add_argument("--notify-cmd", default="", help="executable run with the alert JSON on stdin (shell=False, MSGBUS_* env removed)")
    parser.add_argument("--cursor-file", default="", help="persist/read '<epoch> <seq>' here (0600)")
    parser.add_argument("--once", action="store_true", help="exit after the first alert")
    parser.add_argument("--timeout", type=float, default=0.0, help="stop cleanly after N seconds (0 = until signal)")
    args = parser.parse_args(argv)
    args.mode = args.mode or ("notify" if args.notify_cmd else "stdout")
    if args.mode == "notify" and not args.notify_cmd:
        parser.error("--mode notify requires --notify-cmd")
    if args.mode == "stdout" and args.notify_cmd:
        parser.error("--notify-cmd conflicts with --mode stdout")
    if args.timeout < 0:
        parser.error("--timeout must be >= 0")
    args.deadline = (time.monotonic() + args.timeout) if args.timeout > 0 else 0.0
    return args


def main(argv=None):
    try:
        args = parse_args(sys.argv[1:] if argv is None else argv)
        tokens = TokenSource(os.environ)
        bridge = Bridge(args.url, tokens, timeout=10)
        state = {"epoch": "", "seq": 0, "stop": False}

        def stop(_signum, _frame):
            state["stop"] = True
            raise StopRead()

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        if args.deadline:
            signal.signal(signal.SIGALRM, stop)
            signal.setitimer(signal.ITIMER_REAL, max(0.001, args.deadline - time.monotonic()))
        try:
            return Listener(bridge, args, state).run()
        except StopRead:
            return 0
        finally:
            if args.deadline:
                signal.setitimer(signal.ITIMER_REAL, 0)
    except Fatal as err:
        warn(str(err))
        return err.code
    except KeyboardInterrupt:
        return 0


if __name__ == "__main__":
    sys.exit(main())
