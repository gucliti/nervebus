#!/usr/bin/env python3
"""Stateless morning digest over `nervebus watch` NDJSON (Python 3.8+, stdlib only).

Reads NDJSON lines from stdin or files (each line {"seq":N,"envelope":{...}}, a bare
envelope, or a reset frame {"event":"reset",...}) and projects, without any network
call or stored state:

  - open threads: requests/artifacts with no later response (who still owes a reply)
  - L2 review drafts: pending vs approved/rejected/withdrawn
  - blocked/error events
  - counts and time range

Payloads, refs and token-shaped strings are never printed; summaries are truncated.
Note: a withdrawn L2 draft publishes no stream event, so from a watch stream alone it
cannot be distinguished from a still-pending draft (only an explicit withdrawn event,
if present, is counted).
"""
import argparse
import datetime
import json
import re
import sys
import unicodedata

SNIPPET_MAX = 160
TOKEN_SHAPE = re.compile(r"nb_[A-Za-z0-9_-]{6,}")


def clean(text, limit=SNIPPET_MAX):
    out = []
    for ch in str(text or ""):
        if unicodedata.category(ch) in ("Cc", "Cf", "Cs", "Zl", "Zp"):
            out.append(" ")
        else:
            out.append(ch)
    flat = re.sub(r"\s+", " ", "".join(out)).strip()
    flat = TOKEN_SHAPE.sub("[redacted]", flat)
    if len(flat) > limit:
        flat = flat[: limit - 3].rstrip() + "..."
    return flat


def parse_ts(value):
    if not value:
        return None
    text = str(value).strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        stamp = datetime.datetime.fromisoformat(text)
    except ValueError:
        return None
    if stamp.tzinfo is None:
        stamp = stamp.replace(tzinfo=datetime.timezone.utc)
    return stamp.astimezone(datetime.timezone.utc)


def fmt_age(seconds):
    seconds = max(0, int(seconds))
    if seconds < 60:
        return "%ds" % seconds
    if seconds < 3600:
        return "%dm" % (seconds // 60)
    if seconds < 86400:
        return "%dh%dm" % (seconds // 3600, (seconds % 3600) // 60)
    return "%dd%dh" % (seconds // 86400, (seconds % 86400) // 3600)


def age_fields(ts_text, now):
    stamp = parse_ts(ts_text)
    if stamp is None:
        return None, ""
    seconds = int((now - stamp).total_seconds())
    return seconds, fmt_age(seconds)


def load_records(paths, stream):
    """Parse NDJSON inputs into envelopes plus skipped/reset counters."""
    records, skipped, resets = [], 0, 0
    handles = []
    try:
        for path in paths:
            handles.append(open(path, "r", encoding="utf-8", errors="replace"))
        for fh in handles or [stream]:
            for raw in fh:
                line = raw.strip()
                if not line:
                    continue
                try:
                    doc = json.loads(line)
                except ValueError:
                    skipped += 1
                    continue
                if not isinstance(doc, dict):
                    skipped += 1
                    continue
                if doc.get("event") == "reset":
                    resets += 1
                    continue
                env = doc.get("envelope") if isinstance(doc.get("envelope"), dict) else doc
                if not isinstance(env, dict) or ("kind" not in env and "id" not in env):
                    skipped += 1
                    continue
                records.append(env)
    finally:
        for fh in handles:
            fh.close()
    return records, skipped, resets


def target_of(env):
    return {
        "to_team": env.get("to_team") or "",
        "to_ws": env.get("to_ws") or "",
        "to": env.get("to") or "",
    }


def open_thread_step(env, open_threads, now):
    kind = env.get("kind") or ""
    state = env.get("state") or ""
    corr = env.get("corr_id") or ""
    if kind == "response":
        parent = env.get("parent_id") or ""
        for key in list(open_threads):
            thread = open_threads[key]
            if key == corr or (corr and thread.get("corr_id") == corr) or (parent and (key == parent or thread.get("id") == parent)):
                open_threads.pop(key, None)
        return
    if kind not in ("request", "artifact"):
        return
    if env.get("no_reply"):
        return
    if state in ("blocked", "error", "pending_review", "rejected", "withdrawn"):
        return
    if env.get("approved_by") or env.get("rejected_by") or env.get("draft_id"):
        return
    key = corr or env.get("id") or ""
    if not key:
        return
    item = open_threads.get(key)
    if item is None:
        age_s, age = age_fields(env.get("ts") or env.get("received_at"), now)
        target = target_of(env)
        item = {
            "corr_id": key,
            "id": env.get("id") or "",
            "from": env.get("from") or "",
            "team": env.get("team") or "",
            "to_team": target["to_team"],
            "to_ws": target["to_ws"],
            "to": target["to"],
            "kind": kind,
            "state": state,
            "ts": env.get("ts") or "",
            "age_seconds": age_s,
            "age": age,
            "summary": clean(env.get("summary")),
        }
        open_threads[key] = item
    item["last_event"] = {"id": env.get("id") or "", "kind": kind, "state": state, "ts": env.get("ts") or ""}


def l2_step(env, drafts, decisions, now):
    state = env.get("state") or ""
    if state == "pending_review":
        draft_id = env.get("id") or env.get("draft_id") or ""
        if draft_id and draft_id not in decisions:
            age_s, age = age_fields(env.get("ts") or env.get("received_at"), now)
            target = target_of(env)
            drafts[draft_id] = {
                "draft_id": draft_id,
                "team": env.get("team") or "",
                "from": env.get("from") or "",
                "to_team": target["to_team"],
                "to_ws": target["to_ws"],
                "age_seconds": age_s,
                "age": age,
                "summary": clean(env.get("summary")),
            }
    draft_id = env.get("draft_id") or ""
    if not draft_id:
        return
    if env.get("approved_by"):
        decisions[draft_id] = {"draft_id": draft_id, "status": "approved", "by": env.get("approved_by"), "ts": env.get("ts") or ""}
    elif env.get("rejected_by") or state == "rejected":
        decisions[draft_id] = {"draft_id": draft_id, "status": "rejected", "by": env.get("rejected_by") or env.get("from") or "", "ts": env.get("ts") or ""}
    elif state == "withdrawn":
        decisions[draft_id] = {"draft_id": draft_id, "status": "withdrawn", "by": env.get("withdrawn_by") or "", "ts": env.get("ts") or ""}


def alert_step(env, blocked, errors):
    state = env.get("state") or ""
    if env.get("kind") != "event" or state not in ("blocked", "error"):
        return
    item = {
        "id": env.get("id") or "",
        "state": state,
        "team": env.get("team") or "",
        "from": env.get("from") or "",
        "ts": env.get("ts") or "",
        "summary": clean(env.get("summary")),
    }
    (blocked if state == "blocked" else errors).append(item)


def build_digest(records, skipped, resets, total, now):
    open_threads, drafts, decisions, blocked, errors = {}, {}, {}, [], []
    for env in records:
        open_thread_step(env, open_threads, now)
        l2_step(env, drafts, decisions, now)
        alert_step(env, blocked, errors)
    pending = [drafts[k] for k in drafts if k not in decisions]
    by_status = {"approved": [], "rejected": [], "withdrawn": []}
    for draft_id in sorted(decisions):
        rec = decisions[draft_id]
        by_status[rec["status"]].append(rec)
    stamps = sorted(env.get("ts") for env in records if parse_ts(env.get("ts")) is not None)
    return {
        "generated_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "window": {"first_ts": stamps[0] if stamps else "", "last_ts": stamps[-1] if stamps else ""},
        "counts": {
            "envelopes": total,
            "skipped": skipped,
            "resets": resets,
            "open_threads": len(open_threads),
            "l2_pending": len(pending),
            "l2_approved": len(by_status["approved"]),
            "l2_rejected": len(by_status["rejected"]),
            "l2_withdrawn": len(by_status["withdrawn"]),
            "blocked": len(blocked),
            "error": len(errors),
        },
        "open_threads": [open_threads[k] for k in sorted(open_threads)],
        "l2": {"pending": pending, "approved": by_status["approved"], "rejected": by_status["rejected"], "withdrawn": by_status["withdrawn"]},
        "blocked": blocked,
        "errors": errors,
    }


def route(item):
    target = item.get("to_team") or ""
    parts = [p for p in (target, item.get("to_ws"), item.get("to")) if p]
    return "/".join(parts) if parts else "?"


def render_text(digest):
    c = digest["counts"]
    lines = ["Nervebus digest %s" % digest["generated_at"]]
    w = digest["window"]
    lines.append("Window: %s .. %s (%d envelopes, %d skipped, %d resets)" % (w["first_ts"] or "-", w["last_ts"] or "-", c["envelopes"], c["skipped"], c["resets"]))
    lines.append("Open threads (still owed a reply): %d" % c["open_threads"])
    for t in digest["open_threads"]:
        lines.append("  - %s: %s/%s -> %s %s %s age=%s: %s" % (
            t["corr_id"], t["team"], t["from"], route(t), t["kind"], t["state"] or "-", t["age"] or "?", t["summary"]))
    l2 = digest["l2"]
    lines.append("L2 review: pending=%d approved=%d rejected=%d withdrawn=%d" % (
        c["l2_pending"], c["l2_approved"], c["l2_rejected"], c["l2_withdrawn"]))
    for d in l2["pending"]:
        lines.append("  - pending %s: %s/%s -> %s age=%s: %s" % (
            d["draft_id"], d["team"], d["from"], route(d), d["age"] or "?", d["summary"]))
    lines.append("Alerts: blocked=%d error=%d" % (c["blocked"], c["error"]))
    for item in digest["blocked"]:
        lines.append("  - blocked %s: %s/%s %s: %s" % (item["id"], item["team"], item["from"], item["ts"] or "-", item["summary"]))
    for item in digest["errors"]:
        lines.append("  - error %s: %s/%s %s: %s" % (item["id"], item["team"], item["from"], item["ts"] or "-", item["summary"]))
    return "\n".join(lines)


def main(argv=None):
    parser = argparse.ArgumentParser(description="Stateless digest of nervebus watch NDJSON (stdin or files).")
    parser.add_argument("files", nargs="*", help="NDJSON files (default: stdin)")
    parser.add_argument("--format", choices=("text", "json"), default="text", help="output format (default text)")
    args = parser.parse_args(argv)
    now = datetime.datetime.now(datetime.timezone.utc)
    try:
        records, skipped, resets = load_records(args.files, sys.stdin)
    except OSError as err:
        sys.stderr.write("nervebus_digest: cannot read input: %s\n" % err.strerror)
        return 1
    digest = build_digest(records, skipped, resets, len(records), now)
    if args.format == "json":
        sys.stdout.write(json.dumps(digest, indent=2, sort_keys=True) + "\n")
    else:
        sys.stdout.write(render_text(digest) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
