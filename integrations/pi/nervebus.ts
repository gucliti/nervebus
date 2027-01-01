/**
 * Nervebus interactive extension for Pi (v1.11+).
 *
 * Lets multiple interactive Pi TUI windows (and non-Pi agents using `nervebus`
 * CLI / `nervebus run`) collaborate over Nervebus with zero copy-paste:
 *   - Persistent hub stream (`GET /hub/agent`, zero LLM tokens while idle)
 *   - Native idle wakeup via `pi.sendMessage(..., { triggerTurn: true })`
 *   - Queues gracefully as `followUp` when Pi is mid-turn
 *   - Presence is held by the hub lease (join on connect, leave on shutdown)
 *   - Built-in loop guard (`hop >= max_hops` -> audit event + human notice, no turn triggered)
 *   - Tools: `nervebus_send`, `nervebus_reply`, `nervebus_state`, `nervebus_status`
 *   - Commands: `/nervebus join <team> [agent] [ws] [--url <url>]`, `/nervebus send <to_team> <msg>`,
 *               `/nervebus leave`, `/nervebus status`
 *   - Fail-fast `/healthz` + `/api/whoami` probe before joining (never silently joins a dead/wrong port)
 *   - Runtime reconnect notices on transient errors and auto-leave on 401/403 auth failure
 *
 * Load with:
 *   pi -e ./integrations/pi/nervebus.ts
 * Or symlink into ~/.pi/agent/extensions/nervebus.ts.
 *
 * Optional env vars for zero-command auto-join:
 *   MSGBUS_URL (default http://127.0.0.1:8081), MSGBUS_TOKEN,
 *   MSGBUS_TEAM, MSGBUS_WS, MSGBUS_AGENT
 *   MSGBUS_DEDUP_FILE (explicit durable dedup path), MSGBUS_DEDUP_DIR (test/override dir)
 *
 * Durable dedup files are single-owner per bridge URL + identity; do not share one file
 * between two live processes. The extension talks to the bridge hub only: /hub/join, the
 * persistent /hub/agent stream, batched /hub/ack and /hub/leave. A bridge without hub_v2 is rejected.
 */

import { randomBytes } from "node:crypto";
import { closeSync, existsSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, unlinkSync, writeSync } from "node:fs";
import { hostname, tmpdir } from "node:os";
import { dirname, join as pathJoin } from "node:path";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { type Static, Type } from "typebox";

const DEFAULT_URL = "http://127.0.0.1:8081";
const PROBE_TIMEOUT_MS = 3_000;
const PUBLISH_TIMEOUT_MS = 10_000;
const PUBLISH_MAX_RETRIES = 2;
const SEEN_ID_LIMIT = 2_048;
const PENDING_REPLY_LIMIT = 64;
const DEDUP_FLUSH_MS = 1_000;
const DEDUP_BATCH_SIZE = 256;
const HUB_ACK_FLUSH_MS = 100;
const HUB_ACK_BATCH_SIZE = 64;

const DEFAULT_MAX_HOPS = 8;
const EXPECTED_PROTOCOL_VERSION = 1;

function generateEventId(): string {
	return `evt_${randomBytes(8).toString("hex")}`;
}

interface ReplyTo {
	team?: string;
	ws?: string;
	agent?: string;
	corr_id?: string;
	mode?: "queue" | "direct";
}


interface ArtifactRef {
	uri: string;
	content_type?: string;
	sha256?: string;
	title?: string;
}

interface Envelope {
	id?: string;
	ts?: string;
	received_at?: string;
	schema_version?: number;
	trace_id?: string;
	corr_id?: string;
	parent_id?: string;
	draft_id?: string;
	team?: string;
	to_team?: string;
	ws: string;
	to_ws?: string;
	from: string;
	to?: string;
	kind: "request" | "response" | "event" | "artifact";
	artifact_type?: string;
	state?: string;
	approved_by?: string;
	rejected_by?: string;
	summary?: string;
	payload?: unknown;
	refs?: ArtifactRef[];
	reply_to?: ReplyTo;
	hop?: number;
	max_hops?: number;
	delivery?: "queue" | "broadcast" | "direct";
	reply_required?: boolean;
	no_reply?: boolean;
	expires_at?: string;
}

interface DeliveryItem {
	seq: number;
	subject: string;
	num_delivered?: number;
	ack_token?: string;
	envelope: Envelope;
}

interface AgentFrame {
	seq: number;
	kind: string;
	id: string;
	sent?: string;
	replay?: boolean;
	reassigned?: boolean;
	num_delivered?: number;
	env: Envelope;
}

interface ConnState {
	url: string;
	token: string;
	team: string;
	ws: string;
	agent: string;
	hubAckPending: string[];
	hubAckTimer?: ReturnType<typeof setInterval>;
	/** Bounded fallback that un-sticks busy if a triggered turn never reaches agent_start. */
	busySelfHealTimer?: ReturnType<typeof setTimeout>;
	dedup?: DurableDedup;
	abort: AbortController;
	busy: boolean;
	healthy: boolean;
	lastError: string;
	lastIncoming: Envelope | null;
	pendingReplies: Envelope[];
	seenIds: Set<string>;
	seenOrder: string[];
	repliedIds: Set<string>;
	repliedOrder: string[];
	noReplyIds: Set<string>;
	noReplyOrder: string[];
	/** Relay parents forwarded with inherit_reply_to: the final recipient answers them. */
	forwardedIds: Set<string>;
	forwardedOrder: string[];
	/** Messages with no hop budget left for a reply or a forward (hop+1 >= max_hops). */
	hopExhaustedIds: Set<string>;
	hopExhaustedOrder: string[];
	inFlightReplyIds: Set<string>;
	lastCtx: ExtensionContext | null;
}

interface JoinOptions {
	team?: string;
	agent?: string;
	ws?: string;
	url?: string;
}

// decodeErrorBody shows a bridge error body {"error":"text"} (the only key) as its text, so the
// \u003e escapes and the JSON wrapper do not reach the model; any other body is kept as received.
function decodeErrorBody(body: string): string {
	try {
		const parsed: unknown = JSON.parse(body);
		if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
			const keys = Object.keys(parsed);
			const text = (parsed as { error?: unknown }).error;
			if (keys.length === 1 && keys[0] === "error" && typeof text === "string" && text.trim()) return text.trim();
		}
	} catch {
		// not JSON, or cut at the display limit: keep the raw text
	}
	return body;
}

class HttpError extends Error {
	readonly status: number;
	constructor(status: number, body: string) {
		const shown = decodeErrorBody(body.trim()).slice(0, 200).replace(/\s+/g, " ").trim();
		super(`HTTP ${status}${shown ? `: ${shown}` : ""}`);
		this.status = status;
	}
}

function errMessage(err: unknown): string {
	return err instanceof Error ? err.message : String(err);
}

function normalizeUrl(raw: string): string {
	const trimmed = raw.trim().replace(/\/+$/, "");
	let parsed: URL;
	try {
		parsed = new URL(trimmed);
	} catch {
		throw new Error(`Invalid URL "${raw}" (expected http://host:port)`);
	}
	if (parsed.protocol !== "http:" && parsed.protocol !== "https:") {
		throw new Error(`Unsupported URL scheme "${parsed.protocol}" (use http:// or https://)`);
	}
	return `${parsed.origin}${parsed.pathname.replace(/\/+$/, "")}`;
}

function sanitizeToken(raw: string, fallback: string): string {
	const cleaned = raw.trim().replace(/[^a-zA-Z0-9_-]+/g, "-").replace(/^[-_]+|[-_]+$/g, "");
	return (cleaned || fallback).slice(0, 48);
}

function authHeaders(token: string, json = false): Record<string, string> {
	const h: Record<string, string> = {};
	if (json) h["Content-Type"] = "application/json";
	if (token) h["Authorization"] = `Bearer ${token}`;
	return h;
}

// DurableDedup mirrors the runner's store: loaded IDs are the in-memory fast path,
// MarkDone appends to a pending batch, and a background flush writes the batch with one
// fsync. A crash can lose an unflushed batch and re-execute those IDs (at-least-once).
class DurableDedup {
	readonly file: string;
	readonly loaded: string[] = [];
	private readonly onError?: (message: string) => void;
	private order: string[] = [];
	private set = new Set<string>();
	private pending: string[] = [];
	private compactNeeded = false;
	private timer: ReturnType<typeof setInterval> | undefined;

	constructor(file: string, onError?: (message: string) => void) {
		this.file = file;
		this.onError = onError;
		this.loaded = this.load();
		this.order = [...this.loaded];
		this.set = new Set(this.loaded);
		this.timer = setInterval(() => this.flush(), DEDUP_FLUSH_MS);
		this.timer.unref?.();
	}

	private report(message: string) {
		this.onError?.(message);
	}

	private load(): string[] {
		let raw: string;
		try {
			if (!existsSync(this.file)) return [];
			raw = readFileSync(this.file, "utf8");
		} catch (err) {
			this.report(`load ${this.file} failed: ${errMessage(err)}`);
			return [];
		}
		const seen = new Set<string>();
		const order: string[] = [];
		for (const line of raw.split("\n")) {
			if (!line.trim()) continue;
			try {
				const parsed = JSON.parse(line) as { id?: string };
				if (!parsed.id || seen.has(parsed.id)) continue;
				seen.add(parsed.id);
				order.push(parsed.id);
			} catch {
				// Ignore a partial or corrupt tail line.
			}
		}
		if (order.length > SEEN_ID_LIMIT) {
			this.compactNeeded = true;
			return order.slice(-SEEN_ID_LIMIT);
		}
		return order;
	}

	private writeIDs(ids: string[], flags: string) {
		const dir = dirname(this.file);
		if (dir) mkdirSync(dir, { recursive: true });
		const fd = openSync(this.file, flags, 0o600);
		try {
			const ts = new Date().toISOString();
			// Prefix every record with a newline, matching the runner: a crash-truncated
			// tail then cannot swallow the next batch when it is appended.
			const body = ids.map((id) => "\n" + JSON.stringify({ id, ts }) + "\n").join("");
			writeSync(fd, body);
			fsyncSync(fd);
		} finally {
			closeSync(fd);
		}
	}

	private append(ids: string[]) {
		if (ids.length === 0) return;
		this.writeIDs(ids, "a");
	}

	private compact() {
		const tmp = `${this.file}.${process.pid}.tmp`;
		try {
			// Write the compacted window through a temp+rename, with the same newline guard.
			const compacted = this.order.map((id) => "\n" + JSON.stringify({ id, ts: new Date().toISOString() }) + "\n").join("");
			const dir = dirname(this.file);
			if (dir) mkdirSync(dir, { recursive: true });
			const fd = openSync(tmp, "w", 0o600);
			try {
				writeSync(fd, compacted);
				fsyncSync(fd);
			} finally {
				closeSync(fd);
			}
			renameSync(tmp, this.file);
		} catch (err) {
			try {
				unlinkSync(tmp);
			} catch {
				// Ignore cleanup failure.
			}
			throw err;
		}
	}

	mark(id: string | undefined) {
		if (!id || this.set.has(id)) return;
		this.set.add(id);
		this.order.push(id);
		this.pending.push(id);
		while (this.order.length > SEEN_ID_LIMIT) {
			const oldest = this.order.shift();
			if (oldest) this.set.delete(oldest);
			this.compactNeeded = true;
		}
		if (this.pending.length >= DEDUP_BATCH_SIZE) this.flush();
	}

	flush() {
		if (this.pending.length === 0 && !this.compactNeeded) return;
		const pending = this.pending;
		this.pending = [];
		const compact = this.compactNeeded;
		this.compactNeeded = false;
		try {
			if (compact) this.compact();
			else this.append(pending);
		} catch (err) {
			this.pending = pending.concat(this.pending);
			if (compact) this.compactNeeded = true;
			this.report(`flush ${this.file} failed: ${errMessage(err)}`);
		}
	}

	close() {
		if (this.timer) clearInterval(this.timer);
		this.timer = undefined;
		this.flush();
	}
}

// The default dedup file is single-owner per (bridge URL, team, workspace, agent).
// Two live processes using the same identity against the same bridge must not share it;
// give each a distinct MSGBUS_DEDUP_FILE (or identity). No cross-process lock is taken.
function dedupFilePath(url: string, team: string, ws: string, agent: string): string {
	const explicit = process.env.MSGBUS_DEDUP_FILE;
	if (explicit) return explicit;
	const urlKey = sanitizeToken(new URL(url).host, "bridge");
	const base = `${urlKey}-${sanitizeToken(team, "team")}-${sanitizeToken(ws, "ws")}-${sanitizeToken(agent, "agent")}`;
	const dir = process.env.MSGBUS_DEDUP_DIR;
	return dir ? pathJoin(dir, `nervebus-dedup-${base}.jsonl`) : pathJoin(tmpdir(), `nervebus-dedup-${base}.jsonl`);
}

async function fetchJson<T>(url: string, init: RequestInit): Promise<T> {
	const res = await fetch(url, init);
	const text = await res.text();
	if (!res.ok) {
		throw new HttpError(res.status, text);
	}
	try {
		return JSON.parse(text) as T;
	} catch {
		throw new Error(`Expected JSON from ${url}, got: ${text.slice(0, 120).replace(/\s+/g, " ").trim()}`);
	}
}

type ReplyToRef = { team?: string; ws?: string; agent?: string; corr_id?: string };

// formatReplyTo renders reply_to as team[/ws][/agent][#corr_id], skipping empty segments.
function formatReplyTo(rt: ReplyToRef | undefined): string {
	if (!rt?.team) return "";
	const path = [rt.team, rt.ws, rt.agent].filter(Boolean).join("/");
	return rt.corr_id ? `${path}#${rt.corr_id}` : path;
}

// Incoming payload is data the sender attached, not text to repeat: it gets its own labeled
// block so a reply does not paste it into the summary.
function formatPayloadBlock(payload: unknown): string[] {
	return ["[received envelope.payload (structured data; do NOT paste it into your summary)]", JSON.stringify(payload), "[end envelope.payload]"];
}

// normalizePayload pins the wire contract for the `payload` argument to a JSON value that is
// not a string. Models sometimes pass a JSON-encoded string ("{\"a\":1}") instead of the object
// {a:1}; the bridge accepts both, so the stored payload would be inconsistent. A string that
// parses to a plain object ({...}) is parsed to that object before publish. A string that is
// not a JSON object (a number, a bare string, an array, or invalid JSON) is left as-is: it is
// a legitimate JSON value, not a mis-encoded object.
function normalizePayload(payload: unknown): unknown {
	if (typeof payload !== "string") return payload;
	const trimmed = payload.trim();
	if (!trimmed.startsWith("{")) return payload;
	try {
		const parsed: unknown = JSON.parse(trimmed);
		if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) return parsed;
	} catch {
		// Not valid JSON: keep the string as a literal JSON value.
	}
	return payload;
}

const REPLY_GUIDANCE =
	"Reply ONCE via nervebus_reply (auto-routes reply_to). Pass reply_to_id=<the id= value above, evt_...> when several messages are pending. Put structured JSON in the tool's payload argument, never inside summary. If the body says no reply is needed (or is a pure receipt, Rule 8), do NOT reply (the body wins over this footer). If forwarding/delegating a relay via nervebus_send, pass parent_id=<this id> with inherit_reply_to=true (keeps the original reply_to) and do NOT also call nervebus_reply — let the final agent reply.";

const FORWARD_NOTE =
	"reply_to is not the sender: nervebus_reply (reply_to_id=<id>) answers reply_to directly; to forward the work instead, call nervebus_send with parent_id=<id> and inherit_reply_to=true, and send no reply.";

// formatHop shows the hop budget once a relay has started (hop > 0) or when it is not the default.
function formatHop(env: Envelope): string {
	const hop = env.hop ?? 0;
	if (hop === 0 && (env.max_hops === undefined || env.max_hops === DEFAULT_MAX_HOPS)) return "";
	return `hop=${hop}/${env.max_hops ?? DEFAULT_MAX_HOPS}`;
}

// replyToElsewhere reports a reply_to that targets someone other than the sender (a relayed request).
function replyToElsewhere(env: Envelope): boolean {
	const rt = env.reply_to;
	if (!rt) return false;
	return rt.team !== env.team || (!!rt.ws && rt.ws !== env.ws) || (!!rt.agent && rt.agent !== env.from);
}

function formatHeader(src: string, self: string | undefined, meta: string): string {
	return self ? `[Nervebus] from ${src} -> you (${self}) (${meta})` : `[Nervebus] ${src} (${meta})`;
}

function formatIncoming(env: Envelope, self?: string): string {
	const src = [env.team, env.ws, env.from].filter(Boolean).join("/");
	const meta = [
		env.id ? `id=${env.id}` : "",
		`kind=${env.kind}`,
		env.trace_id ? `trace=${env.trace_id}` : "",
		env.corr_id ? `corr=${env.corr_id}` : "",
		env.delivery ? `delivery=${env.delivery}` : "",
		formatHop(env),
		formatReplyTo(env.reply_to) ? `reply_to=${formatReplyTo(env.reply_to)}` : "",
		env.no_reply ? "no_reply" : "",
	]
		.filter(Boolean)
		.join(" ");
	const lines = [formatHeader(src, self, meta), env.summary || "(no summary)"];
	if (env.refs?.length) {
		lines.push(`refs: ${env.refs.map((r) => r.uri).join(", ")}`);
	}
	if (env.payload !== undefined) {
		lines.push(...formatPayloadBlock(env.payload));
	}
	const formatBody = "`STATUS: <TOKEN> - <headline>` (TOKEN: APPROVE|REQUEST_CHANGES|PASS|FAIL|DONE|BLOCKED|INFO); <=12 logical lines; <=1200 chars; details in flat payload (<=64 KiB).";
	if (env.no_reply) {
		lines.push("No reply expected (no_reply): do not call nervebus_reply for this message.");
	} else if (env.kind === "response" || env.kind === "event") {
		lines.push("Receipt/event — do not reply unless the body asks a question or requests work/a reply (Rule 8).");
		lines.push(`Format (if replying): ${formatBody}`);
	} else {
		if (hopBudgetExhausted(env)) {
			lines.push(`Hop budget reached (hop=${env.hop ?? 0}/${env.max_hops && env.max_hops > 0 ? env.max_hops : DEFAULT_MAX_HOPS}): do not call nervebus_reply or forward with parent_id=<id>; any further hop would exceed max_hops.`);
		} else {
			// The relay note comes first: reply_to is elsewhere, so "Reply ONCE" must not read as
			// an order to answer the sender.
			if (replyToElsewhere(env)) lines.push(FORWARD_NOTE);
			lines.push(REPLY_GUIDANCE);
			lines.push(`Format: ${formatBody}`);
		}
	}
	return lines.join("\n");
}

function sleep(ms: number, signal: AbortSignal): Promise<void> {
	return new Promise((resolve) => {
		if (signal.aborted) return resolve();
		const t = setTimeout(resolve, ms);
		signal.addEventListener(
			"abort",
			() => {
				clearTimeout(t);
				resolve();
			},
			{ once: true },
		);
	});
}

interface Runtime {
	conn: ConnState | null;
	/** Join generation: only the newest join/leave/autoJoin attempt may install a connection. */
	gen: number;
	autoJoinTimer?: ReturnType<typeof setTimeout> | null;
	autoJoinAttempts?: number;
	/** Reply bookkeeping of the last torn-down connection, reused when the same identity rejoins. */
	carry?: ReplyCarry;
}

// ReplyCarry is the reply state a rejoin of the same url+identity keeps: a message already
// shown to the model stays repliable by id, and an answered one stays answered. An explicit
// leave drops it.
interface ReplyCarry {
	key: string;
	lastIncoming: Envelope | null;
	pendingReplies: Envelope[];
	repliedIds: string[];
	noReplyIds: string[];
	forwardedIds: string[];
	hopExhaustedIds: string[];
}

// restoreReplyCarry seeds a fresh connection with the carried reply state when it is the same
// identity, and always consumes the carry.
function restoreReplyCarry(rt: Runtime, state: ConnState) {
	const carry = rt.carry;
	rt.carry = undefined;
	if (carry?.key !== carryKey(state.url, state.team, state.ws, state.agent)) return;
	state.lastIncoming = carry.lastIncoming;
	state.pendingReplies = carry.pendingReplies.slice();
	for (const id of carry.repliedIds) rememberBoundedId(state.repliedIds, state.repliedOrder, id);
	for (const id of carry.noReplyIds) rememberBoundedId(state.noReplyIds, state.noReplyOrder, id);
	for (const id of carry.forwardedIds) rememberBoundedId(state.forwardedIds, state.forwardedOrder, id);
	for (const id of carry.hopExhaustedIds) rememberBoundedId(state.hopExhaustedIds, state.hopExhaustedOrder, id);
}

function carryKey(url: string, team: string, ws: string, agent: string): string {
	return [url, team, ws, agent].join("\u0000");
}

function cancelAutoJoin(rt: Runtime) {
	if (rt.autoJoinTimer) {
		clearTimeout(rt.autoJoinTimer);
		rt.autoJoinTimer = null;
	}
	rt.autoJoinAttempts = 0;
}

function isExpiredEnvelope(env: Envelope, nowMs: number = Date.now()): boolean {
	if (!env.expires_at || typeof env.expires_at !== "string") return false;
	const ts = Date.parse(env.expires_at);
	return Number.isFinite(ts) && ts <= nowMs;
}

async function publishEvent(c: ConnState, env: Partial<Envelope> & Pick<Envelope, "kind">) {
	const body: Envelope = {
		id: env.id || generateEventId(),
		team: c.team,
		ws: c.ws,
		from: c.agent,
		...env,
	};
	let lastErr: unknown;
	for (let attempt = 0; attempt <= PUBLISH_MAX_RETRIES; attempt++) {
		if (c.abort.signal.aborted) {
			throw new Error("Nervebus session closed");
		}
		try {
			return await fetchJson<{ id: string; subject: string; seq: number }>(`${c.url}/api/events`, {
				method: "POST",
				headers: authHeaders(c.token, true),
				body: JSON.stringify(body),
				signal: AbortSignal.timeout(PUBLISH_TIMEOUT_MS),
			});
		} catch (err) {
			lastErr = err;
			if (err instanceof HttpError && err.status >= 400 && err.status < 500) {
				throw err;
			}
			if (attempt < PUBLISH_MAX_RETRIES) {
				const retrySignal = c.abort.signal;
				await sleep(250 * 2 ** attempt, retrySignal);
			}
		}
	}
	throw lastErr;
}

function markConnHealthy(c: ConnState) {
	if (!c.healthy) {
		c.healthy = true;
		c.lastError = "";
		c.lastCtx?.ui?.notify?.(`Reconnected to Nervebus (${c.url})`, "info");
	}
}

function markConnError(c: ConnState, err: unknown) {
	c.lastError = errMessage(err);
	if (c.healthy) {
		c.healthy = false;
		c.lastCtx?.ui?.notify?.(`Lost Nervebus connection (${c.url}): ${c.lastError}. Retrying...`, "warning");
	}
}

function emitState(c: ConnState, state: string, summary: string, extra?: Partial<Envelope>) {
	// Fire-and-forget: callers may chain on the returned promise, but an unobserved failure
	// must never become an unhandled rejection.
	const p = publishEvent(c, { kind: "event", state, summary, ...extra });
	void p.then(
		() => {
			if (!c.abort.signal.aborted) markConnHealthy(c);
		},
		(err) => {
			if (!c.abort.signal.aborted) markConnError(c, err);
		},
	);
	return p;
}

function rememberBoundedId(ids: Set<string>, order: string[], id: string | undefined): boolean {
	if (!id) return false;
	if (ids.has(id)) return true;
	ids.add(id);
	order.push(id);
	while (order.length > SEEN_ID_LIMIT) {
		const oldest = order.shift();
		if (oldest) ids.delete(oldest);
	}
	return false;
}

function recordSeenId(c: ConnState, id: string | undefined): boolean {
	const duplicate = rememberBoundedId(c.seenIds, c.seenOrder, id);
	if (!duplicate) c.dedup?.mark(id);
	return duplicate;
}

function recordNoReplyId(c: ConnState, id: string | undefined) {
	rememberBoundedId(c.noReplyIds, c.noReplyOrder, id);
}

function recordRepliedId(c: ConnState, id: string | undefined) {
	rememberBoundedId(c.repliedIds, c.repliedOrder, id);
}

// enqueueIncoming queues env for reply. Past PENDING_REPLY_LIMIT the oldest entry that is not
// mid-reply is evicted (an in-flight reply stays retryable if its publish fails); evicted entries
// are returned so the caller can warn. The rollback restores the queue and lastIncoming, so a
// failed delivery leaves no trace.
function enqueueIncoming(c: ConnState, env: Envelope): { rollback: () => void; evicted: Envelope[] } {
	const prevLastIncoming = c.lastIncoming;
	const prevQueue = c.pendingReplies.slice();
	const evicted: Envelope[] = [];
	c.lastIncoming = env;
	c.pendingReplies.push(env);
	while (c.pendingReplies.length > PENDING_REPLY_LIMIT) {
		const idx = c.pendingReplies.findIndex((e) => e !== env && (!e.id || !c.inFlightReplyIds.has(e.id)));
		if (idx < 0) break;
		evicted.push(...c.pendingReplies.splice(idx, 1));
	}
	const rollback = () => {
		c.pendingReplies.splice(0, c.pendingReplies.length, ...prevQueue);
		c.lastIncoming = prevLastIncoming;
	};
	return { rollback, evicted };
}

// hopBudgetExhausted reports a message that can be neither answered nor forwarded: a reply or
// a relay is hop+1, and the bridge refuses hop >= max_hops.
function hopBudgetExhausted(env: Envelope): boolean {
	return (env.hop ?? 0) + 1 >= (env.max_hops && env.max_hops > 0 ? env.max_hops : DEFAULT_MAX_HOPS);
}

// queueForReply makes env replyable. A no_reply message and a message with no hop budget left
// never enter the pending-reply queue, so a default nervebus_reply cannot pick them or be blocked
// by them; their ids are remembered to give a precise refusal.
function queueForReply(c: ConnState, env: Envelope): { rollback: () => void; evicted: Envelope[] } {
	if (env.no_reply) {
		recordNoReplyId(c, env.id);
		return { rollback: () => {}, evicted: [] };
	}
	if (hopBudgetExhausted(env)) {
		rememberBoundedId(c.hopExhaustedIds, c.hopExhaustedOrder, env.id);
		return { rollback: () => {}, evicted: [] };
	}
	return enqueueIncoming(c, env);
}

function warnEvicted(c: ConnState, evicted: Envelope[]) {
	for (const dropped of evicted) {
		c.lastCtx?.ui?.notify?.(`Nervebus pending-reply queue full (${PENDING_REPLY_LIMIT}): ${dropped.id ?? "unnamed event"} can no longer be replied to by id`, "warning");
	}
}

function selectReplyTarget(c: ConnState, replyToId?: string): Envelope | null {
	if (replyToId) {
		if (c.noReplyIds.has(replyToId)) {
			throw new Error(`Nervebus message ${replyToId} is marked no_reply; do not reply to it`);
		}
		if (c.hopExhaustedIds.has(replyToId)) {
			throw new Error(`Hop budget exhausted for Nervebus message ${replyToId} (hop+1 >= max_hops): do not reply to it or forward it`);
		}
		if (c.inFlightReplyIds.has(replyToId)) {
			throw new Error(`Reply already in progress for Nervebus message ${replyToId}`);
		}
		if (c.repliedIds.has(replyToId)) {
			throw new Error(`Already replied to Nervebus message ${replyToId}`);
		}
		if (c.forwardedIds.has(replyToId)) {
			throw new Error(`Already forwarded Nervebus message ${replyToId}; let the final recipient reply`);
		}
		const pending = c.pendingReplies.find((e) => e.id === replyToId);
		if (pending) return pending;
		if (c.lastIncoming?.id === replyToId) return c.lastIncoming;
		throw new Error(`No pending Nervebus message with id ${replyToId}`);
	}
	const pending = c.pendingReplies.find((e) => !e.id || (!c.repliedIds.has(e.id) && !c.inFlightReplyIds.has(e.id)));
	if (pending) return pending;
	if (c.lastIncoming && (!c.lastIncoming.id || (!c.repliedIds.has(c.lastIncoming.id) && !c.inFlightReplyIds.has(c.lastIncoming.id)))) {
		return c.lastIncoming;
	}
	return null;
}

function commitReplyTarget(c: ConnState, original: Envelope) {
	recordRepliedId(c, original.id);
	removePending(c, original);
}

// consumeForwarded takes a relay parent that was forwarded with inherit_reply_to out of the
// pending replies: the final recipient answers it, so a later nervebus_reply must neither pick
// it by default nor answer it by id.
function consumeForwarded(c: ConnState, parent: Envelope) {
	rememberBoundedId(c.forwardedIds, c.forwardedOrder, parent.id);
	removePending(c, parent);
}

function removePending(c: ConnState, original: Envelope) {
	const idx = c.pendingReplies.findIndex((e) => e === original || (!!original.id && e.id === original.id));
	if (idx >= 0) c.pendingReplies.splice(idx, 1);
	if (c.lastIncoming === original || (!!original.id && c.lastIncoming?.id === original.id)) {
		c.lastIncoming = c.pendingReplies.length > 0 ? c.pendingReplies[c.pendingReplies.length - 1] : null;
	}
}

async function ackMessage(c: ConnState, token: string | undefined, action: "ack" | "nak") {
	if (!token) return;
	// The hub redelivers an unacked message, so a nak is simply "do not ack".
	if (action === "ack") queueHubAck(c, token);
}

function queueHubAck(c: ConnState, id: string | undefined) {
	if (!id) return;
	c.hubAckPending.push(id);
	if (c.hubAckPending.length >= HUB_ACK_BATCH_SIZE) void flushHubAcks(c);
}

async function flushHubAcks(c: ConnState) {
	if (c.hubAckPending.length === 0) return;
	const ids = c.hubAckPending;
	c.hubAckPending = [];
	try {
		await fetchJson(`${c.url}/hub/ack`, {
			method: "POST",
			headers: authHeaders(c.token, true),
			body: JSON.stringify(ids),
			signal: AbortSignal.timeout(5_000),
		});
	} catch (err) {
		c.hubAckPending = ids.concat(c.hubAckPending);
		if (!c.abort.signal.aborted) {
			c.lastCtx?.ui?.notify?.(`Nervebus hub ack failed: ${errMessage(err)}`, "warning");
		}
	}
}

async function requestHubLease(c: ConnState) {
	try {
		await fetchJson(`${c.url}/hub/join`, {
			method: "POST",
			headers: authHeaders(c.token, true),
			body: "{}",
			signal: AbortSignal.any([c.abort.signal, AbortSignal.timeout(PROBE_TIMEOUT_MS)]),
		});
	} catch (err) {
		if (err instanceof HttpError && (err.status === 401 || err.status === 403)) {
			throw taggedError(`Authentication failed at ${c.url} (${err.message}). Set MSGBUS_TOKEN and retry.`, false);
		}
		throw err;
	}
}

async function consumeHubStream(res: Response, onFrame: (frame: AgentFrame) => Promise<void>) {
	if (!res.body) throw new Error("hub stream has no body");
	const reader = res.body.getReader();
	const decoder = new TextDecoder();
	let buffer = "";
	for (;;) {
		const { value, done } = await reader.read();
		if (done) break;
		buffer += decoder.decode(value, { stream: true });
		for (;;) {
			const nl = buffer.indexOf("\n");
			if (nl < 0) break;
			const line = buffer.slice(0, nl).trim();
			buffer = buffer.slice(nl + 1);
			if (line) await onFrame(JSON.parse(line) as AgentFrame);
		}
	}
	buffer += decoder.decode();
	const tail = buffer.trim();
	if (tail) await onFrame(JSON.parse(tail) as AgentFrame);
}

async function runHubLoop(pi: ExtensionAPI, rt: Runtime, c: ConnState) {
	let backoff = 1000;
	let needJoin = false; // activateSession already opened the initial lease
	const signal = c.abort.signal;
	while (!signal.aborted) {
		try {
			if (needJoin) await requestHubLease(c);
			needJoin = true;
			const res = await fetch(`${c.url}/hub/agent`, {
				method: "GET",
				headers: authHeaders(c.token),
				signal,
			});
			if (!res.ok) {
				const text = await res.text();
				throw new HttpError(res.status, text);
			}
			markConnHealthy(c);
			backoff = 1000;
			await consumeHubStream(res, async (frame) => {
				if (signal.aborted) return;
				const item: DeliveryItem = {
					seq: frame.seq,
					subject: frame.kind,
					num_delivered: frame.num_delivered ?? 1,
					ack_token: frame.id,
					envelope: frame.env,
				};
				await handleIncomingMessage(pi, c, item);
			});
			throw new Error("hub stream ended");
		} catch (err) {
			const next = await handlePollError(rt, c, err, backoff);
			if (next === null) return;
			backoff = next;
		}
	}
}

// isOwnMail reports a broadcast or direct message this session itself sent. An agent's
// identity is team+ws+name and the bridge forces from to the token name, so a match is always us.
function isOwnMail(c: ConnState, env: Envelope): boolean {
	return (env.delivery === "broadcast" || env.delivery === "direct") && env.from === c.agent && env.ws === c.ws && (env.team ?? c.team) === c.team;
}

// busySelfHealMs is the bounded window after which a synchronously-set busy flag is cleared if
// the triggered turn never reached agent_start. It is generous (a real turn's agent_start fires
// almost immediately, before the LLM request) so it only trips when the turn genuinely failed to
// start. Overridable via MSGBUS_BUSY_SELF_HEAL_MS for tests.
function busySelfHealMs(): number {
	const n = Number(process.env.MSGBUS_BUSY_SELF_HEAL_MS);
	return Number.isFinite(n) && n > 0 ? n : 5_000;
}

// clearBusySelfHeal cancels the pending self-heal timer, if any.
function clearBusySelfHeal(c: ConnState) {
	if (c.busySelfHealTimer) {
		clearTimeout(c.busySelfHealTimer);
		c.busySelfHealTimer = undefined;
	}
}

// armBusySelfHeal starts a bounded fallback that un-sticks c.busy if a triggered turn never
// reaches agent_start (e.g. it fails before the agent loop starts). Without it, the synchronous
// busy set in handleIncomingMessage would persist forever and every later message would queue as
// a followUp instead of starting a new turn. The timer is cleared on agent_start/agent_end and on
// teardown, so it never leaks and never clears a legitimately busy turn.
function armBusySelfHeal(c: ConnState) {
	clearBusySelfHeal(c);
	const t = setTimeout(() => {
		c.busySelfHealTimer = undefined;
		if (c.abort.signal.aborted) return;
		if (c.busy) {
			c.busy = false;
			c.lastCtx?.ui?.notify?.("Nervebus: triggered turn never started; self-healed the busy flag", "warning");
			emitState(c, "idle", "busy self-healed (triggered turn never started)");
		}
	}, busySelfHealMs());
	c.busySelfHealTimer = t;
	t.unref?.();
}

async function handleIncomingMessage(pi: ExtensionAPI, c: ConnState, item: DeliveryItem) {
	const env = item.envelope;
	if (env.id && c.seenIds.has(env.id)) {
		// Already delivered to this session (e.g. previous ack failed); ack without re-triggering LLM turn.
		await ackMessage(c, item.ack_token, "ack");
		return;
	}
	if (isExpiredEnvelope(env)) {
		recordSeenId(c, env.id);
		await ackMessage(c, item.ack_token, "ack");
		c.lastCtx?.ui?.notify?.(`Nervebus skipped expired message ${env.id ?? ""} (expires_at=${env.expires_at})`, "warning");
		return;
	}
	if (isOwnMail(c, env)) {
		// A broadcast reaches its sender too, and a direct message can only name its own sender
		// by mistake; the sender needs no copy of its own message. Queue work is never dropped here.
		recordSeenId(c, env.id);
		await ackMessage(c, item.ack_token, "ack");
		return;
	}
	const maxHops = env.max_hops && env.max_hops > 0 ? env.max_hops : DEFAULT_MAX_HOPS;
	if ((env.hop ?? 0) >= maxHops) {
		emitState(c, "error", `hop limit exceeded (${env.hop}/${maxHops}) for ${env.id ?? ""}`, {
			trace_id: env.trace_id,
			corr_id: env.corr_id || env.id,
			reply_to: env.reply_to,
			hop: env.hop,
			max_hops: maxHops,
			payload: { reason: "hop_limit_exceeded", event_id: env.id, hop: env.hop, max_hops: maxHops },
		});
		c.lastCtx?.ui?.notify?.(`Nervebus hop limit (${env.hop}/${maxHops}) dropped ${env.id}`, "warning");
		recordSeenId(c, env.id);
		await ackMessage(c, item.ack_token, "ack");
		return;
	}

	const { rollback, evicted } = queueForReply(c, env);
	// Decide the delivery mode once, then mark the turn pending synchronously. A triggerTurn
	// that starts a new turn does not set c.busy until agent_start fires, which is after this
	// function returns; a burst frame 2..N landing in that window would otherwise see
	// busy=false and trigger a second turn instead of queueing as a followUp. agent_start
	// re-asserts busy and agent_end clears it, so the early set is safe.
	const wasBusy = c.busy;
	try {
		pi.sendMessage(
			{ customType: "nervebus", content: formatIncoming(env, [c.team, c.ws, c.agent].filter(Boolean).join("/")), display: true, details: env },
			wasBusy ? { triggerTurn: true, deliverAs: "followUp" } : { triggerTurn: true },
		);
		if (!wasBusy) {
			c.busy = true;
			armBusySelfHeal(c);
		}
	} catch (err) {
		// Commit-after-effect: undo local state and leave the item unacked so redelivery retries.
		rollback();
		c.lastCtx?.ui?.notify?.(`Nervebus delivery failed for ${env.id ?? ""}: ${errMessage(err)}`, "warning");
		return;
	}
	warnEvicted(c, evicted);
	recordSeenId(c, env.id);
	// Best-effort ack after the message reached Pi; seenIds guards against redelivery if ack fails.
	await ackMessage(c, item.ack_token, "ack");
}

async function handlePollError(rt: Runtime, c: ConnState, err: unknown, backoff: number): Promise<number | null> {
	const signal = c.abort.signal;
	if (signal.aborted) return null;
	if ((err as { retryable?: boolean })?.retryable === false) {
		if (rt.conn === c) {
			const ctx = c.lastCtx ?? undefined;
			ctx?.ui?.notify?.(`Nervebus hub authentication failed (${errMessage(err)}); disconnecting.`, "error");
			void leaveSession(rt, ctx);
		}
		return null;
	}
	if (err instanceof HttpError && (err.status === 401 || err.status === 403)) {
		if (rt.conn === c) {
			const ctx = c.lastCtx ?? undefined;
			ctx?.ui?.notify?.(`Nervebus auth failed (${err.message}); disconnecting.`, "error");
			void leaveSession(rt, ctx);
		}
		return null;
	}
	markConnError(c, err);
	await sleep(backoff, signal);
	return Math.min(backoff * 2, 15_000);
}

async function leaveSession(rt: Runtime, ctx?: ExtensionContext) {
	rt.gen += 1;
	await teardownConn(rt, ctx);
	rt.carry = undefined;
}

// teardownConn closes the current connection without bumping the join generation, so
// activateSession can reuse it while still owning its own generation.
async function teardownConn(rt: Runtime, ctx?: ExtensionContext) {
	cancelAutoJoin(rt);
	if (!rt.conn) return;
	const old = rt.conn;
	rt.conn = null;
	rt.carry = {
		key: carryKey(old.url, old.team, old.ws, old.agent),
		lastIncoming: old.lastIncoming,
		pendingReplies: old.pendingReplies.slice(),
		repliedIds: old.repliedOrder.slice(),
		noReplyIds: old.noReplyOrder.slice(),
		forwardedIds: old.forwardedOrder.slice(),
		hopExhaustedIds: old.hopExhaustedOrder.slice(),
	};
	old.abort.abort();
	if (old.hubAckTimer) clearInterval(old.hubAckTimer);
	if (old.busySelfHealTimer) clearTimeout(old.busySelfHealTimer);
	await flushHubAcks(old);
	old.dedup?.close();
	try {
		await fetchJson(`${old.url}/hub/leave`, {
			method: "POST",
			headers: authHeaders(old.token, true),
			body: "{}",
			signal: AbortSignal.timeout(2_000),
		});
	} catch {
		// Ignore shutdown network errors.
	}
	ctx?.ui?.notify?.(`Left Nervebus (${old.team}/${old.agent})`, "info");
}

interface WhoAmI {
	team?: string;
	default_ws?: string;
	name?: string;
	bridge_version?: string;
	protocol_version?: number;
	auth_enabled?: boolean;
	capabilities?: string[];
}

function taggedError(message: string, retryable: boolean): Error & { retryable: boolean } {
	return Object.assign(new Error(message), { retryable });
}

async function probeConnection(url: string, token: string): Promise<WhoAmI> {
	let health: { ok?: boolean };
	try {
		health = await fetchJson<{ ok?: boolean }>(`${url}/healthz`, {
			signal: AbortSignal.timeout(PROBE_TIMEOUT_MS),
		});
	} catch (err) {
		if (err instanceof HttpError) {
			throw taggedError(
				`Nervebus health check failed at ${url} (${err.message}). Check URL or bus-bridge status.`,
				err.status >= 500 || err.status === 429,
			);
		}
		throw taggedError(`Cannot reach Nervebus at ${url}: ${errMessage(err)}`, true);
	}
	if (health?.ok !== true) {
		throw taggedError(`Endpoint ${url} is not a healthy Nervebus bus-bridge (/healthz did not return ok=true).`, true);
	}
	try {
		return await fetchJson<WhoAmI>(`${url}/api/whoami`, {
			headers: authHeaders(token),
			signal: AbortSignal.timeout(PROBE_TIMEOUT_MS),
		});
	} catch (err) {
		if (err instanceof HttpError && (err.status === 401 || err.status === 403)) {
			throw taggedError(`Authentication failed at ${url} (${err.message}). Set MSGBUS_TOKEN and retry.`, false);
		}
		const retryable = err instanceof HttpError ? err.status >= 500 || err.status === 429 : true;
		throw taggedError(`Identity check (/api/whoami) failed at ${url}: ${errMessage(err)}`, retryable);
	}
}

function handleStartupJoinError(pi: ExtensionAPI, rt: Runtime, ctx: ExtensionContext, err: unknown) {
	const retryable = (err as { retryable?: boolean })?.retryable !== false;
	if (!retryable || rt.conn) {
		cancelAutoJoin(rt);
		ctx.ui?.notify?.(`Nervebus join failed: ${errMessage(err)}`, "error");
		return;
	}
	const attempts = (rt.autoJoinAttempts ?? 0) + 1;
	rt.autoJoinAttempts = attempts;
	const delay = Math.min(1_000 * 2 ** Math.min(attempts - 1, 5), 30_000);
	ctx.ui?.notify?.(`Nervebus join failed (${errMessage(err)}); retrying in ${delay}ms`, "warning");
	rt.autoJoinTimer = setTimeout(() => {
		rt.autoJoinTimer = null;
		if (!rt.conn) void attemptStartupJoin(pi, rt, ctx);
	}, delay);
	rt.autoJoinTimer.unref?.();
}

// runJoin is the single join entry point. Each call takes a new generation, so a stale
// attempt (superseded by a newer join, leave or auto-join) aborts after every await
// without touching rt.conn. Manual joins report errors; startup joins retry with backoff.
async function runJoin(pi: ExtensionAPI, rt: Runtime, ctx: ExtensionContext, opts: JoinOptions, manual: boolean) {
	const gen = ++rt.gen;
	if (manual) cancelAutoJoin(rt);
	const token = process.env.MSGBUS_TOKEN || "";
	try {
		const url = normalizeUrl(opts.url || process.env.MSGBUS_URL || DEFAULT_URL);
		const who = await probeConnection(url, token);
		if (rt.gen !== gen) return;
		if (!manual) cancelAutoJoin(rt);
		await activateSession(pi, rt, ctx, opts, url, token, who, gen);
	} catch (err) {
		if (rt.gen !== gen) return;
		if (manual) ctx.ui?.notify?.(`Nervebus join failed: ${errMessage(err)}`, "error");
		else handleStartupJoinError(pi, rt, ctx, err);
	}
}

function attemptStartupJoin(pi: ExtensionAPI, rt: Runtime, ctx: ExtensionContext) {
	return runJoin(pi, rt, ctx, {}, false);
}

function joinSession(pi: ExtensionAPI, rt: Runtime, ctx: ExtensionContext, opts: JoinOptions = {}) {
	return runJoin(pi, rt, ctx, opts, true);
}

async function activateSession(
	pi: ExtensionAPI,
	rt: Runtime,
	ctx: ExtensionContext,
	opts: JoinOptions,
	url: string,
	token: string,
	who: WhoAmI,
	gen: number,
) {
	if (!Array.isArray(who.capabilities) || !who.capabilities.includes("hub_v2")) {
		if (who.auth_enabled === false) {
			throw taggedError(`Bridge at ${url} runs without token authentication; hub v2 requires auth. Restart bus-bridge with -auth-file and set MSGBUS_TOKEN.`, false);
		}
		throw taggedError(`Bridge at ${url} does not advertise hub_v2; upgrade bus-bridge.`, false);
	}
	await teardownConn(rt);
	if (rt.gen !== gen) return; // superseded while the old connection was closing
	// The hub binds the stream to the token identity, so whoami wins over flags.
	const team = sanitizeToken(who.team || opts.team || process.env.MSGBUS_TEAM || "", "pi-team");
	const ws = sanitizeToken(who.default_ws || opts.ws || process.env.MSGBUS_WS || team, team);
	const agent = sanitizeToken(who.name || opts.agent || process.env.MSGBUS_AGENT || `pi-${hostname()}`, "pi_agent");

	const state: ConnState = {
		url,
		token,
		team,
		ws,
		agent,
		hubAckPending: [],
		abort: new AbortController(),
		busy: false,
		healthy: true,
		lastError: "",
		lastIncoming: null,
		pendingReplies: [],
		seenIds: new Set(),
		seenOrder: [],
		repliedIds: new Set(),
		repliedOrder: [],
		noReplyIds: new Set(),
		noReplyOrder: [],
		forwardedIds: new Set(),
		forwardedOrder: [],
		hopExhaustedIds: new Set(),
		hopExhaustedOrder: [],
		inFlightReplyIds: new Set(),
		lastCtx: ctx,
	};
	const dedup = new DurableDedup(dedupFilePath(url, team, ws, agent), (message) => {
		ctx.ui?.notify?.(`Nervebus dedup ${message}`, "warning");
	});
	for (const id of dedup.loaded) rememberBoundedId(state.seenIds, state.seenOrder, id);
	state.dedup = dedup;
	restoreReplyCarry(rt, state);
	try {
		await requestHubLease(state);
	} catch (err) {
		dedup.close();
		throw err;
	}
	if (rt.gen !== gen) {
		dedup.close();
		state.abort.abort();
		return;
	}
	rt.conn = state;
	state.hubAckTimer = setInterval(() => {
		void flushHubAcks(state);
	}, HUB_ACK_FLUSH_MS);
	state.hubAckTimer.unref?.();
	void runHubLoop(pi, rt, state);
	const serverProto = who.protocol_version && who.protocol_version > 0 ? who.protocol_version : 1;
	if (serverProto !== EXPECTED_PROTOCOL_VERSION) {
		ctx.ui?.notify?.(
			`Nervebus protocol_version mismatch: bridge=${serverProto} extension=${EXPECTED_PROTOCOL_VERSION} (consider updating)`,
			"warning",
		);
	}
	ctx.ui?.notify?.(`Joined Nervebus: ${team}/${ws}/${agent} (${url})`, "info");
}

function parseJoinArgs(parts: string[]): JoinOptions {
	const pos: string[] = [];
	let url: string | undefined;
	for (let i = 0; i < parts.length; i++) {
		const p = parts[i];
		if (p === "--url") {
			const next = parts[++i];
			if (!next || next.startsWith("-")) throw new Error("Missing value after --url");
			url = next;
		} else if (p.startsWith("--url=")) {
			url = p.slice("--url=".length);
			if (!url) throw new Error("Missing value after --url=");
		} else if (p.startsWith("-")) {
			throw new Error(`Unknown flag "${p}" (supported: --url <url>)`);
		} else {
			pos.push(p);
		}
	}
	if (pos.length > 3) {
		throw new Error(`Too many positional arguments (expected <team> [agent] [ws])`);
	}
	return { team: pos[0], agent: pos[1], ws: pos[2], url };
}

function requireConn(rt: Runtime): ConnState {
	if (!rt.conn) throw new Error("Not joined to Nervebus; run /nervebus join <team> [agent] [ws] [--url <url>]");
	return rt.conn;
}

function registerNervebusCommand(pi: ExtensionAPI, rt: Runtime) {
	pi.registerCommand("nervebus", {
		description: "Manage Nervebus interactive collaboration (join | leave | send | status)",
		handler: async (args, ctx) => {
			const parts = args.trim().split(/\s+/).filter(Boolean);
			const sub = (parts[0] || "status").toLowerCase();
			if (sub === "join") {
				let opts: JoinOptions;
				try {
					opts = parseJoinArgs(parts.slice(1));
				} catch (err) {
					ctx.ui.notify(`${errMessage(err)}. Usage: /nervebus join <team> [agent] [ws] [--url <url>]`, "warning");
					return;
				}
				await joinSession(pi, rt, ctx, opts);
				return;
			}
			if (sub === "leave") {
				await leaveSession(rt, ctx);
				return;
			}
			if (sub === "send") {
				if (parts.length < 3) {
					ctx.ui.notify("Usage: /nervebus send <to_team> <message>", "warning");
					return;
				}
				if (!rt.conn) {
					ctx.ui.notify("Not connected. Run /nervebus join <team> [agent] [ws] [--url <url>]", "warning");
					return;
				}
				try {
					const res = await publishEvent(rt.conn, {
						kind: "request",
						delivery: "queue",
						to_team: parts[1],
						summary: parts.slice(2).join(" "),
						max_hops: DEFAULT_MAX_HOPS,
					});
					ctx.ui.notify(`Sent to ${parts[1]} (seq ${res.seq})`, "info");
				} catch (err) {
					ctx.ui.notify(`Send failed: ${errMessage(err)}`, "error");
				}
				return;
			}
			if (sub !== "status") {
				ctx.ui.notify("Usage: /nervebus <join|send|status|leave>", "warning");
				return;
			}
			if (!rt.conn) {
				ctx.ui.notify("Nervebus: disconnected. Use /nervebus join <team> [agent] [ws] [--url <url>]", "info");
				return;
			}
			const c = rt.conn;
			const health = c.healthy ? "connected" : `reconnecting: ${c.lastError}`;
			ctx.ui.notify(`Nervebus: ${c.team}/${c.ws}/${c.agent} @ ${c.url} (${health}, busy=${c.busy})`, "info");
		},
	});
}

function findPendingById(c: ConnState, id: string): Envelope | null {
	const found = c.pendingReplies.find((e) => e.id === id);
	if (found) return found;
	return c.lastIncoming?.id === id ? c.lastIncoming : null;
}

// assertHopBudget refuses to publish an over-budget message (hop >= max_hops) locally; the
// bridge applies the same gate on ingest and answers 400 before persistence.
function assertHopBudget(hop: number, maxHops: number | undefined) {
	const max = maxHops && maxHops > 0 ? maxHops : DEFAULT_MAX_HOPS;
	if (hop >= max) {
		throw new Error(`Hop budget exhausted (hop ${hop} >= max_hops ${max}); the bridge would reject this relay with 400`);
	}
}

// Hops advance only on an explicit relay (parent_id) or nervebus_reply; a matching trace_id
// or corr_id never inherits hop, max_hops or parent_id.
function resolveSendHops(
	c: ConnState,
	params: { hop?: number; max_hops?: number; parent_id?: string },
): { hop: number; max_hops?: number; parent_id?: string } {
	if (params.parent_id && c.hopExhaustedIds.has(params.parent_id)) {
		throw new Error(`Hop budget exhausted for Nervebus message ${params.parent_id}: it cannot be forwarded`);
	}
	if (params.hop !== undefined && (!Number.isInteger(params.hop) || params.hop < 0)) {
		throw new Error(`Invalid hop ${params.hop}: must be a non-negative integer`);
	}
	const relay = params.parent_id ? findPendingById(c, params.parent_id) : null;
	const hop = params.hop ?? (relay ? (relay.hop ?? 0) + 1 : 0);
	const relayMax = relay?.max_hops && relay.max_hops > 0 ? relay.max_hops : undefined;
	let maxHops = params.max_hops ?? relayMax ?? (params.parent_id ? undefined : DEFAULT_MAX_HOPS);
	if (relayMax !== undefined && maxHops !== undefined && maxHops > relayMax) {
		maxHops = relayMax;
	}
	assertHopBudget(hop, maxHops);
	return { hop, max_hops: maxHops, parent_id: params.parent_id };
}

// SEND_PARAMS is the nervebus_send schema: delivery and to_team are always required; only
// delivery=direct uses to_ws/to; reply_to_mode is required with any reply_to_* field.
const SEND_PARAMS = Type.Object({
	summary: Type.String({ description: "Concise message summary or task instructions" }),
	delivery: Type.Union([Type.Literal("queue"), Type.Literal("broadcast"), Type.Literal("direct")], {
		description: "queue: one agent of to_team handles it; broadcast: every agent of to_team; direct: exactly to_team/to_ws/to",
	}),
	to_team: Type.String({ description: "Target team (your own team for intra-team messages)" }),
	to: Type.Optional(Type.String({ description: "Target agent (delivery=direct only)" })),
	to_ws: Type.Optional(Type.String({ description: "Target workspace (delivery=direct only)" })),
	kind: Type.Optional(Type.Union([Type.Literal("request"), Type.Literal("artifact")], { description: "request: any request, report, status update or discussion (even with a ref). artifact: only cross-team deliverables held in the L2 review gate (with -review); an agent's cross-team artifact without it is refused 403" })),
	artifact_type: Type.Optional(Type.String({ description: "Sub-topic for kind=artifact" })),
	review: Type.Optional(Type.Boolean({ description: "Set true to send cross-team artifact to L2 Review Gate" })),
	ref: Type.Optional(Type.String({ description: "External artifact URI (for payloads >64 KiB)" })),
	payload: Type.Optional(Type.Unknown({ description: "Optional JSON payload: pass a JSON object (or other JSON value), NOT a JSON-encoded string. A string that parses to a plain object is auto-parsed before publish. Bridge enforces the 64 KiB envelope limit." })),
	trace_id: Type.Optional(Type.String()),
	corr_id: Type.Optional(Type.String()),
	reply_to_team: Type.Optional(Type.String({ description: "Where the final reply goes: team" })),
	reply_to_ws: Type.Optional(Type.String({ description: "Where the final reply goes: workspace (reply_to_mode=direct)" })),
	reply_to_agent: Type.Optional(Type.String({ description: "Where the final reply goes: agent (reply_to_mode=direct)" })),
	reply_to_corr: Type.Optional(Type.String({ description: "Origin corr_id for the final reply" })),
	reply_to_mode: Type.Optional(Type.Union([Type.Literal("queue"), Type.Literal("direct")], {
		description: "Required with reply_to_team: queue (any agent of that team) or direct (team/ws/agent)",
	})),
	inherit_reply_to: Type.Optional(Type.Boolean({ description: "Relay forwarding: take reply_to (and trace_id/corr_id when omitted) from the pending message named by parent_id, so the final answer still reaches the original requester. Requires parent_id; cannot be combined with reply_to_*; refuses a no_reply parent. After it publishes, the parent leaves the pending replies: nervebus_reply to it is refused (the final recipient answers)" })),
	parent_id: Type.Optional(Type.String({ description: "Triggering event id for an explicit relay (hop = parent hop+1, max_hops clamped to the parent's). Omit for a fresh thread at hop 0; trace_id/corr_id never imply a parent" })),
	hop: Type.Optional(Type.Number({ description: "Relay hop (default: parent hop+1 when parent_id is a pending message, else 0)" })),
	max_hops: Type.Optional(Type.Number({ description: "Max relay hops (default 8; clamped to the parent's budget when parent_id is set)" })),
	no_reply: Type.Optional(Type.Boolean({ description: "Mark the message as needing no reply: receivers omit the reply instruction and nervebus_reply to it is rejected. Excludes reply_required" })),
	reply_required: Type.Optional(Type.Boolean({ description: "Ask a receiving nervebus run to answer (it sends a terminal response if its child writes none). Excludes no_reply" })),
});

// sendReplyTo builds reply_to from the nervebus_send params; reply_to_mode is required.
function sendReplyTo(params: Static<typeof SEND_PARAMS>): ReplyTo | undefined {
	if (!params.reply_to_team) return undefined;
	if (!params.reply_to_mode) throw new Error("reply_to_mode is required with reply_to_team (queue|direct)");
	return {
		team: params.reply_to_team,
		ws: params.reply_to_ws,
		agent: params.reply_to_agent,
		corr_id: params.reply_to_corr,
		mode: params.reply_to_mode,
	};
}

// inheritRelay resolves inherit_reply_to for a forwarded relay. It fails closed before
// publishing: parent_id must name a pending incoming message and no explicit reply_to_*
// field may be set. The reply_to is the request's own, or the one that routes back to its
// sender.
function inheritRelay(c: ConnState, params: Static<typeof SEND_PARAMS>): { parent: Envelope; reply_to: ReplyTo; trace_id?: string; corr_id?: string } {
	if (!params.parent_id) throw new Error("inherit_reply_to requires parent_id");
	if (params.reply_to_team || params.reply_to_ws || params.reply_to_agent || params.reply_to_corr || params.reply_to_mode) {
		throw new Error("inherit_reply_to cannot be combined with explicit reply_to_* fields");
	}
	const noReply = "inherit_reply_to cannot forward a no_reply message (no answer is expected)";
	if (c.noReplyIds.has(params.parent_id)) throw new Error(noReply);
	const orig = findPendingById(c, params.parent_id);
	if (!orig) throw new Error(parentGoneReason(c, params.parent_id));
	if (orig.no_reply) throw new Error(noReply);
	let replyTo: ReplyTo;
	if (orig.reply_to) {
		replyTo = { ...orig.reply_to };
	} else {
		const route = originRoute(orig);
		if (!route.to_team) throw new Error("inherit_reply_to: the pending message has no sender team to route back to");
		const direct = route.delivery === "direct";
		replyTo = {
			mode: direct ? "direct" : "queue",
			team: route.to_team,
			ws: direct ? route.to_ws : undefined,
			agent: direct ? route.to : undefined,
			corr_id: orig.corr_id ?? orig.id,
		};
	}
	return { parent: orig, reply_to: replyTo, trace_id: params.trace_id ?? orig.trace_id, corr_id: params.corr_id ?? orig.corr_id };
}

// parentGoneReason says why parent_id is not a pending message, so the agent can tell an
// answered or forwarded one from one it never received.
function parentGoneReason(c: ConnState, id: string): string {
	if (c.repliedIds.has(id)) return `inherit_reply_to: Nervebus message ${id} was already replied to, so it is no longer pending`;
	if (c.forwardedIds.has(id)) return `inherit_reply_to: Nervebus message ${id} was already forwarded, so it is no longer pending`;
	if (c.hopExhaustedIds.has(id)) return `inherit_reply_to: Nervebus message ${id} has no hop budget left (hop+1 >= max_hops) and cannot be forwarded`;
	return "inherit_reply_to requires parent_id matching a pending incoming message";
}

// echoPublished adds the metadata that was actually published to the publish result, so the
// caller sees the effective routing and thread without a second lookup. Undefined values
// are left out, and no_reply only when set.
function echoPublished<T extends object>(res: T, sent: Partial<Envelope>) {
	const echo: Record<string, unknown> = {};
	const keys = ["kind", "delivery", "to_team", "to_ws", "to", "trace_id", "corr_id", "parent_id", "hop", "max_hops", "reply_to"] as const;
	for (const k of keys) {
		if (sent[k] !== undefined) echo[k] = sent[k];
	}
	if (sent.no_reply) echo.no_reply = true;
	return { ...res, ...echo };
}

async function executeSend(c: ConnState, params: Static<typeof SEND_PARAMS>) {
	if (params.no_reply && params.reply_required) throw new Error("no_reply and reply_required are mutually exclusive");
	const kind = params.kind ?? (params.artifact_type || params.review ? "artifact" : "request");
	const inherited = params.inherit_reply_to ? inheritRelay(c, params) : undefined;
	const replyTo = inherited?.reply_to ?? sendReplyTo(params);
	const { hop, max_hops, parent_id } = resolveSendHops(c, params);
	const direct = params.delivery === "direct";
	const env: Partial<Envelope> & Pick<Envelope, "kind"> = {
		kind,
		delivery: params.delivery,
		to_team: params.to_team,
		to: direct ? params.to : undefined,
		to_ws: direct ? params.to_ws : undefined,
		artifact_type: params.artifact_type,
		state: params.review ? "pending_review" : undefined,
		refs: params.ref ? [{ uri: params.ref }] : undefined,
		payload: normalizePayload(params.payload),
		trace_id: params.trace_id ?? inherited?.trace_id,
		corr_id: params.corr_id ?? inherited?.corr_id,
		parent_id,
		reply_to: replyTo,
		hop,
		max_hops,
		summary: params.summary,
		no_reply: params.no_reply || undefined,
		reply_required: params.reply_required || undefined,
	};
	const res = echoPublished(await publishEvent(c, env), env);
	if (inherited) consumeForwarded(c, inherited.parent);
	return res;
}

function registerSendTool(pi: ExtensionAPI, rt: Runtime) {
	pi.registerTool({
		name: "nervebus_send",
		label: "Nervebus Send",
		description: "Send a request or artifact to another Nervebus team or agent.",
		parameters: SEND_PARAMS,
		async execute(_id, params) {
			const res = await executeSend(requireConn(rt), params);
			return { content: [{ type: "text", text: JSON.stringify(res) }], details: res };
		},
	});
}

interface ReplyParams {
	summary: string;
	reply_to_id?: string;
	delivery?: "queue" | "broadcast" | "direct";
	to_team?: string;
	to_ws?: string;
	to?: string;
	payload?: unknown;
	trace_id?: string;
	corr_id?: string;
}

type Route = { delivery?: Envelope["delivery"]; to_team?: string; to_ws?: string; to?: string };

// originRoute answers a request that carries no reply_to: direct and broadcast requests are
// answered direct to the sender, a queue request to the sender's team queue. A broadcast is
// never echoed back (it fans out N*M); without a sender ws or agent it falls back to the queue.
function originRoute(orig: Envelope): Route {
	if (orig.delivery === "broadcast") {
		return orig.ws && orig.from ? { delivery: "direct", to_team: orig.team, to_ws: orig.ws, to: orig.from } : { delivery: "queue", to_team: orig.team };
	}
	return orig.delivery === "direct" ? { delivery: "direct", to_team: orig.team, to_ws: orig.ws, to: orig.from } : { delivery: orig.delivery, to_team: orig.team };
}

// replyRoute picks the reply route: reply_to.mode when the request carries reply_to, else
// originRoute. Explicit params override it; only delivery=direct keeps agent addressing, and a
// direct route that is overridden at all must be fully explicit (to_team, to_ws and to), so a
// partial override never splices the original sender's address into another route.
function replyRoute(orig: Envelope | null, params: ReplyParams): Route {
	const rt = orig?.reply_to;
	let route: Route = {};
	if (rt?.mode) {
		route = rt.mode === "direct" ? { delivery: "direct", to_team: rt.team, to_ws: rt.ws, to: rt.agent } : { delivery: "queue", to_team: rt.team };
	} else if (orig) {
		route = originRoute(orig);
	}
	const overridden = params.delivery !== undefined || params.to_team !== undefined || params.to_ws !== undefined || params.to !== undefined;
	route = {
		delivery: params.delivery ?? route.delivery,
		to_team: params.to_team ?? route.to_team,
		to_ws: params.to_ws ?? route.to_ws,
		to: params.to ?? route.to,
	};
	if (route.delivery === "direct" && overridden && !(params.to_team && params.to_ws && params.to)) {
		throw new Error("A direct reply override needs to_team, to_ws and to together (the request's sender address is never mixed in); omit delivery, to_team, to_ws and to to answer the sender");
	}
	if (route.delivery !== "direct") route = { delivery: route.delivery, to_team: route.to_team };
	return route;
}

// assertNotSelfTarget rejects a direct reply addressed to this session: the hub would hand it
// straight back and the answer would loop until the hop budget ran out.
function assertNotSelfTarget(c: ConnState, route: Route) {
	if (route.delivery === "direct" && route.to === c.agent && route.to_ws === c.ws && (route.to_team ?? c.team) === c.team) {
		throw new Error("Refusing to reply to myself: the reply would be delivered back to this session");
	}
}

function buildReplyEnvelope(c: ConnState, orig: Envelope | null, params: ReplyParams) {
	const hop = orig ? (orig.hop ?? 0) + 1 : 0;
	assertHopBudget(hop, orig?.max_hops);
	const route = replyRoute(orig, params);
	assertNotSelfTarget(c, route);
	return {
		kind: "response" as const,
		...route,
		trace_id: params.trace_id ?? orig?.trace_id,
		corr_id: params.corr_id ?? orig?.reply_to?.corr_id ?? orig?.corr_id ?? orig?.id,
		parent_id: orig?.id,
		hop,
		max_hops: orig?.max_hops,
		summary: params.summary,
		payload: normalizePayload(params.payload),
	};
}

async function executeReply(c: ConnState, params: ReplyParams) {
	const orig = selectReplyTarget(c, params.reply_to_id);
	if (!orig && !(params.delivery && params.to_team)) {
		throw new Error("No pending Nervebus message to reply to; pass reply_to_id or explicit delivery + to_team");
	}
	if (orig?.id) c.inFlightReplyIds.add(orig.id);
	try {
		const env = buildReplyEnvelope(c, orig, params);
		const res = echoPublished(await publishEvent(c, env), env);
		if (orig) commitReplyTarget(c, orig);
		return res;
	} finally {
		if (orig?.id) c.inFlightReplyIds.delete(orig.id);
	}
}

function registerReplyTool(pi: ExtensionAPI, rt: Runtime) {
	pi.registerTool({
		name: "nervebus_reply",
		label: "Nervebus Reply",
		description: "Reply ONCE to an incoming Nervebus message (defaults to oldest pending message, or pass reply_to_id). Automatically preserves trace_id, corr_id, hop+1, and routes to reply_to when set (do not also call nervebus_send to the same target). OMIT delivery, to_team, to_ws and to: the reply then mirrors the request (direct request -> direct reply; a broadcast request is also answered direct to its sender). Pass them only to override the route on purpose, for example to forward an APPROVE to a third party: delivery=direct with to_team, to_ws and to all set (a partial direct override is rejected; replying to yourself is refused). The reply stays kind=response and keeps parent_id, hop and the no_reply guard.",
		parameters: Type.Object({
			summary: Type.String({ description: "Concise reply text" }),
			reply_to_id: Type.Optional(Type.String({ description: "Specific incoming message id=... to reply to" })),
			delivery: Type.Optional(Type.Union([Type.Literal("queue"), Type.Literal("broadcast"), Type.Literal("direct")], {
				description: "OMIT to mirror the request (reply_to.mode when set, else the request's delivery: direct -> direct, broadcast -> direct to the sender). Pass only to override the route on purpose; direct needs to_team, to_ws and to together.",
			})),
			to_team: Type.Optional(Type.String({ description: "Override target team. With delivery=direct it is the direct qualifier and must come with to_ws and to; OMIT to answer the sender." })),
			to_ws: Type.Optional(Type.String({ description: "Override target workspace (delivery=direct, with to_team and to)" })),
			to: Type.Optional(Type.String({ description: "Override target agent (delivery=direct, with to_team and to_ws)" })),
			payload: Type.Optional(Type.Unknown({ description: "Optional JSON payload: pass a JSON object (or other JSON value), NOT a JSON-encoded string. A string that parses to a plain object is auto-parsed before publish. Bridge enforces the 64 KiB envelope limit." })),
			trace_id: Type.Optional(Type.String({ description: "Override the thread trace_id. OMIT to keep the request's trace_id (the normal case)." })),
			corr_id: Type.Optional(Type.String({ description: "Override the correlation id that pairs this response with its request. OMIT to keep the request's corr_id (reply_to.corr_id when set)." })),
		}),
		async execute(_id, params) {
			const res = await executeReply(requireConn(rt), params);
			return { content: [{ type: "text", text: JSON.stringify(res) }], details: res };
		},
	});
}

function registerStateTool(pi: ExtensionAPI, rt: Runtime) {
	pi.registerTool({
		name: "nervebus_state",
		label: "Nervebus State",
		description: "Report this interactive Pi agent's state to the Nervebus Board.",
		parameters: Type.Object({
			state: Type.Union([
				Type.Literal("idle"),
				Type.Literal("working"),
				Type.Literal("blocked"),
				Type.Literal("done"),
				Type.Literal("error"),
				Type.Literal("offline"),
			]),
			summary: Type.Optional(Type.String()),
			trace_id: Type.Optional(Type.String()),
		}),
		async execute(_id, params) {
			const c = requireConn(rt);
			const res = await publishEvent(c, {
				kind: "event",
				state: params.state,
				summary: params.summary ?? "",
				trace_id: params.trace_id,
			});
			return { content: [{ type: "text", text: JSON.stringify(res) }], details: res };
		},
	});
}

// registerSelfStatusTool exposes a read-only self-status: the agent's own identity and connection
// health, so it never has to read auth.json or env files to learn who it is. It returns only
// non-secret fields (never a token, env value, or file path).
function registerSelfStatusTool(pi: ExtensionAPI, rt: Runtime) {
	pi.registerTool({
		name: "nervebus_status",
		label: "Nervebus Status",
		description: "Read-only self-status: this session's Nervebus identity (team/ws/agent), bridge URL, connection health and busy flag. Use it to confirm you are joined and who you are; it never returns tokens, env values or file paths.",
		parameters: Type.Object({}),
		async execute() {
			const c = rt.conn;
			const status = c
				? {
						connected: true,
						team: c.team,
						ws: c.ws,
						agent: c.agent,
						url: c.url,
						healthy: c.healthy,
						busy: c.busy,
						last_error: c.lastError || undefined,
					}
				: { connected: false };
			return { content: [{ type: "text", text: JSON.stringify(status) }], details: status };
		},
	});
}

export default function nervebusExtension(pi: ExtensionAPI) {
	const rt: Runtime = { conn: null, gen: 0 };
	pi.on("session_start", async (_ev, ctx) => {
		if (process.env.MSGBUS_TEAM || (process.env.MSGBUS_AGENT && process.env.MSGBUS_WS)) {
			cancelAutoJoin(rt);
			await attemptStartupJoin(pi, rt, ctx);
		}
	});
	pi.on("agent_start", (_ev, ctx) => {
		if (!rt.conn) return;
		clearBusySelfHeal(rt.conn);
		rt.conn.lastCtx = ctx;
		rt.conn.busy = true;
		emitState(rt.conn, "working", "pi turn active");
	});
	pi.on("agent_end", () => {
		if (!rt.conn) return;
		clearBusySelfHeal(rt.conn);
		rt.conn.busy = false;
		emitState(rt.conn, "idle", "pi turn idle");
	});
	pi.on("session_shutdown", async () => {
		await leaveSession(rt);
	});
	registerNervebusCommand(pi, rt);
	registerSendTool(pi, rt);
	registerReplyTool(pi, rt);
	registerStateTool(pi, rt);
	registerSelfStatusTool(pi, rt);
}
