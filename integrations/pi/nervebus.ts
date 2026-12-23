/**
 * Nervebus interactive extension for Pi (v1.11+).
 *
 * Lets multiple interactive Pi TUI windows (and non-Pi agents using `nervebus`
 * CLI / `nervebus run`) collaborate over Nervebus with zero copy-paste:
 *   - Background long-polling (`GET /api/inbox?wait=25s`, zero LLM tokens while idle)
 *   - Native idle wakeup via `pi.sendMessage(..., { triggerTurn: true })`
 *   - Queues gracefully as `followUp` when Pi is mid-turn
 *   - Automatic presence: idle on join, working/idle heartbeats (60s), offline on leave/shutdown
 *   - Built-in loop guard (`hop >= max_hops` -> audit event + human notice, no turn triggered)
 *   - Tools: `nervebus_send`, `nervebus_reply`, `nervebus_state`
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
 *   MSGBUS_TEAM, MSGBUS_WS, MSGBUS_AGENT, MSGBUS_CONSUMER
 */

import { randomBytes } from "node:crypto";
import { hostname } from "node:os";
import type { ExtensionAPI, ExtensionContext } from "@earendil-works/pi-coding-agent";
import { Type } from "typebox";

const DEFAULT_URL = "http://127.0.0.1:8081";
const POLL_WAIT_SECS = 25;
const PROBE_TIMEOUT_MS = 3_000;
const PUBLISH_TIMEOUT_MS = 10_000;
const PUBLISH_MAX_RETRIES = 2;
const SEEN_ID_LIMIT = 2_048;
const PENDING_REPLY_LIMIT = 64;
const HEARTBEAT_MS = 60_000;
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
	draft_id?: string;
	team?: string;
	to_team?: string;
	ws: string;
	to_ws?: string;
	from: string;
	to?: string;
	kind: "request" | "response" | "event" | "artifact";
	event_type?: "join" | "rejoin" | "heartbeat" | "leave";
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
}

interface InboxItem {
	seq: number;
	subject: string;
	num_delivered?: number;
	ack_token?: string;
	envelope: Envelope;
}

interface ConnState {
	url: string;
	token: string;
	team: string;
	ws: string;
	agent: string;
	consumer: string;
	abort: AbortController;
	heartbeat: ReturnType<typeof setInterval>;
	busy: boolean;
	healthy: boolean;
	lastError: string;
	lastIncoming: Envelope | null;
	pendingReplies: Envelope[];
	seenIds: Set<string>;
	seenOrder: string[];
	repliedIds: Set<string>;
	repliedOrder: string[];
	inFlightReplyIds: Set<string>;
	lastCtx: ExtensionContext | null;
}

interface JoinOptions {
	team?: string;
	agent?: string;
	ws?: string;
	url?: string;
}

class HttpError extends Error {
	readonly status: number;
	constructor(status: number, body: string) {
		super(`HTTP ${status}${body ? `: ${body}` : ""}`);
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

async function fetchJson<T>(url: string, init: RequestInit): Promise<T> {
	const res = await fetch(url, init);
	const text = await res.text();
	if (!res.ok) {
		throw new HttpError(res.status, text.slice(0, 200).replace(/\s+/g, " ").trim());
	}
	try {
		return JSON.parse(text) as T;
	} catch {
		throw new Error(`Expected JSON from ${url}, got: ${text.slice(0, 120).replace(/\s+/g, " ").trim()}`);
	}
}

function formatIncoming(env: Envelope): string {
	const src = [env.team, env.ws, env.from].filter(Boolean).join("/");
	const meta = [
		env.id ? `id=${env.id}` : "",
		`kind=${env.kind}`,
		env.trace_id ? `trace=${env.trace_id}` : "",
		env.corr_id ? `corr=${env.corr_id}` : "",
		env.hop !== undefined ? `hop=${env.hop}/${env.max_hops ?? DEFAULT_MAX_HOPS}` : "",
		env.reply_to?.team ? `reply_to=${env.reply_to.team}` : "",
	]
		.filter(Boolean)
		.join(" ");
	const lines = [`[Nervebus] ${src} (${meta})`, env.summary || "(no summary)"];
	if (env.refs?.length) {
		lines.push(`refs: ${env.refs.map((r) => r.uri).join(", ")}`);
	}
	if (env.payload !== undefined) {
		lines.push(`payload: ${JSON.stringify(env.payload)}`);
	}
	lines.push("Reply ONCE via nervebus_reply (auto-routes reply_to; pass reply_to_id if queued). If delegating, let final agent reply.");
	lines.push("Format: `STATUS: <TOKEN> - <headline>` (review:APPROVE|REQUEST_CHANGES test:PASS|FAIL task:DONE|BLOCKED info:INFO); <=12 lines; short bullets ok; no JSON/fences/logs; omit empty sections.");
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
		if (env.event_type !== "leave" && c.abort.signal.aborted) {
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
				const retrySignal = env.event_type === "leave" ? AbortSignal.timeout(1_000) : c.abort.signal;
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
		publishEvent(c, {
			kind: "event",
			event_type: "rejoin",
			state: c.busy ? "working" : "idle",
			summary: "pi interactive session reconnected",
		}).catch(() => {});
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
	publishEvent(c, { kind: "event", state, summary, ...extra }).then(
		() => {
			if (c.abort.signal.aborted) return;
			markConnHealthy(c);
		},
		(err) => {
			if (c.abort.signal.aborted) return;
			markConnError(c, err);
		},
	);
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
	return rememberBoundedId(c.seenIds, c.seenOrder, id);
}

function recordRepliedId(c: ConnState, id: string | undefined) {
	rememberBoundedId(c.repliedIds, c.repliedOrder, id);
}

function enqueueIncoming(c: ConnState, env: Envelope) {
	c.lastIncoming = env;
	c.pendingReplies.push(env);
	while (c.pendingReplies.length > PENDING_REPLY_LIMIT) {
		c.pendingReplies.shift();
	}
}

function selectReplyTarget(c: ConnState, replyToId?: string): Envelope | null {
	if (replyToId) {
		if (c.inFlightReplyIds.has(replyToId)) {
			throw new Error(`Reply already in progress for Nervebus message ${replyToId}`);
		}
		if (c.repliedIds.has(replyToId)) {
			throw new Error(`Already replied to Nervebus message ${replyToId}`);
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
	const idx = c.pendingReplies.findIndex((e) => e === original || (!!original.id && e.id === original.id));
	if (idx >= 0) c.pendingReplies.splice(idx, 1);
	if (c.lastIncoming === original || (!!original.id && c.lastIncoming?.id === original.id)) {
		c.lastIncoming = c.pendingReplies.length > 0 ? c.pendingReplies[c.pendingReplies.length - 1] : null;
	}
}

async function ackMessage(c: ConnState, token: string | undefined, action: "ack" | "nak") {
	if (!token) return;
	try {
		await fetchJson(`${c.url}/api/inbox/ack`, {
			method: "POST",
			headers: authHeaders(c.token, true),
			body: JSON.stringify({ ack_token: token, action }),
			signal: AbortSignal.timeout(5_000),
		});
	} catch (err) {
		if (!c.abort.signal.aborted) {
			c.lastCtx?.ui?.notify?.(`Nervebus ${action} failed: ${errMessage(err)}`, "warning");
		}
	}
}

async function handleIncomingMessage(pi: ExtensionAPI, c: ConnState, item: InboxItem) {
	const env = item.envelope;
	if (recordSeenId(c, env.id)) {
		// Already delivered to this session (e.g. previous ack failed); ack without re-triggering LLM turn.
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
		await ackMessage(c, item.ack_token, "ack");
		c.lastCtx?.ui?.notify?.(`Nervebus hop limit (${env.hop}/${maxHops}) dropped ${env.id}`, "warning");
		return;
	}

	enqueueIncoming(c, env);
	pi.sendMessage(
		{ customType: "nervebus", content: formatIncoming(env), display: true, details: env },
		c.busy ? { triggerTurn: true, deliverAs: "followUp" } : { triggerTurn: true },
	);
	// Best-effort at-most-once turn ack after enqueueing into Pi; seenIds guards against redelivery if ack fails.
	await ackMessage(c, item.ack_token, "ack");
}

async function handlePollError(rt: Runtime, c: ConnState, err: unknown, backoff: number): Promise<number | null> {
	const signal = c.abort.signal;
	if (signal.aborted) return null;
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

async function probeReconnect(c: ConnState, signal: AbortSignal): Promise<void> {
	const health = await fetchJson<{ ok?: boolean }>(`${c.url}/healthz`, {
		signal: AbortSignal.any([signal, AbortSignal.timeout(PROBE_TIMEOUT_MS)]),
	});
	if (health?.ok !== true) {
		throw new Error("/healthz did not return ok=true");
	}
	markConnHealthy(c);
}

async function runPollLoop(pi: ExtensionAPI, rt: Runtime, c: ConnState, query: string) {
	let backoff = 1000;
	const signal = c.abort.signal;
	const reqTimeoutMs = (POLL_WAIT_SECS + 15) * 1000;
	while (!signal.aborted) {
		try {
			if (!c.healthy) {
				await probeReconnect(c, signal);
				backoff = 1000;
			}
			const url = `${c.url}/api/inbox?${query}&max=5&wait=${POLL_WAIT_SECS}s&auto_ack=false`;
			const reqSignal = AbortSignal.any([signal, AbortSignal.timeout(reqTimeoutMs)]);
			const res = await fetchJson<{ messages: InboxItem[] }>(url, {
				method: "GET",
				headers: authHeaders(c.token),
				signal: reqSignal,
			});
			markConnHealthy(c);
			backoff = 1000;
			for (const item of res.messages ?? []) {
				if (signal.aborted) return;
				await handleIncomingMessage(pi, c, item);
			}
		} catch (err) {
			const next = await handlePollError(rt, c, err, backoff);
			if (next === null) return;
			backoff = next;
		}
	}
}

async function leaveSession(rt: Runtime, ctx?: ExtensionContext) {
	if (!rt.conn) return;
	const old = rt.conn;
	rt.conn = null;
	old.abort.abort();
	clearInterval(old.heartbeat);
	try {
		await publishEvent(old, { kind: "event", event_type: "leave", state: "offline", summary: "pi session left" });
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
}

async function probeConnection(url: string, token: string): Promise<WhoAmI> {
	let health: { ok?: boolean };
	try {
		health = await fetchJson<{ ok?: boolean }>(`${url}/healthz`, {
			signal: AbortSignal.timeout(PROBE_TIMEOUT_MS),
		});
	} catch (err) {
		if (err instanceof HttpError) {
			throw new Error(`Nervebus health check failed at ${url} (${err.message}). Check URL or bus-bridge status.`);
		}
		throw new Error(`Cannot reach Nervebus at ${url}: ${errMessage(err)}`);
	}
	if (health?.ok !== true) {
		throw new Error(`Endpoint ${url} is not a healthy Nervebus bus-bridge (/healthz did not return ok=true).`);
	}
	try {
		return await fetchJson<WhoAmI>(`${url}/api/whoami`, {
			headers: authHeaders(token),
			signal: AbortSignal.timeout(PROBE_TIMEOUT_MS),
		});
	} catch (err) {
		if (err instanceof HttpError && (err.status === 401 || err.status === 403)) {
			throw new Error(`Authentication failed at ${url} (${err.message}). Set MSGBUS_TOKEN and retry.`);
		}
		throw new Error(`Identity check (/api/whoami) failed at ${url}: ${errMessage(err)}`);
	}
}

async function joinSession(pi: ExtensionAPI, rt: Runtime, ctx: ExtensionContext, opts: JoinOptions = {}) {
	let url: string;
	let who: WhoAmI;
	const token = process.env.MSGBUS_TOKEN || "";
	try {
		url = normalizeUrl(opts.url || process.env.MSGBUS_URL || DEFAULT_URL);
		who = await probeConnection(url, token);
	} catch (err) {
		ctx.ui?.notify?.(`Nervebus join failed: ${errMessage(err)}`, "error");
		return;
	}

	await leaveSession(rt);
	const team = sanitizeToken(opts.team || process.env.MSGBUS_TEAM || who.team || "", "pi-team");
	const ws = sanitizeToken(opts.ws || process.env.MSGBUS_WS || who.default_ws || team, team);
	const agent = sanitizeToken(opts.agent || process.env.MSGBUS_AGENT || who.name || `pi-${hostname()}`, "pi_agent");
	const consumer = sanitizeToken(process.env.MSGBUS_CONSUMER || `pi-${agent}`, `pi-${agent}`);

	const state: ConnState = {
		url,
		token,
		team,
		ws,
		agent,
		consumer,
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
		inFlightReplyIds: new Set(),
		lastCtx: ctx,
		heartbeat: setInterval(() => {
			if (rt.conn !== state) return;
			const kind = state.busy ? "working" : "idle";
			emitState(state, kind, `runner ${kind} heartbeat`, { event_type: "heartbeat" });
		}, HEARTBEAT_MS),
	};
	rt.conn = state;
	emitState(state, "idle", "pi interactive session online", { event_type: "join" });
	void runPollLoop(pi, rt, state, `team=${encodeURIComponent(team)}&consumer=${encodeURIComponent(consumer)}`);
	void runPollLoop(pi, rt, state, `ws=${encodeURIComponent(ws)}&agent=${encodeURIComponent(agent)}`);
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
	if (!rt.conn) throw new Error("Not joined to Nervebus; run /nervebus join <team> [agent] [--url <url>]");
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
					ctx.ui.notify("Not connected. Run /nervebus join <team> [agent] [--url <url>]", "warning");
					return;
				}
				try {
					const res = await publishEvent(rt.conn, {
						kind: "request",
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

function registerSendTool(pi: ExtensionAPI, rt: Runtime) {
	pi.registerTool({
		name: "nervebus_send",
		label: "Nervebus Send",
		description: "Send a request or artifact to another Nervebus team or agent.",
		parameters: Type.Object({
			summary: Type.String({ description: "Concise message summary or task instructions" }),
			to_team: Type.Optional(Type.String({ description: "Target team for cross-team inbox delivery" })),
			to: Type.Optional(Type.String({ description: "Target agent for intra-team P2P" })),
			to_ws: Type.Optional(Type.String({ description: "Optional target workspace hint" })),
			kind: Type.Optional(Type.Union([Type.Literal("request"), Type.Literal("artifact")])),
			artifact_type: Type.Optional(Type.String({ description: "Sub-topic for kind=artifact" })),
			review: Type.Optional(Type.Boolean({ description: "Set true to send cross-team artifact to L2 Review Gate" })),
			ref: Type.Optional(Type.String({ description: "External artifact URI (for payloads >64 KiB)" })),
			payload: Type.Optional(Type.Unknown({ description: "Optional structured JSON payload (inline; omitted when unset). Bridge enforces the 64 KiB envelope limit." })),
			trace_id: Type.Optional(Type.String()),
			corr_id: Type.Optional(Type.String()),
			reply_to_team: Type.Optional(Type.String({ description: "Origin team for multi-hop direct reply" })),
			reply_to_corr: Type.Optional(Type.String({ description: "Origin corr_id for multi-hop direct reply" })),
			max_hops: Type.Optional(Type.Number({ description: "Max relay hops (default 8)" })),
		}),
		async execute(_id, params) {
			const c = requireConn(rt);
			const kind = params.kind ?? (params.artifact_type || params.review || params.ref ? "artifact" : "request");
			const replyTo = params.reply_to_team
				? { team: params.reply_to_team, corr_id: params.reply_to_corr }
				: undefined;
			const res = await publishEvent(c, {
				kind,
				to_team: params.to_team,
				to: params.to,
				to_ws: params.to_ws,
				artifact_type: params.artifact_type,
				state: params.review ? "pending_review" : undefined,
				refs: params.ref ? [{ uri: params.ref }] : undefined,
				payload: params.payload,
				trace_id: params.trace_id,
				corr_id: params.corr_id,
				reply_to: replyTo,
				max_hops: params.max_hops ?? DEFAULT_MAX_HOPS,
				summary: params.summary,
			});
			return { content: [{ type: "text", text: JSON.stringify(res) }], details: res };
		},
	});
}

interface ReplyParams {
	summary: string;
	reply_to_id?: string;
	to_team?: string;
	to?: string;
	payload?: unknown;
	trace_id?: string;
	corr_id?: string;
}

function buildReplyEnvelope(c: ConnState, orig: Envelope | null, params: ReplyParams) {
	const replyTo = orig?.reply_to;
	const replyTeam = replyTo?.team || orig?.team;
	const toTeam = params.to_team ?? (replyTeam && replyTeam !== c.team ? replyTeam : undefined);
	const to = params.to ?? (toTeam ? undefined : replyTo?.agent || orig?.from);
	return {
		kind: "response" as const,
		to_team: toTeam,
		to,
		to_ws: replyTo?.ws || orig?.ws,
		trace_id: params.trace_id ?? orig?.trace_id,
		corr_id: params.corr_id ?? replyTo?.corr_id ?? orig?.corr_id ?? orig?.id,
		hop: orig ? (orig.hop ?? 0) + 1 : 0,
		max_hops: orig?.max_hops,
		summary: params.summary,
		payload: params.payload,
	};
}

async function executeReply(c: ConnState, params: ReplyParams) {
	const orig = selectReplyTarget(c, params.reply_to_id);
	if (!orig && !params.to_team && !params.to) {
		throw new Error("No pending Nervebus message to reply to; pass reply_to_id or explicit to_team/to");
	}
	if (orig?.id) c.inFlightReplyIds.add(orig.id);
	try {
		const res = await publishEvent(c, buildReplyEnvelope(c, orig, params));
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
		description: "Reply ONCE to an incoming Nervebus message (defaults to oldest pending message, or pass reply_to_id). Automatically preserves trace_id, corr_id, hop+1, and routes to reply_to when set (do not also call nervebus_send to the same target).",
		parameters: Type.Object({
			summary: Type.String({ description: "Concise reply text" }),
			reply_to_id: Type.Optional(Type.String({ description: "Specific incoming message id=... to reply to" })),
			to_team: Type.Optional(Type.String({ description: "Override target team" })),
			to: Type.Optional(Type.String({ description: "Override target agent" })),
			payload: Type.Optional(Type.Unknown({ description: "Optional structured JSON payload (inline; omitted when unset). Bridge enforces the 64 KiB envelope limit." })),
			trace_id: Type.Optional(Type.String()),
			corr_id: Type.Optional(Type.String()),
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
				event_type: params.state === "offline" ? "leave" : undefined,
				state: params.state,
				summary: params.summary ?? "",
				trace_id: params.trace_id,
			});
			return { content: [{ type: "text", text: JSON.stringify(res) }], details: res };
		},
	});
}

export default function nervebusExtension(pi: ExtensionAPI) {
	const rt: Runtime = { conn: null };
	pi.on("session_start", async (_ev, ctx) => {
		if (process.env.MSGBUS_TEAM || (process.env.MSGBUS_AGENT && process.env.MSGBUS_WS)) {
			await joinSession(pi, rt, ctx);
		}
	});
	pi.on("agent_start", (_ev, ctx) => {
		if (!rt.conn) return;
		rt.conn.lastCtx = ctx;
		rt.conn.busy = true;
		emitState(rt.conn, "working", "pi turn active");
	});
	pi.on("agent_end", () => {
		if (!rt.conn) return;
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
}
