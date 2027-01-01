// Automated regression test suite for integrations/pi/nervebus.ts.
// Runs against real loopback HTTP servers using Pi's bundled jiti loader.
// Run: node integrations/pi/nervebus.test.mjs (or `make test-pi`).

import assert from "node:assert/strict";
import { mkdtempSync, readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import http from "node:http";
import { homedir, tmpdir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

const dedupDir = mkdtempSync(join(tmpdir(), "nervebus-pi-dedup-"));
process.env.MSGBUS_DEDUP_DIR = dedupDir;
process.once("exit", () => {
	try {
		rmSync(dedupDir, { recursive: true, force: true });
	} catch {
		// Best-effort test cleanup.
	}
});

function findPiNodeModules() {
	if (process.env.PI_NODE_MODULES) return process.env.PI_NODE_MODULES;
	const releasesDir = join(homedir(), ".pi", "agent", "install", "releases");
	try {
		const versions = readdirSync(releasesDir).sort().reverse();
		if (versions.length > 0) return join(releasesDir, versions[0], "node_modules");
	} catch {
		// Fall through to skip.
	}
	return null;
}

const piNM = findPiNodeModules();
if (!piNM) {
	if (process.env.PI_REQUIRED === "1") {
		throw new Error("Pi node_modules not found; set PI_NODE_MODULES");
	}
	console.log("SKIP: Pi installation not found (set PI_NODE_MODULES to run)");
	process.exit(0);
}

const jitiEntry = pathToFileURL(join(piNM, "jiti", "lib", "jiti.mjs")).href;
const typeboxEntry = join(piNM, "typebox", "build", "index.mjs");
const { createJiti } = await import(jitiEntry);
const jiti = createJiti(import.meta.url, { alias: { typebox: typeboxEntry } });
const extURL = new URL("./nervebus.ts", import.meta.url).pathname;
const { default: ext } = await jiti.import(extURL);

function makeMockPi(sent = []) {
	const handlers = new Map();
	const commands = new Map();
	const tools = new Map();
	const registerEvent = (ev, fn) => handlers.set(ev, fn);
	return {
		handlers,
		commands,
		tools,
		on: registerEvent,
		registerCommand: (name, def) => commands.set(name, def),
		registerTool: (def) => tools.set(def.name, def),
		sendMessage: (msg, opts) => sent.push({ msg, opts }),
	};
}

function makeCtx(notes) {
	return { ui: { notify: (msg, level) => notes.push({ msg, level }) } };
}

function serveRaw(handler) {
	return new Promise((resolve) => {
		const s = http.createServer(handler);
		s.listen(0, "127.0.0.1", () => resolve({ server: s, url: `http://127.0.0.1:${s.address().port}` }));
	});
}

// pumpInboxToStream polls the mock's inbox replies (team and direct queries) and writes each
// message to the hub stream as an ndjson frame until the stream closes. A fetch that fails
// because the mock is shutting down ends this round; the next round retries.
async function pumpInboxToStream(base, res, closed) {
	let seq = 0;
	while (!closed.v) {
		for (const q of ["team=team&consumer=team", "ws=w&agent=a&agent_team=team"]) {
			if (closed.v) return;
			const r = await fetch(`${base}/api/inbox?${q}&max=5&wait=1s&auto_ack=false`, { signal: AbortSignal.timeout(2000) }).catch((err) => err);
			if (r instanceof Error) break;
			const body = await r.json().catch((err) => ({ messages: [], err }));
			if (body.err) break;
			for (const m of body.messages ?? []) {
				seq += 1;
				res.write(JSON.stringify({ seq: m.seq ?? seq, kind: "q", id: m.ack_token, num_delivered: m.num_delivered ?? 1, env: m.envelope }) + "\n");
			}
		}
		await new Promise((r) => setTimeout(r, 20));
	}
}

// relayHubAcks replays a /hub/ack batch to the mock as one POST /api/inbox/ack per id.
async function relayHubAcks(base, req, res) {
	const ids = await new Promise((resolve) => readJSONBody(req, resolve));
	for (const id of ids) {
		const r = await fetch(`${base}/api/inbox/ack`, {
			method: "POST",
			headers: { "Content-Type": "application/json" },
			body: JSON.stringify({ ack_token: id, action: "ack" }),
		}).catch((err) => err);
		// The mock is shutting down: report the batch as failed so the extension keeps it.
		if (r instanceof Error) return writeJSON(res, 502, { error: r.message });
	}
	writeJSON(res, 200, ids);
}

// openHubStream answers /hub/agent with an ndjson stream fed from the mock inbox.
function openHubStream(base, res) {
	res.writeHead(200, { "Content-Type": "application/x-ndjson" });
	res.flushHeaders?.();
	const closed = { v: false };
	res.on("close", () => {
		closed.v = true;
	});
	void pumpInboxToStream(base, res, closed);
}

// advertiseHub adds the hub_v2 capability to the mock's JSON whoami reply.
function advertiseHub(res) {
	const end = res.end.bind(res);
	res.end = (chunk, ...rest) => {
		const j = typeof chunk === "string" && chunk.startsWith("{") ? JSON.parse(chunk) : null;
		if (j && !j.error) return end(JSON.stringify({ ...j, capabilities: ["hub_v2"] }), ...rest);
		return end(chunk, ...rest);
	};
}

// serve wraps a request/response style mock bridge so the hub-only extension can talk to it:
// whoami gains hub_v2, /hub/join and /hub/leave succeed, /hub/ack is replayed to the mock as
// POST /api/inbox/ack, and /hub/agent streams the mock's inbox replies as frames. Mocks keep
// serving their message batches in the inbox shape; the extension never calls /api/inbox.
async function serve(handler) {
	let base = "";
	const routes = {
		"/hub/join": (_req, res) => writeJSON(res, 202, { joined: true }),
		"/hub/leave": (_req, res) => writeJSON(res, 200, { left: true }),
		"/hub/ack": (req, res) => relayHubAcks(base, req, res),
		"/hub/agent": (_req, res) => openHubStream(base, res),
	};
	const r = await serveRaw((req, res) => {
		const path = new URL(req.url, "http://127.0.0.1").pathname;
		if (routes[path]) return routes[path](req, res);
		if (path === "/api/whoami") advertiseHub(res);
		return handler(req, res);
	});
	base = r.url;
	return r;
}

// pollUntil resolves true as soon as predicate holds and false when timeoutMs runs out.
async function pollUntil(predicate, timeoutMs) {
	const giveUpAt = Date.now() + timeoutMs;
	for (let held = predicate(); !held; held = predicate()) {
		if (Date.now() >= giveUpAt) return false;
		await new Promise((resolve) => setTimeout(resolve, 20));
	}
	return true;
}

async function waitFor(predicate, timeoutMs = 5000) {
	if (!(await pollUntil(predicate, timeoutMs))) assert.fail("timed out waiting for condition");
}

// LOADED_WAIT_MS bounds waits for work that crosses several loopback HTTP round trips; a
// satisfied wait returns at once, so the generous bound costs nothing on a quiet machine.
const LOADED_WAIT_MS = 20_000;

function hubFrame(id, summary = "hub message") {
	return {
		seq: 1,
		kind: "q",
		id,
		sent: new Date().toISOString(),
		replay: false,
		reassigned: false,
		num_delivered: 1,
		env: { id, team: "team-x", ws: "wx", from: "px", kind: "request", corr_id: "c-hub", summary },
	};
}

async function serveHubFixture() {
	const streams = [];
	const hubAckBatches = [];
	const events = [];
	const state = {
		hubJoinCalls: 0,
		hubLeaveCalls: 0,
		legacyInboxHits: 0,
		legacyAckHits: 0,
		get streamCount() {
			return streams.length;
		},
		get hubAckBatches() {
			return hubAckBatches;
		},
		get events() {
			return events;
		},
		write(frames) {
			this.writeRaw(frames.map((frame) => JSON.stringify(frame) + "\n").join(""));
		},
		writeRaw(text) {
			const stream = streams[streams.length - 1];
			if (!stream) throw new Error("no open hub stream");
			stream.write(text);
		},
		endStream(index) {
			streams[index]?.end();
		},
	};
	const { server, url } = await serveRaw(async (req, res) => {
		const path = new URL(req.url, "http://127.0.0.1").pathname;
		if (path === "/healthz") return writeJSON(res, 200, { ok: true });
		if (path === "/api/whoami") {
			return writeJSON(res, 200, {
				team: "team-h",
				default_ws: "ws-h",
				name: "pi_h",
				protocol_version: 1,
				capabilities: ["hub_v2"],
			});
		}
		if (path === "/hub/join" && req.method === "POST") {
			state.hubJoinCalls += 1;
			return writeJSON(res, 202, { joined: true });
		}
		if (path === "/hub/agent") {
			res.writeHead(200, { "Content-Type": "application/x-ndjson", "Cache-Control": "no-store" });
			res.flushHeaders?.();
			streams.push(res);
			return;
		}
		if (path === "/hub/ack" && req.method === "POST") {
			const ids = await new Promise((resolve) => readJSONBody(req, resolve));
			hubAckBatches.push(ids);
			return writeJSON(res, 200, ids);
		}
		if (path === "/hub/leave" && req.method === "POST") {
			state.hubLeaveCalls += 1;
			return writeJSON(res, 200, { left: true });
		}
		if (path === "/api/events" && req.method === "POST") {
			const event = await new Promise((resolve) => readJSONBody(req, resolve));
			events.push(event);
			return writeJSON(res, 202, { id: event.id, subject: "s", seq: events.length });
		}
		if (path === "/api/inbox") {
			state.legacyInboxHits += 1;
			return writeJSON(res, 200, { messages: [] });
		}
		if (path === "/api/inbox/ack") {
			state.legacyAckHits += 1;
			return writeJSON(res, 200, { ok: true });
		}
		res.writeHead(404);
		res.end("{}");
	});
	return {
		url,
		state,
		close: async () => {
			for (const stream of streams) stream.end();
			server.closeAllConnections?.();
			await new Promise((resolve) => server.close(resolve));
		},
	};
}

async function testHubDedupTail() {
	const fixture = await serveHubFixture();
	const dir = mkdtempSync(join(tmpdir(), "nervebus-dedup-tail-"));
	const file = join(dir, "dedup.jsonl");
	const savedFile = process.env.MSGBUS_DEDUP_FILE;
	writeFileSync(file, '{"id":"evt_tail_old"}\n{"id":"evt_tail_partial"');
	process.env.MSGBUS_DEDUP_FILE = file;
	try {
		const sent1 = [];
		const pi1 = makeMockPi(sent1);
		ext(pi1);
		await pi1.commands.get("nervebus").handler(`join team-h pi_h ws-h --url ${fixture.url}`, makeCtx([]));
		await waitFor(() => fixture.state.streamCount >= 1);
		fixture.state.write([hubFrame("evt_tail_new")]);
		await waitFor(() => sent1.length >= 1);
		await waitFor(() => fixture.state.hubAckBatches.flat().includes("evt_tail_new"));
		await pi1.commands.get("nervebus").handler("leave", makeCtx([]));
		await waitFor(() => fixture.state.hubLeaveCalls >= 1);

		const sent2 = [];
		const pi2 = makeMockPi(sent2);
		ext(pi2);
		await pi2.commands.get("nervebus").handler(`join team-h pi_h ws-h --url ${fixture.url}`, makeCtx([]));
		await waitFor(() => fixture.state.streamCount >= 2);
		fixture.state.write([hubFrame("evt_tail_new")]);
		await waitFor(() => fixture.state.hubAckBatches.flat().filter((id) => id === "evt_tail_new").length >= 2);
		assert.equal(sent2.filter((m) => m.msg.content.includes("evt_tail_new")).length, 0, "post-tail batch must survive reload");
		await pi2.commands.get("nervebus").handler("leave", makeCtx([]));
	} finally {
		if (savedFile === undefined) delete process.env.MSGBUS_DEDUP_FILE;
		else process.env.MSGBUS_DEDUP_FILE = savedFile;
		rmSync(dir, { recursive: true, force: true });
		await fixture.close();
	}
	console.log("  ok  hub v2 partial-tail dedup reload");
}

async function testHubV2Stream() {
	const fixture = await serveHubFixture();
	const sent = [];
	const notes = [];
	const pi = makeMockPi(sent);
	ext(pi);
	try {
		await pi.commands.get("nervebus").handler(`join team-h pi_h ws-h --url ${fixture.url}`, makeCtx(notes));
		await waitFor(() => fixture.state.streamCount >= 1);
		assert.equal(fixture.state.hubJoinCalls, 1, "initial connect must join exactly once");
		fixture.state.write([hubFrame("evt_hub_1"), hubFrame("evt_hub_2")]);
		await waitFor(() => sent.length >= 2);
		await waitFor(() => fixture.state.hubAckBatches.some((batch) => batch.length >= 2));
		// The hub loop reconnects after a fixed 1000ms backoff; fire that one timer at once.
		const origSetTimeout = globalThis.setTimeout;
		globalThis.setTimeout = (fn, ms, ...args) => origSetTimeout(fn, ms === 1000 ? 0 : ms, ...args);
		try {
			fixture.state.endStream(0);
			await waitFor(() => fixture.state.streamCount >= 2, 8000);
		} finally {
			globalThis.setTimeout = origSetTimeout;
		}
		assert.equal(fixture.state.hubJoinCalls, 2, "reconnect must re-join exactly once");
		fixture.state.write([hubFrame("evt_hub_3")]);
		await waitFor(() => sent.length >= 3);
		await waitFor(() => fixture.state.hubAckBatches.flat().includes("evt_hub_3"));
		assert.equal(fixture.state.legacyInboxHits, 0, "hub mode must not poll /api/inbox");
		assert.equal(fixture.state.legacyAckHits, 0, "hub mode must not ack /api/inbox");
		assert.ok(fixture.state.hubJoinCalls >= 2, "reconnect must re-join the hub");
		assert.equal(
			fixture.state.events.filter((e) => ["join", "rejoin", "heartbeat", "leave"].includes(e.event_type)).length,
			0,
			"hub mode must not publish legacy presence join/heartbeat/leave events",
		);
		await pi.commands.get("nervebus").handler("leave", makeCtx(notes));
		await waitFor(() => fixture.state.hubLeaveCalls >= 1);
		assert.equal(fixture.state.events.filter((e) => e.event_type === "leave").length, 0);
	} finally {
		await fixture.close();
	}
	console.log("  ok  hub v2 stream, batched ack, reconnect, no polling");
}

async function testHubDedup() {
	const fixture = await serveHubFixture();
	try {
		const sent1 = [];
		const pi1 = makeMockPi(sent1);
		ext(pi1);
		await pi1.commands.get("nervebus").handler(`join team-h pi_h ws-h --url ${fixture.url}`, makeCtx([]));
		await waitFor(() => fixture.state.streamCount >= 1);
		fixture.state.write([hubFrame("evt_dur_1")]);
		await waitFor(() => sent1.length >= 1);
		await waitFor(() => fixture.state.hubAckBatches.flat().includes("evt_dur_1"));
		await pi1.commands.get("nervebus").handler("leave", makeCtx([]));
		await waitFor(() => fixture.state.hubLeaveCalls >= 1);

		const sent2 = [];
		const pi2 = makeMockPi(sent2);
		ext(pi2);
		await pi2.commands.get("nervebus").handler(`join team-h pi_h ws-h --url ${fixture.url}`, makeCtx([]));
		await waitFor(() => fixture.state.streamCount >= 2);
		fixture.state.write([hubFrame("evt_dur_1"), hubFrame("evt_dur_2")]);
		await waitFor(() => sent2.length >= 1);
		await waitFor(() => fixture.state.hubAckBatches.flat().filter((id) => id === "evt_dur_1").length >= 2);
		await waitFor(() => fixture.state.hubAckBatches.flat().includes("evt_dur_2"));
		assert.equal(sent2.filter((m) => m.msg.content.includes("evt_dur_1")).length, 0, "reloaded dedup ID must not trigger a turn");
		assert.equal(sent2.filter((m) => m.msg.content.includes("evt_dur_2")).length, 1);
		await pi2.commands.get("nervebus").handler("leave", makeCtx([]));
	} finally {
		await fixture.close();
	}
	console.log("  ok  hub v2 durable dedup reload");
}

async function testHubBlankLines() {
	const fixture = await serveHubFixture();
	const sent = [];
	const notes = [];
	const pi = makeMockPi(sent);
	ext(pi);
	try {
		await pi.commands.get("nervebus").handler(`join team-h pi_h ws-h --url ${fixture.url}`, makeCtx(notes));
		await waitFor(() => fixture.state.streamCount >= 1);
		const f1 = hubFrame("evt_blank_1");
		const f2 = hubFrame("evt_blank_2");
		fixture.state.writeRaw(`${JSON.stringify(f1)}\n\n${JSON.stringify(f2)}\n`);
		await waitFor(() => sent.length >= 2);
		await waitFor(() => fixture.state.hubAckBatches.flat().includes("evt_blank_2"));
		assert.equal(sent.length, 2, `bare newline between frames must yield exactly 2 frames, got ${sent.length}`);
		assert.match(sent[0].msg.content, /evt_blank_1/);
		assert.match(sent[1].msg.content, /evt_blank_2/);
		assert.ok(!notes.some((n) => n.level === "error"), `blank-line keepalive must not cause a parse error: ${JSON.stringify(notes)}`);
		await pi.commands.get("nervebus").handler("leave", makeCtx(notes));
		await waitFor(() => fixture.state.hubLeaveCalls >= 1);
	} finally {
		await fixture.close();
	}
	console.log("  ok  hub stream ignores bare newline between frames");
}

async function testValidationAndProbe() {
	const html404 = await serve((_req, res) => {
		res.writeHead(404, { "Content-Type": "text/html" });
		res.end("<html>Not Found</html>");
	});
	const down503 = await serve((_req, res) => {
		res.writeHead(503, { "Content-Type": "application/json" });
		res.end(JSON.stringify({ ok: false, nats: "reconnecting" }));
	});
	const auth401 = await serve((req, res) => {
		if (req.url === "/healthz") {
			res.writeHead(200);
			return res.end(JSON.stringify({ ok: true }));
		}
		res.writeHead(401);
		res.end(JSON.stringify({ error: "unauthorized" }));
	});

	try {
		const pi = makeMockPi();
		ext(pi);
		const cmd = pi.commands.get("nervebus").handler;

		const run = async (args) => {
			const notes = [];
			await cmd(args, makeCtx(notes));
			return notes;
		};

		assert.match((await run("join t1 --url"))[0].msg, /Missing value after --url/);
		assert.match((await run("join t1 --url --url=http://x"))[0].msg, /Missing value after --url/);
		assert.match((await run("join t1 --bogus"))[0].msg, /Unknown flag/);
		assert.match((await run("join t1 a w extra"))[0].msg, /Too many positional arguments/);
		assert.match((await run("join t1 --url ftp://127.0.0.1:8081"))[0].msg, /Unsupported URL scheme/);
		assert.match((await run("send team-b"))[0].msg, /Usage: \/nervebus send/);
		assert.match((await run("bogus"))[0].msg, /Usage: \/nervebus <join/);

		const n404 = await run(`join t1 --url ${html404.url}`);
		assert.equal(n404[0].level, "error");
		assert.match(n404[0].msg, /HTTP 404/);

		const n503 = await run(`join t1 --url ${down503.url}`);
		assert.equal(n503[0].level, "error");
		assert.match(n503[0].msg, /HTTP 503/);

		const n401 = await run(`join t1 --url ${auth401.url}`);
		assert.equal(n401[0].level, "error");
		assert.match(n401[0].msg, /Authentication failed.*MSGBUS_TOKEN/);

		console.log("  ok  validation & fail-fast probes");
	} finally {
		html404.server.close();
		down503.server.close();
		auth401.server.close();
	}
}

async function testQueueDedupRetry() {
	let deliveredBatch = false;
	let dupBatchSent = false;
	const published = [];
	const postIds = [];

	const good = await serve((req, res) => {
		if (req.url === "/healthz") {
			res.writeHead(200);
			return res.end(JSON.stringify({ ok: true }));
		}
		if (req.url === "/api/whoami") {
			res.writeHead(200);
			return res.end(JSON.stringify({ team: "team-a", default_ws: "ws-a", name: "pi_a", protocol_version: 99 }));
		}
		if (req.url === "/api/events") {
			let body = "";
			req.on("data", (c) => (body += c));
			req.on("end", () => {
				const parsed = JSON.parse(body);
				postIds.push(parsed.id);
				const shouldFailOnce = parsed.summary === "retry test";
				if (shouldFailOnce && postIds.filter((x) => x === parsed.id).length === 1) {
					res.writeHead(503);
					return res.end("temporary");
				}
				published.push(parsed);
				res.writeHead(200);
				res.end(JSON.stringify({ id: parsed.id, seq: published.length }));
			});
			return;
		}
		if (req.url === "/api/inbox/ack") {
			res.writeHead(200);
			return res.end(JSON.stringify({ ok: true }));
		}
		if (req.url?.startsWith("/api/inbox?team=")) {
			if (!deliveredBatch) {
				deliveredBatch = true;
				res.writeHead(200);
				return res.end(
					JSON.stringify({
						messages: [
							{ seq: 1, ack_token: "a1", envelope: { id: "evt_msg_1", team: "team-x", ws: "wx", from: "px", kind: "request", corr_id: "c1", summary: "first" } },
							{ seq: 2, ack_token: "a2", envelope: { id: "evt_msg_2", team: "team-y", ws: "wy", from: "py", kind: "request", corr_id: "c2", summary: "second" } },
						],
					}),
				);
			}
			if (!dupBatchSent) {
				dupBatchSent = true;
				res.writeHead(200);
				return res.end(
					JSON.stringify({
						messages: [
							{ seq: 1, ack_token: "a1b", envelope: { id: "evt_msg_1", team: "team-x", ws: "wx", from: "px", kind: "request", corr_id: "c1", summary: "first" } },
						],
					}),
				);
			}
		}
		const t = setTimeout(() => {
			res.writeHead(200);
			res.end(JSON.stringify({ messages: [] }));
		}, 500);
		res.on("close", () => clearTimeout(t));
	});

	try {
		const sent = [];
		const notes = [];
		const pi = makeMockPi(sent);
		ext(pi);
		const upperUrl = good.url.replace("http://", "HTTP://") + "///";
		await pi.commands.get("nervebus").handler(`join team-a pi_a --url=${upperUrl}`, makeCtx(notes));
		assert.ok(notes.some((n) => n.level === "warning" && /protocol_version mismatch/.test(n.msg)), "expected protocol mismatch warning");
		assert.ok(notes.some((n) => n.level === "info" && n.msg.includes(good.url)), `expected canonical url in ${JSON.stringify(notes)}`);

		// Failed re-join keeps existing healthy connection alive.
		const badNotes = [];
		await pi.commands.get("nervebus").handler("join t2 --url http://127.0.0.1:1", makeCtx(badNotes));
		assert.equal(badNotes[0].level, "error");
		const stNotes = [];
		await pi.commands.get("nervebus").handler("status", makeCtx(stNotes));
		assert.match(stNotes[0].msg, /team-a\/ws-a\/pi_a.*connected/);

		await waitFor(() => sent.length >= 2);
		await new Promise((r) => setTimeout(r, 100)); // a duplicate, if any, would land here
		assert.equal(sent.length, 2, `expected 2 unique wakeups, got ${sent.length}`);
		assert.match(sent[0].msg.content, /^\[Nervebus\] from \S+ -> you \(team-a\/ws-a\/pi_a\) \(id=evt_msg_1/);
		assert.match(sent[0].msg.content, /\(TOKEN: APPROVE\|REQUEST_CHANGES\|PASS\|FAIL\|DONE\|BLOCKED\|INFO\); <=12 logical lines/);
		assert.doesNotMatch(sent[0].msg.content, /review:APPROVE|task:DONE/);
		assert.match(sent[0].msg.content, /id=evt_msg_1/);
		assert.match(sent[0].msg.content, /Format: `STATUS: <TOKEN> - <headline>`/);
		assert.match(sent[1].msg.content, /id=evt_msg_2/);

		// FIFO reply routing
		await pi.tools.get("nervebus_reply").execute("call1", { summary: "reply1" });
		await pi.tools.get("nervebus_reply").execute("call2", { summary: "reply2" });
		const r1 = published.find((p) => p.summary === "reply1");
		const r2 = published.find((p) => p.summary === "reply2");
		assert.equal(r1.to_team, "team-x");
		assert.equal(r1.corr_id, "c1");
		assert.equal(r2.to_team, "team-y");
		assert.equal(r2.corr_id, "c2");

		// Client-generated evt_ ID + retry reuse
		await pi.tools.get("nervebus_send").execute("call3", { to_team: "team-z", summary: "retry test" });
		const okRetry = published.find((p) => p.summary === "retry test");
		assert.ok(okRetry?.id?.startsWith("evt_"));
		assert.equal(postIds.filter((id) => id === okRetry.id).length, 2);

		await pi.handlers.get("session_shutdown")({}, makeCtx(notes));
		console.log("  ok  canonical url, dedup, FIFO replies & retry idempotency");
	} finally {
		good.server.closeAllConnections?.();
		good.server.close();
	}
}

async function testSharedContractFixtures() {
	const envContract = JSON.parse(
		readFileSync(new URL("../../internal/bus/testdata/envelope_contract.json", import.meta.url), "utf8"),
	);
	const apiContract = JSON.parse(
		readFileSync(new URL("../../internal/api/testdata/api_contract.json", import.meta.url), "utf8"),
	);
	assert.ok(envContract.length >= 7);
	assert.equal(apiContract.sse_envelope.received_at, "2026-12-22T15:00:00.050Z");

	let served = false;
	let ackCalls = 0;
	const posted = [];
	const srv = await serveRaw((req, res) => {
		const path = new URL(req.url, "http://127.0.0.1").pathname;
		if (path === "/healthz") return writeJSON(res, 200, apiContract.health);
		if (path === "/api/whoami") return writeJSON(res, 200, { ...apiContract.whoami, capabilities: ["hub_v2"] });
		if (path === "/hub/join") return writeJSON(res, 202, { joined: true });
		if (path === "/hub/leave") return writeJSON(res, 200, { left: true });
		if (path === "/hub/ack") {
			return readJSONBody(req, (ids) => {
				ackCalls += ids.length;
				writeJSON(res, 200, ids);
			});
		}
		if (path === "/hub/agent") {
			res.writeHead(200, { "Content-Type": "application/x-ndjson" });
			res.flushHeaders?.();
			if (!served) {
				served = true;
				envContract
					.filter((e) => e.kind !== "event" && e.state !== "pending_review")
					.forEach((e, i) => {
						res.write(JSON.stringify({ seq: i + 1, kind: "q", id: `tok_${i}`, num_delivered: 1, env: e }) + "\n");
					});
			}
			return;
		}
		if (path === "/api/events" && req.method === "POST") {
			return readJSONBody(req, (body) => {
				posted.push(body);
				writeJSON(res, 202, apiContract.publish);
			});
		}
		res.writeHead(404).end();
	});

	try {
		const sent = [];
		const notes = [];
		const pi = makeMockPi(sent);
		ext(pi);
		await pi.commands.get("nervebus").handler(`join team-a pi_a --url=${srv.url}`, makeCtx(notes));
		await waitFor(() => sent.length >= 4 && ackCalls >= 1);
		assert.ok(sent.length >= 4, `expected contract envelopes woken (got ${sent.length})`);
		assert.ok(sent.some((m) => m.msg.content.includes("refs: https://intranet.local/specs/orders-v2.yaml")));
		assert.ok(ackCalls >= 1, "expected manual-ack fixture envelopes acked");
		await pi.commands.get("nervebus").handler("leave", makeCtx(notes));
		console.log("  ok  shared envelope & api contract fixtures");
	} finally {
		srv.server.closeAllConnections?.();
		srv.server.close();
	}
}

async function testReplyGuardrails() {
	const published = [];
	let guardMessagesDelivered = false;
	let rollbackFailures = 3;
	const srv = await serve((req, res) => {
		if (req.url === "/healthz") {
			return res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ ok: true }));
		}
		if (req.url === "/api/whoami") {
			return res
				.writeHead(200, { "Content-Type": "application/json" })
				.end(JSON.stringify({ team: "team-a", default_ws: "ws-a", name: "pi_a", protocol_version: 1 }));
		}
		if (req.url === "/api/inbox/ack") {
			return res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ ok: true }));
		}
		if (req.url?.startsWith("/api/inbox?team=") && !guardMessagesDelivered) {
			guardMessagesDelivered = true;
			return res.writeHead(200, { "Content-Type": "application/json" }).end(
				JSON.stringify({
					messages: [
						{ seq: 1, ack_token: "g1", envelope: { id: "evt_guard_1", team: "team-x", ws: "wx", from: "px", kind: "request", corr_id: "cg1", summary: "guard one" } },
						{ seq: 2, ack_token: "g2", envelope: { id: "evt_guard_2", team: "team-y", ws: "wy", from: "py", kind: "request", corr_id: "cg2", summary: "guard two" } },
						{ seq: 3, ack_token: "g3", envelope: { id: "evt_guard_3", team: "team-z", ws: "wz", from: "pz", kind: "request", corr_id: "cg3", summary: "guard three" } },
					],
				}),
			);
		}
		if (req.url?.startsWith("/api/inbox?")) {
			const t = setTimeout(() => {
				if (res.destroyed) return;
				res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ messages: [] }));
			}, 100);
			res.on("close", () => clearTimeout(t));
			return;
		}
		if (req.url === "/api/events" && req.method === "POST") {
			let body = "";
			req.on("data", (c) => (body += c));
			req.on("end", () => {
				const parsed = JSON.parse(body);
				if (parsed.summary === "rollback reply" && rollbackFailures > 0) {
					rollbackFailures -= 1;
					res.writeHead(503);
					res.end("temporary");
					return;
				}
				published.push(parsed);
				res.writeHead(202, { "Content-Type": "application/json" }).end(
					JSON.stringify({ id: parsed.id, subject: "agents.inbox.team-a.request", seq: published.length }),
				);
			});
			return;
		}
		res.writeHead(404).end();
	});

	try {
		const sent = [];
		const notes = [];
		const pi = makeMockPi(sent);
		ext(pi);
		await pi.commands.get("nervebus").handler(`join team-a pi_a --url=${srv.url}`, makeCtx(notes));
		await waitFor(() => sent.length >= 3);
		assert.equal(sent.length, 3, `expected 3 guard messages, got ${sent.length}`);

		const reply = pi.tools.get("nervebus_reply");
		await assert.rejects(
			() => reply.execute("call-unknown", { summary: "unknown", reply_to_id: "evt_missing" }),
			/No pending Nervebus message with id evt_missing/,
		);

		const override = { summary: "rollback reply", reply_to_id: "evt_guard_1", to_team: "team-z", corr_id: "corr-override" };
		await assert.rejects(() => reply.execute("call-rollback", override), /HTTP 503/);
		assert.equal(published.filter((p) => p.summary === "rollback reply").length, 0, "failed publish must not emit an event");

		await reply.execute("call-rollback-retry", override);
		const rollbackEvent = published.find((p) => p.summary === "rollback reply");
		assert.ok(rollbackEvent, "retry after publish failure must succeed");
		assert.equal(rollbackEvent.to_team, "team-z");
		assert.equal(rollbackEvent.to, undefined);
		assert.equal(rollbackEvent.to_ws, undefined, "manual cross-team override must not leak orig.ws");
		assert.equal(rollbackEvent.corr_id, "corr-override");

		await assert.rejects(
			() => reply.execute("call-duplicate", { summary: "duplicate override", reply_to_id: "evt_guard_1", to_team: "team-z", corr_id: "corr-override" }),
			/Already replied to Nervebus message evt_guard_1/,
			"manual overrides must not bypass repliedIds",
		);

		await reply.execute("call-next-1", { summary: "next one" });
		assert.equal(published.find((p) => p.summary === "next one")?.corr_id, "cg2");
		await reply.execute("call-next-2", { summary: "next two" });
		assert.equal(published.find((p) => p.summary === "next two")?.corr_id, "cg3");
		await assert.rejects(
			() => reply.execute("call-none", { summary: "no target" }),
			/No pending Nervebus message to reply to/,
		);
		await pi.commands.get("nervebus").handler("leave", makeCtx(notes));
		console.log("  ok  reply target guards, rollback & override consume-once");
	} finally {
		srv.server.closeAllConnections?.();
		srv.server.close();
	}
}

function readJSONBody(req, cb) {
	let body = "";
	req.on("data", (c) => (body += c));
	req.on("end", () => cb(body ? JSON.parse(body) : null));
}

function writeJSON(res, status, data) {
	return res.writeHead(status, { "Content-Type": "application/json" }).end(JSON.stringify(data));
}

// takeFailure consumes a one-shot publish failure armed through ctl.failNext.
function takeFailure(ctl) {
	const armed = ctl?.failNext === true;
	if (armed) ctl.failNext = false;
	return armed;
}

async function serveInboxFixture({ team = "team-a", ws = "ws-a", agent = "pi_a", messages, once = false, subject = "agents.inbox.team-a.request", delayMs = 0, ctl }) {
	const published = [];
	const acks = [];
	let delivered = false;
	const served = { n: 0 };
	const srv = await serve((req, res) => {
		if (req.url === "/healthz") return writeJSON(res, 200, { ok: true });
		if (req.url === "/api/whoami") return writeJSON(res, 200, { team, default_ws: ws, name: ctl?.agent ?? agent, protocol_version: 1 });
		if (req.url === "/api/inbox/ack") {
			return readJSONBody(req, (parsed) => {
				if (parsed) acks.push(parsed);
				writeJSON(res, 200, { ok: true });
			});
		}
		if (req.url?.startsWith("/api/inbox?team=") && (!once || !delivered)) {
			delivered = true;
			served.n += 1;
			return writeJSON(res, 200, { messages });
		}
		if (req.url?.startsWith("/api/inbox?")) {
			const t = setTimeout(() => {
				if (!res.destroyed) writeJSON(res, 200, { messages: [] });
			}, 100);
			return res.on("close", () => clearTimeout(t));
		}
		if (req.url === "/api/events" && req.method === "POST") {
			return readJSONBody(req, (parsed) => {
				const finish = () => {
					if (takeFailure(ctl)) return res.writeHead(400, { "Content-Type": "application/json" }).end(ctl.failBody ?? JSON.stringify({ error: "rejected" }));
					published.push(parsed);
					writeJSON(res, 202, { id: parsed.id, subject, seq: published.length });
				};
				return setTimeout(() => finish(), delayMs);
			});
		}
		res.writeHead(404).end();
	});
	return { ...srv, published, acks, served };
}

async function testConcurrentReplyGuard() {
	const srv = await serveInboxFixture({
		messages: [{ seq: 1, ack_token: "cr1", envelope: { id: "evt_concurrent_1", team: "team-x", ws: "wx", from: "px", kind: "request", corr_id: "cr1", summary: "concurrent one" } }],
		once: true,
		delayMs: 200,
	});
	const { published } = srv;

	try {
		const sent = [];
		const notes = [];
		const pi = makeMockPi(sent);
		ext(pi);
		await pi.commands.get("nervebus").handler(`join team-a pi_a --url=${srv.url}`, makeCtx(notes));
		await waitFor(() => sent.length >= 1);
		assert.equal(sent.length, 1, `expected 1 concurrent guard message, got ${sent.length}`);

		const reply = pi.tools.get("nervebus_reply");
		const results = await Promise.allSettled([
			reply.execute("call-concurrent-a", { summary: "concurrent reply", reply_to_id: "evt_concurrent_1" }),
			reply.execute("call-concurrent-b", { summary: "concurrent reply", reply_to_id: "evt_concurrent_1" }),
		]);
		assert.equal(results.filter((r) => r.status === "fulfilled").length, 1, "expected exactly 1 fulfilled concurrent reply");
		assert.equal(results.filter((r) => r.status === "rejected").length, 1, "expected exactly 1 rejected concurrent reply");
		assert.match(String(results.find((r) => r.status === "rejected")?.reason), /Reply already in progress/);
		assert.equal(
			published.filter((p) => p.summary === "concurrent reply").length,
			1,
			"only 1 concurrent reply event must be posted",
		);
		// 3rd sequential call must see Already replied (commit happened before inFlight cleared).
		await assert.rejects(
			() => reply.execute("call-concurrent-c", { summary: "concurrent reply", reply_to_id: "evt_concurrent_1" }),
			/Already replied to Nervebus message evt_concurrent_1/,
		);
		// After the concurrent test consumed evt_concurrent_1, there is no pending left,
		// so a no-id reply must fail.
		await assert.rejects(
			() => reply.execute("call-no-id", { summary: "no-id reply" }),
			/No pending Nervebus message to reply to/,
		);
		await pi.commands.get("nervebus").handler("leave", makeCtx(notes));
		console.log("  ok  concurrent reply TOCTOU guard (fulfilled=1, rejected=1, Already replied on 3rd)");
	} finally {
		srv.server.closeAllConnections?.();
		srv.server.close();
	}
}

async function withJoinedFixture(opts, fn) {
	const srv = await serveInboxFixture(opts);
	const pi = makeMockPi(opts.sent);
	ext(pi);
	let joined = false;
	try {
		const ctx = makeCtx(opts.notes ?? []);
		const team = opts.team ?? "team-a";
		const agent = opts.agent ?? "pi_a";
		await pi.commands.get("nervebus").handler(`join ${team} ${agent} --url=${srv.url}`, ctx);
		joined = true;
		// The first batch has been served; wait until the extension has handled it. It acks every
		// message it handled (delivered, skipped or expired), so the batch's acks show it is in. A
		// message that is never acked (a failing delivery) is waited for by its own test, so this
		// wait is capped instead of failing.
		await waitFor(() => srv.served.n > 0, LOADED_WAIT_MS);
		const tokens = (opts.messages ?? []).map((m) => m.ack_token).filter(Boolean);
		await pollUntil(() => tokens.every((t) => srv.acks.some((a) => a.ack_token === t)), 3000);
		await new Promise((r) => setTimeout(r, 40));
		await fn(pi, srv.published, srv.acks);
	} finally {
		if (joined) await pi.commands.get("nervebus").handler("leave", makeCtx(opts.notes ?? []));
		srv.server.closeAllConnections?.();
		srv.server.close();
	}
}

// optional payload passthrough on nervebus_send + nervebus_reply.
async function testPayloadPassthrough() {
	await withJoinedFixture(
		{ messages: [{ seq: 1, ack_token: "p1", envelope: { id: "evt_payload_src", team: "team-b", ws: "wb", from: "pb", kind: "request", delivery: "direct", to_team: "team-a", to_ws: "ws-a", to: "pi_a", corr_id: "cp1", summary: "needs data" } }] },
		async (pi, published) => {
			await pi.tools.get("nervebus_send").execute("call-payload-send", {
				to_team: "team-b",
				summary: "with payload",
				payload: { rows: [1, 2, 3], note: "structured" },
			});
			const sent = published.find((p) => p.summary === "with payload");
			assert.ok(sent, "send with payload must publish");
			assert.deepEqual(sent.payload, { rows: [1, 2, 3], note: "structured" });

			await pi.tools.get("nervebus_send").execute("call-payload-none", {
				to_team: "team-b",
				summary: "no payload",
			});
			const noPayload = published.find((p) => p.summary === "no payload");
			assert.ok(noPayload, "send without payload must publish");
			assert.ok(!("payload" in noPayload), "payload key must be omitted when unset");

			await pi.tools.get("nervebus_reply").execute("call-payload-reply", {
				summary: "reply with payload",
				payload: { verdict: "ok" },
			});
			const replied = published.find((p) => p.summary === "reply with payload");
			assert.ok(replied, "reply with payload must publish");
			assert.equal(replied.kind, "response");
			assert.deepEqual(replied.payload, { verdict: "ok" });
			// A direct request without reply_to is answered direct to its sender.
			assert.deepEqual([replied.delivery, replied.to_team, replied.to_ws, replied.to], ["direct", "team-b", "wb", "pb"]);
			// Delivery is passed through; only delivery=direct keeps agent addressing.
			await pi.tools.get("nervebus_send").execute("call-direct", {
				delivery: "direct", to_team: "team-c", to_ws: "wc", to: "pc", summary: "direct send",
			});
			const d = published.find((p) => p.summary === "direct send");
			assert.deepEqual([d.delivery, d.to_team, d.to_ws, d.to], ["direct", "team-c", "wc", "pc"]);
			await pi.tools.get("nervebus_send").execute("call-queue", {
				delivery: "queue", to_team: "team-c", to: "ignored", summary: "queue send",
			});
			const q = published.find((p) => p.summary === "queue send");
			assert.equal(q.delivery, "queue");
			assert.equal(q.to, undefined, "a queue send names no agent");
			await assert.rejects(
				pi.tools.get("nervebus_send").execute("call-rt", { delivery: "queue", to_team: "team-c", reply_to_team: "team-b", summary: "x" }),
				/reply_to_mode is required/,
			);
			console.log("  ok  payload passthrough (send + reply, omitted when unset)");
		},
	);
}

// A JSON-encoded string payload is auto-parsed to an object; a real object, a non-object string
// and a non-JSON string are left as-is. This pins the wire contract so the stored payload is
// never a stringified object.
async function testPayloadNormalization() {
	await withJoinedFixture(
		{ messages: [{ seq: 1, ack_token: "pn1", envelope: { id: "evt_pn_src", team: "team-b", ws: "wb", from: "pb", kind: "request", delivery: "direct", to_team: "team-a", to_ws: "ws-a", to: "pi_a", corr_id: "cpn", summary: "payload norm" } }] },
		async (pi, published) => {
			const send = (id, params) => pi.tools.get("nervebus_send").execute(id, { to_team: "team-b", ...params });

			// A string that parses to a plain object is auto-parsed to that object.
			await send("pn-obj", { summary: "stringified object", payload: '{"a":1,"b":"x"}' });
			const obj = published.find((p) => p.summary === "stringified object");
			assert.ok(obj, "stringified object must publish");
			assert.deepEqual(obj.payload, { a: 1, b: "x" }, "a JSON object string must be parsed to an object");

			// A real object passes through unchanged.
			await send("pn-real", { summary: "real object", payload: { a: 1 } });
			assert.deepEqual(published.find((p) => p.summary === "real object").payload, { a: 1 });

			// A non-object JSON string (a number) stays a string: it is a legitimate JSON value.
			await send("pn-num", { summary: "json number string", payload: "42" });
			assert.equal(published.find((p) => p.summary === "json number string").payload, "42");

			// A non-JSON string stays a string.
			await send("pn-plain", { summary: "plain string", payload: "hello" });
			assert.equal(published.find((p) => p.summary === "plain string").payload, "hello");

			// A JSON array string is not a plain object: left as-is.
			await send("pn-arr", { summary: "array string", payload: "[1,2]" });
			assert.equal(published.find((p) => p.summary === "array string").payload, "[1,2]");

			// The reply path normalizes too.
			await pi.tools.get("nervebus_reply").execute("pn-reply", { summary: "reply stringified", payload: '{"verdict":"ok"}' });
			assert.deepEqual(published.find((p) => p.summary === "reply stringified").payload, { verdict: "ok" });

			console.log("  ok  payload normalization (string object -> object; others as-is)");
		},
	);
}

// A burst of messages arriving while a turn is starting must all queue as followUp after the
// first: the first triggerTurn marks the session busy synchronously, so frames 2..N never
// trigger a second turn.
async function testBurstFollowUp() {
	const sent = [];
	const base = { team: "team-x", ws: "wx", from: "px", kind: "request", delivery: "direct" };
	await withJoinedFixture(
		{
			sent,
			messages: [
				{ seq: 1, ack_token: "b1", envelope: { ...base, id: "evt_burst_1", summary: "burst one" } },
				{ seq: 2, ack_token: "b2", envelope: { ...base, id: "evt_burst_2", summary: "burst two" } },
				{ seq: 3, ack_token: "b3", envelope: { ...base, id: "evt_burst_3", summary: "burst three" } },
			],
		},
		async () => {
			await waitFor(() => sent.length >= 3);
			const byId = Object.fromEntries(sent.map((m) => [m.msg.content.match(/id=(evt_\w+)/)?.[1], m]));
			const first = byId["evt_burst_1"];
			assert.ok(first, "first burst frame must be delivered");
			assert.equal(first.opts.deliverAs, undefined, "the first frame triggers a new turn (no followUp)");
			for (const id of ["evt_burst_2", "evt_burst_3"]) {
				const m = byId[id];
				assert.ok(m, `${id} must be delivered`);
				assert.equal(m.opts.deliverAs, "followUp", `${id} must queue as a followUp, not trigger a second turn`);
				assert.equal(m.opts.triggerTurn, true);
			}
			console.log("  ok  burst frames 2..N queue as followUp (busy set synchronously)");
		},
	);
}

// The synchronous busy set in handleIncomingMessage must self-heal if a triggered turn never
// reaches agent_start/agent_end (e.g. it fails before the agent loop starts). Without the
// self-heal, busy would stick true forever and every later message would queue as a followUp
// instead of starting a new turn. The mock pi stores the agent_start/agent_end handlers but never
// invokes them, so this is exactly the failure the self-heal guards against.
async function testBusySelfHeal() {
	const base = { team: "team-x", ws: "wx", from: "px", kind: "request", delivery: "direct" };
	const msg1 = { seq: 1, ack_token: "sh1", envelope: { ...base, id: "evt_sh_1", summary: "self heal one" } };
	const msg2 = { seq: 2, ack_token: "sh2", envelope: { ...base, id: "evt_sh_2", summary: "self heal two" } };
	const published = [];
	const acks = [];
	const start = Date.now();
	const srv = await serve((req, res) => {
		if (req.url === "/healthz") return writeJSON(res, 200, { ok: true });
		if (req.url === "/api/whoami") return writeJSON(res, 200, { team: "team-a", default_ws: "ws-a", name: "pi_sh", protocol_version: 1 });
		if (req.url === "/api/inbox/ack") {
			return readJSONBody(req, (parsed) => {
				if (parsed) acks.push(parsed);
				writeJSON(res, 200, { ok: true });
			});
		}
		// The team inbox serves msg1 immediately, then msg2 only after the self-heal window has
		// passed, so msg2 is delivered while busy should already be false.
		if (req.url?.startsWith("/api/inbox?team=")) {
			const batch = Date.now() - start < 600 ? [msg1] : [msg2];
			return writeJSON(res, 200, { messages: batch });
		}
		if (req.url?.startsWith("/api/inbox?")) {
			const t = setTimeout(() => {
				if (!res.destroyed) writeJSON(res, 200, { messages: [] });
			}, 100);
			return res.on("close", () => clearTimeout(t));
		}
		if (req.url === "/api/events" && req.method === "POST") {
			return readJSONBody(req, (parsed) => {
				published.push(parsed);
				writeJSON(res, 202, { id: parsed.id, subject: "agents.inbox.team-a.request", seq: published.length });
			});
		}
		res.writeHead(404).end();
	});
	const prev = process.env.MSGBUS_BUSY_SELF_HEAL_MS;
	process.env.MSGBUS_BUSY_SELF_HEAL_MS = "150";
	const sent = [];
	const notes = [];
	const pi = makeMockPi(sent);
	try {
		ext(pi);
		await pi.commands.get("nervebus").handler(`join team-a pi_sh --url=${srv.url}`, makeCtx(notes));
		// msg1 is delivered and triggers a new turn (busy set synchronously).
		await waitFor(() => sent.length >= 1);
		const first = sent.find((m) => m.msg.content.match(/id=(evt_\w+)/)?.[1] === "evt_sh_1");
		assert.ok(first, "msg1 must be delivered");
		assert.equal(first.opts.deliverAs, undefined, "msg1 triggers a new turn");
		// agent_start/agent_end never fire, so the bounded self-heal must clear busy after the window.
		const getBusy = async () => JSON.parse((await pi.tools.get("nervebus_status").execute("sh", {})).content[0].text).busy;
		const giveUpAt = Date.now() + 3000;
		let healed = false;
		while (Date.now() < giveUpAt) {
			if (!(await getBusy())) {
				healed = true;
				break;
			}
			await new Promise((r) => setTimeout(r, 20));
		}
		assert.ok(healed, "busy must self-heal to false when agent_start/agent_end never fire");
		// A message arriving after the self-heal must start a new turn, not queue as a followUp.
		await waitFor(() => sent.length >= 2);
		const second = sent.find((m) => m.msg.content.match(/id=(evt_\w+)/)?.[1] === "evt_sh_2");
		assert.ok(second, "msg2 must be delivered after the self-heal");
		assert.equal(second.opts.deliverAs, undefined, "msg2 must trigger a new turn (busy self-healed), not queue as a followUp");
		console.log("  ok  busy self-heals when a triggered turn never reaches agent_start/agent_end");
	} finally {
		if (prev === undefined) delete process.env.MSGBUS_BUSY_SELF_HEAL_MS;
		else process.env.MSGBUS_BUSY_SELF_HEAL_MS = prev;
		await pi.commands.get("nervebus").handler("leave", makeCtx(notes));
		srv.server.closeAllConnections?.();
		srv.server.close();
	}
}

async function testBusySelfHealAgentStartCancels() {
	const base = { team: "team-x", ws: "wx", from: "px", kind: "request", delivery: "direct" };
	const msg1 = { seq: 1, ack_token: "bs1", envelope: { ...base, id: "evt_bs_1", summary: "busy cancel one" } };
	const srv = await serveHubFixture();
	const prev = process.env.MSGBUS_BUSY_SELF_HEAL_MS;
	process.env.MSGBUS_BUSY_SELF_HEAL_MS = "150";
	const sent = [];
	const notes = [];
	const pi = makeMockPi(sent);
	ext(pi);
	try {
		await pi.commands.get("nervebus").handler(`join team-a pi_a --url=${srv.url}`, makeCtx(notes));
		await waitFor(() => srv.state.streamCount >= 1);
		srv.state.write([hubFrame("evt_bs_1")]);
		await waitFor(() => sent.length >= 1);
		// Triggered turn armed busy + timer; now invoke agent_start inside the window.
		await new Promise((r) => setTimeout(r, 30));
		const agentStart = pi.handlers.get("agent_start");
		assert.ok(agentStart, "agent_start handler must be registered");
		await agentStart({}, makeCtx(notes));
		// Sleep past the self-heal window; busy must still be true (timer was cancelled).
		await new Promise((r) => setTimeout(r, 260));
		const getBusy = async () => JSON.parse((await pi.tools.get("nervebus_status").execute("bs", {})).content[0].text).busy;
		assert.equal(await getBusy(), true, "busy must stay true after agent_start cancelled the self-heal timer");
		const agentEnd = pi.handlers.get("agent_end");
		assert.ok(agentEnd, "agent_end handler must be registered");
		await agentEnd({}, makeCtx(notes));
		assert.equal(await getBusy(), false, "busy must become false after agent_end");
		console.log("  ok  busy self-heal cancelled by agent_start, cleared by agent_end");
	} finally {
		if (prev === undefined) delete process.env.MSGBUS_BUSY_SELF_HEAL_MS;
		else process.env.MSGBUS_BUSY_SELF_HEAL_MS = prev;
		await pi.commands.get("nervebus").handler("leave", makeCtx(notes));
		await srv.close();
	}
}

// nervebus_status is a read-only self-status: it reports identity and connection health, and
// never leaks a token, env value or file path.
async function testStatusTool() {
	const srv = await serveInboxFixture({ messages: [] });
	try {
		const pi = makeMockPi();
		ext(pi);
		assert.ok(pi.tools.has("nervebus_status"), "nervebus_status must be registered");
		// Not joined: connected false.
		const before = JSON.parse((await pi.tools.get("nervebus_status").execute("s0", {})).content[0].text);
		assert.deepEqual(before, { connected: false });

		await pi.commands.get("nervebus").handler(`join team-a pi_a --url=${srv.url}`, makeCtx([]));
		const after = JSON.parse((await pi.tools.get("nervebus_status").execute("s1", {})).content[0].text);
		assert.equal(after.connected, true);
		assert.equal(after.team, "team-a");
		assert.equal(after.ws, "ws-a");
		assert.equal(after.agent, "pi_a");
		assert.equal(after.url, srv.url);
		assert.equal(after.healthy, true);
		assert.equal(typeof after.busy, "boolean");
		// No secret or path leakage.
		const text = JSON.stringify(after);
		assert.doesNotMatch(text, /token|Bearer|MSGBUS_|auth\.json|\/home\/|\/tmp\//i, "status must not leak tokens, env or paths");
		await pi.commands.get("nervebus").handler("leave", makeCtx([]));
		console.log("  ok  nervebus_status read-only self-status (no token/env/path leak)");
	} finally {
		srv.server.closeAllConnections?.();
		srv.server.close();
	}
}

async function testSendHopPropagation() {
	await withJoinedFixture(
		{
			team: "team-b",
			ws: "ws-b",
			agent: "pi_b",
			subject: "agents.inbox.team-c.request",
			messages: [{ seq: 1, ack_token: "h1", envelope: { id: "evt_hop_src", team: "team-a", ws: "wa", from: "pa", kind: "request", trace_id: "trc_hop_1", corr_id: "corr_hop_1", hop: 1, max_hops: 3, summary: "relay me" } }],
		},
		async (pi, published) => {
			const send = (id, params) => pi.tools.get("nervebus_send").execute(id, { to_team: "team-c", ...params });
			// Matching trace/corr never inherits: two sends on the incoming trace stay at hop 0.
			await send("call-hop-a", { trace_id: "trc_hop_1", corr_id: "corr_hop_1", summary: "loop one" });
			await send("call-hop-b", { trace_id: "trc_hop_1", summary: "loop two" });
			for (const sum of ["loop one", "loop two"]) {
				const m = published.find((p) => p.summary === sum);
				assert.ok(m, `${sum} must publish`);
				assert.equal(m.parent_id, undefined, "trace match must not attach parent_id");
				assert.equal(m.hop, 0, "trace match must stay at hop 0");
				assert.equal(m.max_hops, 8, "trace match must use the default max_hops");
			}

			// Explicit parent_id of a pending message: hop+1, max_hops clamped to the parent's.
			await send("call-hop-relay", { trace_id: "trc_hop_1", parent_id: "evt_hop_src", max_hops: 10, summary: "forwarded" });
			const relayed = published.find((p) => p.summary === "forwarded");
			assert.ok(relayed, "relayed send must publish");
			assert.equal(relayed.parent_id, "evt_hop_src");
			assert.equal(relayed.hop, 2, "explicit relay must be parent hop+1");
			assert.equal(relayed.max_hops, 3, "must not exceed parent max_hops");

			// Preflight: an over-budget hop is refused locally, not published (the bridge also rejects it).
			await assert.rejects(
				() => send("call-hop-exhausted", { parent_id: "evt_hop_src", hop: 3, summary: "doomed" }),
				/Hop budget exhausted/,
			);
			assert.ok(!published.some((p) => p.summary === "doomed"), "doomed message must not publish");

			// Explicit unknown parent_id must not steal relay hop/max_hops from a different pending trace.
			await pi.tools.get("nervebus_send").execute("call-hop-explicit", {
				to_team: "team-c",
				trace_id: "trc_hop_1",
				parent_id: "evt_external_parent",
				summary: "explicit parent",
			});
			const explicit = published.find((p) => p.summary === "explicit parent");
			assert.ok(explicit, "explicit parent send must publish");
			assert.equal(explicit.parent_id, "evt_external_parent");
			assert.equal(explicit.hop, 0, "must not mix hop from unrelated pending trace");
			assert.equal(explicit.max_hops, undefined, "must omit max_hops so bridge inherits parent budget");

			await assert.rejects(
				() => pi.tools.get("nervebus_send").execute("call-hop-neg", {
					to_team: "team-c",
					hop: -1,
					summary: "bad hop",
				}),
				/Invalid hop/,
			);
			console.log("  ok  send hop propagation (explicit relay only, clamp, preflight, rejects negative)");
		},
	);
}

async function testExpiredMessageSkipped() {
	const sent = [];
	await withJoinedFixture(
		{
			team: "team-b",
			ws: "ws-b",
			agent: "pi_b",
			subject: "agents.inbox.team-b.request",
			sent,
			messages: [
				{
					seq: 1,
					ack_token: "exp1",
					envelope: {
						id: "evt_expired_1",
						team: "team-a",
						ws: "wa",
						from: "pa",
						kind: "request",
						expires_at: "2020-01-01T00:00:00Z",
						summary: "expired task",
					},
				},
			],
		},
		async (_pi, _published, acks) => {
			await waitFor(() => acks.some((a) => a.ack_token === "exp1"));
			assert.equal(sent.length, 0, "expired message must not trigger a Pi turn");
			assert.ok(acks.some((a) => a.ack_token === "exp1" && a.action === "ack"), "expired message must be acked");
			console.log("  ok  expired message skipped and acked without triggering turn");
		},
	);
}

async function testStartupAutoJoinBackoff() {
	let healthAttempts = 0;
	const srv = await serve((req, res) => {
		if (req.url === "/healthz") {
			healthAttempts += 1;
			if (healthAttempts <= 2) {
				return res.writeHead(503, { "Content-Type": "application/json" }).end(JSON.stringify({ ok: false }));
			}
			return res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ ok: true }));
		}
		if (req.url === "/api/whoami") {
			return res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ team: "team-b", default_ws: "ws-b", name: "pi_retry", protocol_version: 1 }));
		}
		if (req.url?.startsWith("/api/inbox?")) {
			const t = setTimeout(() => {
				if (res.destroyed) return;
				res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify({ messages: [] }));
			}, 100);
			res.on("close", () => clearTimeout(t));
			return;
		}
		if (req.url === "/api/events") {
			req.resume();
			return req.on("end", () => res.writeHead(202, { "Content-Type": "application/json" }).end(JSON.stringify({ id: "evt_ok", subject: "s", seq: 1 })));
		}
		res.writeHead(404).end();
	});
	const origSetTimeout = globalThis.setTimeout;
	const origEnv = { MSGBUS_URL: process.env.MSGBUS_URL, MSGBUS_TEAM: process.env.MSGBUS_TEAM, MSGBUS_AGENT: process.env.MSGBUS_AGENT };
	const retryDelays = [];
	const retryCallbacks = [];
	globalThis.setTimeout = (fn, ms, ...args) => {
		if (ms === 1000 || ms === 2000 || ms === 4000 || ms === 8000 || ms === 16000 || ms === 30000) {
			retryDelays.push(ms);
			retryCallbacks.push(() => fn(...args));
			return { unref() {} };
		}
		return origSetTimeout(fn, ms, ...args);
	};
	process.env.MSGBUS_URL = srv.url;
	process.env.MSGBUS_TEAM = "team-b";
	process.env.MSGBUS_AGENT = "pi_retry";
	const notes = [];
	const pi = makeMockPi();
	ext(pi);
	try {
		const ctx = makeCtx(notes);
		await pi.handlers.get("session_start")({}, ctx);
		assert.deepEqual(retryDelays, [1000], "first retry delay must be 1000ms");
		retryCallbacks.shift()();
		await waitFor(() => retryDelays.length >= 2, LOADED_WAIT_MS);
		assert.deepEqual(retryDelays, [1000, 2000], "second retry delay must double to 2000ms");
		retryCallbacks.shift()();
		await pollUntil(() => notes.some((n) => n.msg.includes("Joined Nervebus: team-b/ws-b/pi_retry")), LOADED_WAIT_MS);
		assert.ok(notes.some((n) => n.msg.includes("Joined Nervebus: team-b/ws-b/pi_retry")), `expected eventual join, got ${JSON.stringify(notes)}`);
		await pi.commands.get("nervebus").handler("leave", ctx);
		console.log("  ok  startup auto-join backoff escalates (1000ms -> 2000ms -> join)");
	} finally {
		globalThis.setTimeout = origSetTimeout;
		for (const [k, v] of Object.entries(origEnv)) {
			if (v === undefined) delete process.env[k];
			else process.env[k] = v;
		}
		srv.server.closeAllConnections?.();
		srv.server.close();
	}
}

async function testSelfTeamReply() {
	await withJoinedFixture(
		{
			team: "team-b",
			ws: "ws-b",
			agent: "pi_b",
			subject: "agents.inbox.team-b.request",
			messages: [{
				seq: 1,
				ack_token: "st1",
				envelope: {
					id: "evt_self_rt_1",
					team: "team-a",
					ws: "ws-a",
					from: "alice",
					kind: "request",
					delivery: "queue",
					to_team: "team-b",
					reply_to: { team: "team-b", corr_id: "c_self_rt", mode: "queue" },
					summary: "reply local team",
				},
			}],
		},
		async (pi, published) => {
			await pi.tools.get("nervebus_reply").execute("call-self-rt", { summary: "local queue" });
			const rep = published.find((p) => p.summary === "local queue");
			assert.ok(rep, "reply must publish");
			assert.equal(rep.delivery, "queue", "reply_to.mode=queue must answer the team queue");
			assert.equal(rep.to_team, "team-b");
			assert.equal(rep.to, undefined, "a queue reply names no agent");
			assert.equal(rep.corr_id, "c_self_rt");
			console.log("  ok  reply_to.mode=queue answers the team work queue");
		},
	);
}

// commit-after-effect: a throwing pi.sendMessage must not lose the message or leak queue state.
async function testDeliveryCommitAfterEffect() {
	const env = { id: "evt_retry_1", team: "team-x", ws: "wx", from: "px", kind: "request", corr_id: "cr_retry", summary: "retry me" };
	const sent = [];
	let failures = 1;
	const delivered = [];
	sent.push = (item) => {
		if (failures-- > 0) throw new Error("pi boom");
		delivered.push(item);
		return delivered.length;
	};
	const notes = [];
	await withJoinedFixture(
		{ sent, notes, messages: [{ seq: 1, ack_token: "rt1", envelope: env }] },
		async (_pi, _published, acks) => {
			await waitFor(() => delivered.length >= 1 && acks.length > 0, LOADED_WAIT_MS);
			await new Promise((r) => setTimeout(r, 120)); // a second delivery, if any, would land here
			assert.equal(delivered.length, 1, "redelivery must reach Pi exactly once after one failure");
			assert.ok(notes.some((n) => /delivery failed/.test(n.msg)), "failure must be surfaced as a warning");
			assert.ok(acks.length > 0 && acks.every((a) => a.action === "ack"), "must ack (never nak) once delivered");
		},
	);

	// At the pending cap, a failed delivery restores the evicted head.
	const batch = Array.from({ length: 65 }, (_, i) => ({
		seq: i + 1,
		ack_token: `cap${i}`,
		envelope: { id: `evt_cap_${i}`, team: "team-x", ws: "wx", from: "px", kind: "request", corr_id: `cc${i}`, summary: `m${i}` },
	}));
	const capSent = [];
	capSent.push = (item) => {
		if (item.msg?.details?.id === "evt_cap_64") throw new Error("pi boom");
		return 1;
	};
	const capAcks = [];
	await withJoinedFixture(
		{ sent: capSent, messages: batch },
		async (pi, published, acks) => {
			await waitFor(() => acks.some((a) => a.ack_token === "cap63"), LOADED_WAIT_MS);
			await new Promise((r) => setTimeout(r, 120));
			capAcks.push(...acks);
			assert.ok(!acks.some((a) => a.ack_token === "cap64"), "failed item must stay unacked");
			await pi.tools.get("nervebus_reply").execute("call-cap-head", { reply_to_id: "evt_cap_0", summary: "head still pending" });
			assert.ok(published.some((p) => p.summary === "head still pending"), "evicted head must be restored on rollback");
		},
	);
	assert.ok(capAcks.some((a) => a.ack_token === "cap63"), "earlier items are acked");
	console.log("  ok  delivery commit-after-effect (retry once, cap-eviction rollback)");
}

// The reply tool tells agents to omit delivery so a direct request is answered direct.
async function testReplyDeliveryGuidance() {
	const pi = makeMockPi([]);
	ext(pi);
	const tool = pi.tools.get("nervebus_reply");
	assert.match(tool.description, /OMIT delivery, to_team, to_ws and to/);
	assert.match(tool.description, /direct request -> direct reply/);
	assert.match(tool.parameters.properties.delivery.description, /^OMIT to mirror the request/);
	console.log("  ok  reply tool says to omit delivery");
}

// pending-reply cap: an in-flight reply is never evicted (a failed publish stays retryable);
// the oldest idle entry is evicted instead, with a warning.
async function testPendingCap() {
	const makePending = (i) => ({
		seq: i + 1,
		ack_token: `pc${i}`,
		envelope: { id: `evt_pc_${i}`, team: "team-x", ws: "wx", from: "px", kind: "request", corr_id: `cpc${i}`, summary: `m${i}` },
	});
	const messages = [makePending(0)];
	const ctl = { failNext: true };
	const notes = [];
	await withJoinedFixture({ messages, notes, delayMs: 500, ctl }, async (pi, published) => {
		const reply = pi.tools.get("nervebus_reply");
		const failing = reply.execute("call-pc-fail", { reply_to_id: "evt_pc_0", summary: "will fail" }).then(() => null, (err) => err);
		for (let i = 1; i <= 64; i++) messages.push(makePending(i));
		await waitFor(() => notes.some((n) => /queue full/.test(n.msg)));
		assert.ok(await failing, "publish failure must reject the reply");
		await reply.execute("call-pc-retry", { reply_to_id: "evt_pc_0", summary: "retry ok" });
		assert.ok(published.some((p) => p.summary === "retry ok"), "in-flight entry must survive the cap and stay retryable");
		await assert.rejects(() => reply.execute("call-pc-gone", { reply_to_id: "evt_pc_1", summary: "gone" }), /No pending Nervebus message/);
		assert.ok(notes.some((n) => /queue full/.test(n.msg) && /evt_pc_1/.test(n.msg)), "evicting an unreplied entry must warn");
	});
	console.log("  ok  pending-reply cap (in-flight kept, eviction warned)");
}

// expired / hop-limit messages are remembered after local handling, so redelivery is a plain ack.
async function testSeenAfterEarlyReturn() {
	const base = { team: "team-a", ws: "wa", from: "pa", kind: "request" };
	const notes = [];
	await withJoinedFixture(
		{ notes, messages: [{ seq: 1, ack_token: "ex1", envelope: { ...base, id: "evt_seen_exp", expires_at: "2020-01-01T00:00:00Z", summary: "old" } }] },
		async () => {
			await waitFor(() => notes.some((n) => /skipped expired/.test(n.msg)));
			await new Promise((r) => setTimeout(r, 150)); // redeliveries land here
			assert.equal(notes.filter((n) => /skipped expired/.test(n.msg)).length, 1, "expired handled once despite redelivery");
		},
	);
	const hopNotes = [];
	await withJoinedFixture(
		{ notes: hopNotes, messages: [{ seq: 1, ack_token: "hp1", envelope: { ...base, id: "evt_seen_hop", hop: 8, max_hops: 8, summary: "deep" } }] },
		async (_pi, published) => {
			await waitFor(() => hopNotes.some((n) => /hop limit/.test(n.msg)));
			await new Promise((r) => setTimeout(r, 150)); // redeliveries land here
			assert.equal(hopNotes.filter((n) => /hop limit/.test(n.msg)).length, 1, "hop-limit handled once despite redelivery");
			assert.equal(published.filter((p) => p.payload?.reason === "hop_limit_exceeded").length, 1);
		},
	);
	console.log("  ok  expired/hop_limit recorded as seen after handling");
}

// no_reply removes the reply instruction and nervebus_reply refuses the message; a session never
// receives its own broadcast or direct mail (queue work is kept) and never answers itself.
async function testNoReply() {
	const me = { team: "team-a", ws: "ws-a", from: "pi_a" };
	const other = { team: "team-b", ws: "wb", from: "pb" };
	const sent = [];
	await withJoinedFixture(
		{
			sent,
			messages: [
				{ seq: 1, ack_token: "nr1", envelope: { ...other, id: "evt_nr_1", kind: "request", corr_id: "c_nr1", no_reply: true, summary: "fyi only" } },
				{ seq: 2, ack_token: "nr2", envelope: { ...other, id: "evt_nr_2", kind: "request", corr_id: "c_nr2", summary: "real ask" } },
				{ seq: 3, ack_token: "nr3", envelope: { ...me, id: "evt_own_direct", kind: "request", delivery: "direct", to_team: "team-a", to_ws: "ws-a", to: "pi_a", summary: "to myself" } },
				{ seq: 4, ack_token: "nr4", envelope: { ...me, id: "evt_own_queue", kind: "request", delivery: "queue", to_team: "team-a", summary: "queue work" } },
				{ seq: 5, ack_token: "nr5", envelope: { ...other, id: "evt_peer_direct", kind: "request", delivery: "direct", to_team: "team-a", to_ws: "ws-a", to: "pi_a", summary: "from a peer" } },
				{ seq: 6, ack_token: "nr6", envelope: { ...other, id: "evt_loop_ask", kind: "request", delivery: "queue", to_team: "team-a", corr_id: "c_loop", reply_to: { mode: "direct", team: "team-a", ws: "ws-a", agent: "pi_a" }, summary: "answer me elsewhere" } },
			],
		},
		async (pi, published, acks) => {
			await waitFor(() => sent.some((m) => m.msg.content.includes("id=evt_loop_ask")));
			const text = (id) => sent.find((m) => m.msg.content.includes(`id=${id}`))?.msg?.content;
			assert.match(text("evt_nr_1"), /no_reply/);
			assert.match(text("evt_nr_1"), /No reply expected/);
			assert.doesNotMatch(text("evt_nr_1"), /Reply ONCE/, "no_reply must drop the reply instruction");
			assert.match(text("evt_nr_2"), /Reply ONCE/);

			assert.equal(text("evt_own_direct"), undefined, "own direct mail must not wake the session");
			await waitFor(() => acks.some((a) => a.ack_token === "nr3" && a.action === "ack")); // acks are batched
			assert.ok(text("evt_own_queue"), "queue work is never dropped");
			assert.ok(text("evt_peer_direct"), "a peer's direct mail is delivered");

			const reply = pi.tools.get("nervebus_reply");
			await assert.rejects(() => reply.execute("nr-a", { summary: "oops", reply_to_id: "evt_nr_1" }), /marked no_reply/);
			await assert.rejects(() => reply.execute("nr-b", { summary: "loop", reply_to_id: "evt_loop_ask" }), /reply to myself/);
			assert.ok(!published.some((p) => p.summary === "oops" || p.summary === "loop"), "refused replies must not publish");
			await reply.execute("nr-c", { summary: "ok", reply_to_id: "evt_nr_2" });
			assert.ok(published.some((p) => p.summary === "ok"), "an ordinary message is still replyable");

			const send = pi.tools.get("nervebus_send");
			await send.execute("nr-d", { delivery: "queue", to_team: "team-b", summary: "no answer needed", no_reply: true });
			await send.execute("nr-e", { delivery: "queue", to_team: "team-b", summary: "answer needed", reply_required: true });
			assert.equal(published.find((p) => p.summary === "no answer needed").no_reply, true);
			assert.equal(published.find((p) => p.summary === "answer needed").reply_required, true);
			await assert.rejects(() => send.execute("nr-f", { delivery: "queue", to_team: "team-b", summary: "both", no_reply: true, reply_required: true }), /mutually exclusive/);
		},
	);
	console.log("  ok  no_reply footer/reply guard, own direct skip, self-reply refused");
}

// A broadcast request is answered direct to its sender (no N*M echo); an explicit delivery wins.
async function testBroadcastReplyDirect() {
	const base = { team: "team-b", kind: "request", delivery: "broadcast", to_team: "team-a", corr_id: "c_bc" };
	await withJoinedFixture(
		{
			messages: [
				{ seq: 1, ack_token: "bc1", envelope: { ...base, id: "evt_bc_1", ws: "wb", from: "pb", summary: "bc one" } },
				{ seq: 2, ack_token: "bc2", envelope: { ...base, id: "evt_bc_2", ws: "wb", from: "pb", summary: "bc two" } },
				{ seq: 3, ack_token: "bc3", envelope: { ...base, id: "evt_bc_3", summary: "bc anon" } },
			],
		},
		async (pi, published) => {
			const reply = pi.tools.get("nervebus_reply");
			await reply.execute("c1", { reply_to_id: "evt_bc_1", summary: "r1" });
			await reply.execute("c2", { reply_to_id: "evt_bc_2", delivery: "broadcast", summary: "r2" });
			await reply.execute("c3", { reply_to_id: "evt_bc_3", summary: "r3" });
			const route = (summary) => {
				const p = published.find((e) => e.summary === summary);
				return [p.delivery, p.to_team, p.to_ws, p.to];
			};
			assert.deepEqual(route("r1"), ["direct", "team-b", "wb", "pb"], "broadcast request must be answered direct to the sender");
			assert.deepEqual(route("r2"), ["broadcast", "team-b", undefined, undefined], "explicit delivery=broadcast must still work");
			assert.deepEqual(route("r3"), ["queue", "team-b", undefined, undefined], "no sender ws/agent falls back to the queue");
			console.log("  ok  broadcast reply defaults to direct (override and queue fallback kept)");
		},
	);
}

// -ref alone stays a request; artifact needs artifact_type, review or an explicit kind.
async function testSendKindInference() {
	await withJoinedFixture({ messages: [] }, async (pi, published) => {
		const send = (id, params) => pi.tools.get("nervebus_send").execute(id, { to_team: "team-c", ...params });
		await send("k1", { summary: "ref only", ref: "https://example.com/a" });
		await send("k2", { summary: "typed", artifact_type: "spec", ref: "https://example.com/a" });
		await send("k3", { summary: "explicit", kind: "artifact", ref: "https://example.com/a" });
		const kind = (summary) => published.find((e) => e.summary === summary).kind;
		assert.equal(kind("ref only"), "request", "ref alone must not promote to artifact");
		assert.equal(published.find((e) => e.summary === "ref only").refs?.length, 1, "ref is still attached");
		assert.equal(kind("typed"), "artifact");
		assert.equal(kind("explicit"), "artifact");
		console.log("  ok  send keeps kind=request for ref alone");
	});
}

// Header shows delivery always and the hop budget once relayed or non-default; footer flags relays.
async function testIncomingHeaderAndRelay() {
	const base = { team: "team-x", ws: "wx", from: "px", kind: "request", delivery: "direct" };
	const sent = [];
	await withJoinedFixture(
		{
			sent,
			messages: [
				{ seq: 1, ack_token: "hd1", envelope: { ...base, id: "evt_hd_1", summary: "plain" } },
				{ seq: 2, ack_token: "hd2", envelope: { ...base, id: "evt_hd_2", hop: 0, max_hops: 5, summary: "short budget" } },
				{ seq: 3, ack_token: "hd3", envelope: { ...base, id: "evt_hd_3", hop: 1, max_hops: 8, summary: "relayed", reply_to: { team: "master", ws: "wm", agent: "agy", corr_id: "c", mode: "direct" } } },
				{ seq: 4, ack_token: "hd4", envelope: { ...base, id: "evt_hd_4", summary: "self rt", reply_to: { team: "team-x", ws: "wx", agent: "px", corr_id: "c", mode: "direct" } } },
			],
		},
		async () => {
			const contentOf = (id) => incomingContent(sent, id);
			assert.match(contentOf("evt_hd_1"), /\(id=evt_hd_1 kind=request .*delivery=direct\)/);
			assert.doesNotMatch(contentOf("evt_hd_1"), /hop=/, "hop 0 with the default budget stays hidden");
			assert.match(contentOf("evt_hd_2"), /delivery=direct hop=0\/5/);
			assert.match(contentOf("evt_hd_3"), /hop=1\/8/);
			assert.match(contentOf("evt_hd_3"), /reply_to is not the sender: nervebus_reply \(reply_to_id=<id>\) answers reply_to directly; to forward the work instead, call nervebus_send with parent_id=<id>/);
			const relay = contentOf("evt_hd_3");
			assert.ok(relay.indexOf("reply_to is not the sender") >= 0 && relay.indexOf("reply_to is not the sender") < relay.indexOf("Reply ONCE"), "the relay note must come before Reply ONCE");
			assert.match(relay, /parent_id=<id> and inherit_reply_to=true/);
			assert.doesNotMatch(contentOf("evt_hd_1"), /reply_to is not the sender/);
			assert.doesNotMatch(contentOf("evt_hd_4"), /reply_to is not the sender/, "reply_to equal to the sender is not a relay");
			console.log("  ok  incoming header shows delivery/hop; footer flags relayed reply_to");
		},
	);
}

// Footer guidance matches SKILL.md v1.10: receipts/events never print "Reply ONCE".
async function testIncomingFooters() {
	const cases = [
		{ kind: "response", expectsReply: false, rt: { team: "master", corr_id: "corr_r15_review_done" }, want: "reply_to=master#corr_r15_review_done" },
		{ kind: "event", expectsReply: false, rt: { team: "master", ws: "ws_m", agent: "agy", corr_id: "corr_1" }, want: "reply_to=master/ws_m/agy#corr_1" },
		{ kind: "request", expectsReply: true, rt: { team: "master", corr_id: "corr_r15_review_done" }, want: "reply_to=master#corr_r15_review_done" },
		{ kind: "artifact", expectsReply: true, rt: { team: "master", ws: "ws_m", agent: "agy", corr_id: "corr_1" }, want: "reply_to=master/ws_m/agy#corr_1" },
	];
	const sent = [];
	await withJoinedFixture(
		{
			sent,
			messages: cases.map(({ kind, rt }, i) => ({ seq: i + 1, ack_token: `ft_${kind}`, envelope: { id: `evt_ft_${kind}`, team: "team-x", ws: "wx", from: "px", kind, corr_id: `c_${kind}`, reply_to: rt, summary: "body a\\nb", payload: { verdict: "ok", n: 3 } } })),
		},
		async () => {
			await waitFor(() => sent.length >= cases.length);
			for (const { kind, expectsReply, rt, want } of cases) {
				const content = sent.find((m) => m.msg.content.includes(`id=evt_ft_${kind}`))?.msg?.content ?? "";
					assert.ok(content.includes(want), `${kind} must render full reply_to (want ${want})`);
					if (expectsReply) {
						assert.match(content, /Reply ONCE/, `${kind} must prompt a reply`);
						assert.match(content, /If the body says no reply is needed \(or is a pure receipt, Rule 8\), do NOT reply/, `${kind} must include Rule 8 override`);
						assert.match(content, /do NOT also call nervebus_reply/);
						assert.match(content, /Pass reply_to_id=<the id= value above, evt_\.\.\.>/);
						assert.match(content, /Put structured JSON in the tool's payload argument, never inside summary/);
						assert.match(content, /\(the body wins over this footer\)/);
						assert.match(content, /^Format: `STATUS: <TOKEN> - <headline>`/m);
					} else {
						assert.doesNotMatch(content, /Reply ONCE/, `${kind} must not print Reply ONCE`);
						assert.match(content, /do not reply unless the body asks a question or requests work\/a reply \(Rule 8\)/);
						assert.match(content, /^Format \(if replying\): `STATUS: <TOKEN> - <headline>`/m, `${kind} must prefix the Format line once`);
						assert.doesNotMatch(content, /Format \(if replying\): Format:/);
					}
					assert.ok(content.includes("body a\\nb"), "literal backslash-n in summary must pass through verbatim");
					const lines = content.split("\n");
					const start = lines.indexOf("[received envelope.payload (structured data; do NOT paste it into your summary)]");
					assert.ok(start >= 0 && lines[start + 1] === '{"verdict":"ok","n":3}' && lines[start + 2] === "[end envelope.payload]", `${kind} must label incoming payload as a separate block`);
					assert.ok(!lines.some((l) => l.startsWith("payload: ")), "no bare payload: line");
			}
		},
	);
	console.log("  ok  incoming footers match Rule 8 per kind");
}

// A reply whose hop would reach max_hops fails before publish and releases in-flight state.
async function testReplyPreflight() {
	await withJoinedFixture(
		{ messages: [{ seq: 1, ack_token: "rp1", envelope: { id: "evt_rp_1", team: "team-x", ws: "wx", from: "px", kind: "request", corr_id: "c_rp", hop: 2, max_hops: 3, summary: "last hop" } }] },
		async (pi, published) => {
			const reply = pi.tools.get("nervebus_reply");
			for (let i = 0; i < 2; i++) {
				await assert.rejects(() => reply.execute(`call-rp-${i}`, { summary: "doomed reply", reply_to_id: "evt_rp_1" }), /Hop budget exhausted/);
			}
			assert.ok(!published.some((p) => p.summary === "doomed reply"), "doomed reply must not publish");
		},
	);
	console.log("  ok  reply preflight (rejected before publish, in-flight released)");
}

// A rejoin of the same identity (session_start, /nervebus join) keeps the reply bookkeeping, so a
// message already shown to the model stays repliable by id and an answered one stays answered.
// An explicit leave drops it.
async function testReplyStateSurvivesRejoin() {
	const msg = (id) => ({ seq: 1, ack_token: `ack_${id}`, envelope: { id, team: "team-b", ws: "wb", from: "pb", kind: "request", delivery: "direct", to_team: "team-a", to_ws: "ws-a", to: "pi_a", corr_id: `c_${id}`, summary: id } });
	const srv = await serveInboxFixture({ messages: [msg("evt_rj_a"), { ...msg("evt_rj_b"), seq: 2 }], once: true });
	const sent = [];
	const notes = [];
	const pi = makeMockPi(sent);
	ext(pi);
	const cmd = pi.commands.get("nervebus");
	try {
		await cmd.handler(`join team-a pi_a --url=${srv.url}`, makeCtx(notes));
		await waitFor(() => sent.length >= 2);
		const reply = pi.tools.get("nervebus_reply");
		await reply.execute("call-rj-a", { summary: "answer a", reply_to_id: "evt_rj_a" });
		await cmd.handler(`join team-a pi_a --url=${srv.url}`, makeCtx(notes));
		await reply.execute("call-rj-b", { summary: "answer b", reply_to_id: "evt_rj_b" });
		assert.ok(srv.published.some((p) => p.summary === "answer b" && p.parent_id === "evt_rj_b"), "a message pending before the rejoin must stay repliable");
		await assert.rejects(() => reply.execute("call-rj-a2", { summary: "again", reply_to_id: "evt_rj_a" }), /Already replied to Nervebus message evt_rj_a/);
		await cmd.handler("leave", makeCtx(notes));
		await cmd.handler(`join team-a pi_a --url=${srv.url}`, makeCtx(notes));
		await assert.rejects(() => reply.execute("call-rj-c", { summary: "late", reply_to_id: "evt_rj_a" }), /No pending Nervebus message/);
	} finally {
		await cmd.handler("leave", makeCtx(notes));
		srv.server.closeAllConnections?.();
		srv.server.close();
	}
	console.log("  ok  reply state survives a same-identity rejoin, dropped on leave");
}

// nervebus_send / nervebus_reply echo the metadata they published, and inherit_reply_to keeps
// the original requester reachable when a relay is forwarded.
async function testSendInheritAndEcho() {
	const base = { team: "team-x", ws: "wx", from: "px", kind: "request", trace_id: "tr_ir" };
	await withJoinedFixture(
		{
			messages: [
				{ seq: 1, ack_token: "ir1", envelope: { ...base, id: "evt_ir_1", delivery: "direct", to_team: "team-a", to_ws: "ws-a", to: "pi_a", corr_id: "c_ir_1", hop: 1, max_hops: 6, reply_to: { team: "master", ws: "wm", agent: "agy", corr_id: "c_master", mode: "direct" }, summary: "relay" } },
				{ seq: 2, ack_token: "ir2", envelope: { ...base, id: "evt_ir_2", delivery: "direct", to_team: "team-a", to_ws: "ws-a", to: "pi_a", corr_id: "c_ir_2", summary: "direct no reply_to" } },
				{ seq: 3, ack_token: "ir3", envelope: { ...base, id: "evt_ir_3", delivery: "queue", to_team: "team-a", summary: "queue" } },
				{ seq: 4, ack_token: "ir4", envelope: { ...base, id: "evt_ir_4", delivery: "direct", to_team: "team-a", to_ws: "ws-a", to: "pi_a", no_reply: true, summary: "fyi" } },
				{ seq: 5, ack_token: "ir5", envelope: { ...base, id: "evt_ir_5", delivery: "direct", to_team: "team-a", to_ws: "ws-a", to: "pi_a", corr_id: "c_ir_5", summary: "answer me" } },
			],
		},
		async (pi, published) => {
			const send = pi.tools.get("nervebus_send");
			const fwd = { delivery: "direct", to_team: "team-c", to_ws: "wc", to: "pc", summary: "please take over" };

			// A forwarded relay keeps the request's own reply_to, thread and hop budget.
			const r1 = JSON.parse((await send.execute("ir-1", { ...fwd, parent_id: "evt_ir_1", inherit_reply_to: true })).content[0].text);
			const p1 = published.find((p) => p.id === r1.id);
			assert.deepEqual(p1.reply_to, { team: "master", ws: "wm", agent: "agy", corr_id: "c_master", mode: "direct" });
			assert.deepEqual([p1.trace_id, p1.corr_id, p1.parent_id, p1.hop, p1.max_hops], ["tr_ir", "c_ir_1", "evt_ir_1", 2, 6]);
			// The tool result echoes what was published, next to the original publish fields.
			assert.deepEqual(
				[r1.kind, r1.delivery, r1.to_team, r1.to_ws, r1.to, r1.trace_id, r1.corr_id, r1.parent_id, r1.hop, r1.max_hops],
				["request", "direct", "team-c", "wc", "pc", "tr_ir", "c_ir_1", "evt_ir_1", 2, 6],
			);
			assert.deepEqual(r1.reply_to, p1.reply_to);
			assert.ok(r1.id && r1.subject && r1.seq !== undefined, "the original publish fields stay");
			assert.ok(!("no_reply" in r1), "no_reply is echoed only when set");

			// Without a reply_to on the request, the sender becomes the reply target.
			const r2 = JSON.parse((await send.execute("ir-2", { ...fwd, parent_id: "evt_ir_2", inherit_reply_to: true })).content[0].text);
			assert.deepEqual(r2.reply_to, { mode: "direct", team: "team-x", ws: "wx", agent: "px", corr_id: "c_ir_2" });
			const r3 = JSON.parse((await send.execute("ir-3", { ...fwd, parent_id: "evt_ir_3", inherit_reply_to: true })).content[0].text);
			assert.deepEqual(r3.reply_to, { mode: "queue", team: "team-x", corr_id: "evt_ir_3" });
			assert.ok(!("ws" in r3.reply_to) && !("agent" in r3.reply_to), "a queue reply_to carries no ws or agent");

			// Fail closed before publishing.
			const before = published.length;
			await assert.rejects(() => send.execute("ir-e1", { ...fwd, inherit_reply_to: true }), /inherit_reply_to requires parent_id/);
			await assert.rejects(() => send.execute("ir-e2", { ...fwd, parent_id: "evt_ir_1", inherit_reply_to: true, reply_to_team: "x", reply_to_mode: "queue" }), /cannot be combined with explicit reply_to_\* fields/);
			await assert.rejects(() => send.execute("ir-e3", { ...fwd, parent_id: "evt_unknown", inherit_reply_to: true }), /matching a pending incoming message/);
			assert.equal(published.length, before, "a refused relay must not publish");

			// Without the flag, parent_id alone never attaches a reply_to.
			const r4 = JSON.parse((await send.execute("ir-4", { ...fwd, parent_id: "evt_ir_1" })).content[0].text);
			assert.equal(published.find((p) => p.id === r4.id).reply_to, undefined);
			assert.ok(!("reply_to" in r4));

			// nervebus_reply echoes too, and no_reply when the reply carries it.
			const reply = pi.tools.get("nervebus_reply");
			const a = JSON.parse((await reply.execute("ir-r1", { summary: "done", reply_to_id: "evt_ir_5" })).content[0].text);
			assert.deepEqual([a.kind, a.delivery, a.to_team, a.to_ws, a.to, a.parent_id, a.hop, a.corr_id], ["response", "direct", "team-x", "wx", "px", "evt_ir_5", 1, "c_ir_5"]);
			assert.ok(!("reply_to" in a) && !("no_reply" in a));
			console.log("  ok  send inherit_reply_to (relay keeps requester, fail closed) and result metadata echo");
		},
	);
}

// A relay parent forwarded with inherit_reply_to leaves the pending replies: the final recipient
// answers it. A plain parent_id delegation keeps the parent repliable.
async function testForwardConsumesParent() {
	const ctl = { failNext: false };
	const base = { team: "team-x", ws: "wx", from: "px", kind: "request", delivery: "direct", trace_id: "tr_fw" };
	const msg = (n, summary) => ({ seq: n, ack_token: `fw${n}`, envelope: { ...base, id: `evt_fw_${n}`, corr_id: `c_fw_${n}`, summary } });
	await withJoinedFixture(
		{ ctl, messages: [msg(1, "forward me"), msg(2, "answer me"), msg(3, "delegate from me")] },
		async (pi) => {
			const send = pi.tools.get("nervebus_send");
			const reply = pi.tools.get("nervebus_reply");
			const fwd = { delivery: "direct", to_team: "team-c", to_ws: "wc", to: "pc", summary: "please take over" };
			const parentOf = async (id, params) => JSON.parse((await reply.execute(id, params)).content[0].text).parent_id;

			ctl.failNext = true; // a failed publish keeps the parent pending
			await assert.rejects(() => send.execute("fw-fail", { ...fwd, parent_id: "evt_fw_1", inherit_reply_to: true }));
			await send.execute("fw-ok", { ...fwd, parent_id: "evt_fw_1", inherit_reply_to: true });
			await assert.rejects(
				() => reply.execute("fw-r1", { summary: "too late", reply_to_id: "evt_fw_1" }),
				/Already forwarded Nervebus message evt_fw_1; let the final recipient reply/,
			);
			assert.equal(await parentOf("fw-r2", { summary: "default" }), "evt_fw_2", "a default reply must skip the forwarded parent");

			await send.execute("fw-del", { ...fwd, parent_id: "evt_fw_3" });
			assert.equal(await parentOf("fw-r3", { summary: "back to the requester", reply_to_id: "evt_fw_3" }), "evt_fw_3", "delegating without the flag keeps the parent repliable");

			await assert.rejects(() => send.execute("fw-again", { ...fwd, parent_id: "evt_fw_1", inherit_reply_to: true }), /was already forwarded/);
			await assert.rejects(() => send.execute("fw-done", { ...fwd, parent_id: "evt_fw_2", inherit_reply_to: true }), /was already replied to/);
			console.log("  ok  relay forward consumes the parent (default reply skips it, plain delegation keeps it)");
		},
	);
}

// The text of the incoming message with this id, as the agent sees it.
function incomingContent(sent, id) {
	return sent.map((s) => s.msg.content).find((c) => c.includes(`id=${id}`));
}

// A message with no hop budget left (hop+1 >= max_hops) says so instead of "Reply ONCE", never
// enters the pending replies, and is refused clearly when addressed by id.
async function testHopCeiling() {
	const base = { team: "team-x", ws: "wx", from: "px", kind: "request", delivery: "direct", trace_id: "tr_hc" };
	const msg = (n, extra) => ({ seq: n, ack_token: `hc${n}`, envelope: { ...base, id: `evt_hc_${n}`, corr_id: `c_hc_${n}`, summary: `m${n}`, ...extra } });
	const sent = [];
	await withJoinedFixture(
		{ sent, messages: [msg(1, { hop: 3, max_hops: 4 }), msg(2, { hop: 1, max_hops: 4 }), msg(3, { hop: 7 })] },
		async (pi, published) => {
			const send = pi.tools.get("nervebus_send");
			const reply = pi.tools.get("nervebus_reply");
			const body = (id) => incomingContent(sent, id);
			assert.match(body("evt_hc_1"), /Hop budget reached \(hop=3\/4\): do not call nervebus_reply or forward with parent_id=<id>; any further hop would exceed max_hops\./);
			assert.doesNotMatch(body("evt_hc_1"), /Reply ONCE|reply_to is not the sender|Format:/);
			assert.match(body("evt_hc_3"), /Hop budget reached \(hop=7\/8\)/, "the default budget of 8 counts too");
			assert.match(body("evt_hc_2"), /Reply ONCE/, "a message with budget left keeps the reply guidance");

			const res = JSON.parse((await reply.execute("hc-1", { summary: "default" })).content[0].text);
			assert.equal(res.parent_id, "evt_hc_2", "a default reply must not pick the exhausted messages");
			const fwd = { delivery: "direct", to_team: "team-c", to_ws: "wc", to: "pc", summary: "x" };
			await assert.rejects(() => reply.execute("hc-2", { summary: "x", reply_to_id: "evt_hc_1" }), /Hop budget exhausted for Nervebus message evt_hc_1/);
			await assert.rejects(() => send.execute("hc-3", { ...fwd, parent_id: "evt_hc_1" }), /Hop budget exhausted for Nervebus message evt_hc_1/);
			await assert.rejects(() => send.execute("hc-4", { ...fwd, parent_id: "evt_hc_1", inherit_reply_to: true }), /no hop budget left/);
			await assert.rejects(() => reply.execute("hc-5", { summary: "none left" }), /No pending Nervebus message to reply to/);
			assert.ok(!published.some((p) => p.summary === "x" || p.summary === "none left"), "refused calls must not publish");
			console.log("  ok  hop ceiling (footer note, never pending, explicit refusals)");
		},
	);
}

// inherit_reply_to refuses a no_reply parent, and forwarded and hop-exhausted ids survive a
// same-identity rejoin like the rest of the reply state.
async function testInheritNoReplyCarry() {
	const base = { team: "team-x", ws: "wx", from: "px", kind: "request", delivery: "direct", trace_id: "tr_nc" };
	const msg = (n, extra) => ({ seq: n, ack_token: `nc${n}`, envelope: { ...base, id: `evt_nc_${n}`, corr_id: `c_nc_${n}`, summary: `m${n}`, ...extra } });
	const srv = await serveInboxFixture({ messages: [msg(1, { no_reply: true }), msg(2), msg(3, { hop: 3, max_hops: 4 })], once: true });
	const sent = [];
	const pi = makeMockPi(sent);
	ext(pi);
	const cmd = pi.commands.get("nervebus");
	const notes = [];
	const join = () => cmd.handler(`join team-a pi_a --url=${srv.url}`, makeCtx(notes));
	try {
		await join();
		await waitFor(() => sent.length >= 3);
		const send = pi.tools.get("nervebus_send");
		const reply = pi.tools.get("nervebus_reply");
		const fwd = { delivery: "direct", to_team: "team-c", to_ws: "wc", to: "pc", summary: "please take over", inherit_reply_to: true };
		await assert.rejects(() => send.execute("nc-1", { ...fwd, parent_id: "evt_nc_1" }), /inherit_reply_to cannot forward a no_reply message \(no answer is expected\)/);
		assert.ok(!srv.published.some((p) => p.summary === "please take over"), "a refused relay must not publish");
		await send.execute("nc-2", { ...fwd, parent_id: "evt_nc_2" });

		await join(); // same identity: the state carries over
		await assert.rejects(() => reply.execute("nc-3", { summary: "x", reply_to_id: "evt_nc_2" }), /Already forwarded/);
		await assert.rejects(() => reply.execute("nc-4", { summary: "x", reply_to_id: "evt_nc_3" }), /Hop budget exhausted/);
		await assert.rejects(() => send.execute("nc-5", { ...fwd, parent_id: "evt_nc_1" }), /no_reply/);

		await cmd.handler("leave", makeCtx(notes)); // an explicit leave drops it
		await join();
		await assert.rejects(() => reply.execute("nc-6", { summary: "x", reply_to_id: "evt_nc_2" }), /No pending Nervebus message/);
		console.log("  ok  inherit_reply_to refuses no_reply; forwarded and hop-exhausted ids survive a rejoin");
	} finally {
		await cmd.handler("leave", makeCtx(notes));
		srv.server.closeAllConnections?.();
		srv.server.close();
	}
}

// The Pi side of testdata/client_contract.json, the contract every client runs (the Go CLI in
// cmd/nervebus/client_contract_test.go, DSH in its own suite).
const CONTRACT = JSON.parse(
	readFileSync(new URL("../../testdata/client_contract.json", import.meta.url), "utf8")
		.replaceAll("$CALLER_TEAM", "team-a")
		.replaceAll("$CALLER_WS", "ws-a")
		.replaceAll("$CALLER_AGENT", "pi_a"),
);

// The incoming envelope of a contract case, addressed to the Pi session.
function contractEnvelope(cs) {
	const from = cs.from ?? { team: CONTRACT.sender.team, ws: CONTRACT.sender.ws, agent: CONTRACT.sender.agent };
	const env = { id: "evt_ct_in", kind: "request", delivery: "direct", trace_id: "trc_ct", corr_id: "corr_ct", hop: 1, team: from.team, ws: from.ws, from: from.agent, to_team: "team-a", ...cs.incoming };
	if (env.delivery === "direct") Object.assign(env, { to_ws: "ws-a", to: "pi_a" });
	return env;
}

// replyWith joins a fixture holding the case's message and runs fn(reply tool, published).
async function replyWith(cs, fn) {
	await withJoinedFixture({ messages: [{ seq: 1, ack_token: "ct1", envelope: contractEnvelope(cs) }] }, async (pi, published) => fn(pi.tools.get("nervebus_reply"), published));
}

async function testContractRefusals() {
	for (const cs of CONTRACT.partial_direct_overrides) {
		await replyWith(cs, async (reply, published) => {
			await assert.rejects(() => reply.execute("ct-p", { summary: "x", reply_to_id: "evt_ct_in", ...cs.override }), undefined, `partial override ${cs.name}`);
			assert.equal(published.length, 0, `${cs.name}: nothing may be published`);
			await reply.execute("ct-p2", { summary: "still repliable", reply_to_id: "evt_ct_in" });
			assert.equal(published.length, 1, `${cs.name}: the message stays repliable`);
		});
	}
	for (const cs of CONTRACT.self_direct_reply.refused.filter((c) => !c.applies_to || c.applies_to.includes("pi"))) {
		await replyWith(cs, async (reply, published) => {
			await assert.rejects(() => reply.execute("ct-s", { summary: "x", reply_to_id: "evt_ct_in", ...cs.override }), undefined, cs.name);
			assert.equal(published.length, 0, `${cs.name}: nothing may be published`);
		});
	}
	for (const cs of CONTRACT.self_direct_reply.allowed) {
		await replyWith(cs, async (reply, published) => {
			await reply.execute("ct-a", { summary: "x", reply_to_id: "evt_ct_in", ...cs.override });
			assert.equal(published.length, 1, `${cs.name} must be allowed`);
		});
	}
	await replyWith(CONTRACT.no_reply_refusal, async (reply, published) => {
		await assert.rejects(() => reply.execute("ct-n", { summary: "x", reply_to_id: "evt_ct_in" }));
		assert.equal(published.length, 0, "a no_reply message must not be answered");
	});
}

async function testContractRouting() {
	for (const cs of CONTRACT.reply_routing) {
		await replyWith(cs, async (reply, published) => {
			await reply.execute("ct-r", { summary: "x" });
			const got = published[0];
			for (const [k, want] of Object.entries(cs.expect)) assert.equal(got[k], want, `${cs.name}: ${k}`);
			assert.equal(got.parent_id, "evt_ct_in", `${cs.name}: parent_id`);
		});
	}
}

async function testContractErrors() {
	const ctl = {};
	await withJoinedFixture({ messages: [], once: true, ctl }, async (pi) => {
		const send = pi.tools.get("nervebus_send");
		for (const cs of CONTRACT.http_error_decode) {
			ctl.failNext = true;
			ctl.failBody = cs.body;
			await assert.rejects(
				() => send.execute("ct-e", { delivery: "queue", to_team: "team-b", summary: "x" }),
				(e) => cs.contains.every((s) => e.message.includes(s)) && cs.absent.every((s) => !e.message.includes(s)),
				cs.name,
			);
		}
	});
}

// runScenario plays one relay/hop/carry scenario: incoming messages, then tool-neutral steps.
async function runScenario(sc) {
	const ctl = {};
	const base = { team: "team-x", ws: "wx", from: "px", kind: "request", delivery: "direct", trace_id: "tr_ct" };
	const messages = sc.incoming.map((m, i) => ({ seq: i + 1, ack_token: `sc${i}`, envelope: { ...base, corr_id: `c_${m.id}`, summary: m.id, ...m } }));
	const srv = await serveInboxFixture({ messages, once: true, ctl });
	const sent = [];
	const pi = makeMockPi(sent);
	ext(pi);
	const cmd = pi.commands.get("nervebus");
	const notes = [];
	const join = (agent) => cmd.handler(`join team-a ${agent} --url=${srv.url}`, makeCtx(notes));
	try {
		await join("pi_a");
		await pollUntil(() => messages.every((m) => srv.acks.some((a) => a.ack_token === m.ack_token)), 3000); // every message handled
		await new Promise((r) => setTimeout(r, 40));
		for (const [id, text] of Object.entries(sc.footer_contains ?? {})) assert.ok(incomingContent(sent, id)?.includes(text), `${sc.name}: ${id} must say ${text}`);
		for (const [id, text] of Object.entries(sc.footer_absent ?? {})) assert.ok(!incomingContent(sent, id)?.includes(text), `${sc.name}: ${id} must not say ${text}`);
		for (const step of sc.steps) await playStep(pi, step, { ctl, join, cmd, notes, sc });
	} finally {
		await cmd.handler("leave", makeCtx(notes));
		srv.server.closeAllConnections?.();
		srv.server.close();
	}
}

async function playStep(pi, step, { ctl, join, cmd, notes, sc }) {
	const where = `${sc.name}: ${step.do}`;
	if (step.do === "rejoin") {
		ctl.agent = step.same_identity ? undefined : "pi_other";
		return join(ctl.agent ?? "pi_a");
	}
	const tool = pi.tools.get(step.do === "forward" ? "nervebus_send" : "nervebus_reply");
	const params =
		step.do === "forward"
			? { delivery: "direct", to_team: "team-c", to_ws: "wc", to: "pc", summary: "relay", parent_id: step.parent, inherit_reply_to: step.inherit_reply_to }
			: { summary: "answer", ...(step.reply_to_id ? { reply_to_id: step.reply_to_id } : {}) };
	if (step.expect_error) return assert.rejects(() => tool.execute("sc", params), { message: new RegExp(step.expect_error.replace(/[.*+?^${}()|[\]\\]/g, "\\$&")) }, where);
	const res = JSON.parse((await tool.execute("sc", params)).content[0].text);
	if (step.expect_parent) assert.equal(res.parent_id, step.expect_parent, where);
}

async function testContractScenarios() {
	for (const sc of CONTRACT.plugin_relay_and_hop) await runScenario(sc);
}

async function testClientContract() {
	await testContractRefusals();
	await testContractRouting();
	await testContractErrors();
	await testContractScenarios();
	console.log("  ok  shared client contract (refusals, routing, error decode, relay/hop/carry)");
}

// A reply may be redirected to a third party (for example an APPROVE forwarded to the
// integrator) with an explicit direct route; it stays a response in the same thread.
async function testReplyThirdPartyOverride() {
	const base = { team: "team-b", ws: "wb", from: "pb", kind: "request", delivery: "direct", to_team: "team-a", to_ws: "ws-a", to: "pi_a", trace_id: "tr_tp", hop: 1, max_hops: 4 };
	await withJoinedFixture(
		{
			messages: [
				{ seq: 1, ack_token: "tp1", envelope: { ...base, id: "evt_tp_a", corr_id: "c_tp_a", summary: "review this" } },
				{ seq: 2, ack_token: "tp2", envelope: { ...base, id: "evt_tp_b", corr_id: "c_tp_b", summary: "and this" } },
				{ seq: 3, ack_token: "tp3", envelope: { ...base, id: "evt_tp_nr", corr_id: "c_tp_nr", no_reply: true, summary: "fyi" } },
			],
		},
		async (pi, published) => {
			const reply = pi.tools.get("nervebus_reply");
			const route = { delivery: "direct", to_team: "team-c", to_ws: "wc", to: "pc" };

			await reply.execute("call-tp-ok", { ...route, summary: "third-party approve", reply_to_id: "evt_tp_a", payload: { verdict: "ok" } });
			const fwd = published.find((p) => p.summary === "third-party approve");
			assert.ok(fwd, "third-party reply must publish");
			assert.deepEqual([fwd.kind, fwd.delivery, fwd.to_team, fwd.to_ws, fwd.to], ["response", "direct", "team-c", "wc", "pc"]);
			assert.deepEqual([fwd.trace_id, fwd.corr_id, fwd.parent_id, fwd.hop, fwd.max_hops], ["tr_tp", "c_tp_a", "evt_tp_a", 2, 4]);
			assert.deepEqual(fwd.payload, { verdict: "ok" });
			await assert.rejects(
				() => reply.execute("call-tp-dup", { ...route, summary: "again", reply_to_id: "evt_tp_a" }),
				/Already replied to Nervebus message evt_tp_a/,
			);

			// A partial direct override never takes the missing parts from the request's sender.
			const partial = [{ to_team: "team-c" }, { to: "pc" }, { to_ws: "wc", to: "pc" }, { delivery: "direct" }, { delivery: "direct", to_team: "team-c", to_ws: "wc" }];
			for (const [i, over] of partial.entries()) {
				await assert.rejects(
					() => reply.execute(`call-tp-partial-${i}`, { ...over, summary: "partial", reply_to_id: "evt_tp_b" }),
					/needs to_team, to_ws and to together/,
				);
			}
			assert.ok(!published.some((p) => p.summary === "partial"), "a rejected override must not publish");

			// A refusal before publishing leaves the message repliable, and the default route intact.
			await assert.rejects(
				() => reply.execute("call-tp-self", { delivery: "direct", to_team: "team-a", to_ws: "ws-a", to: "pi_a", summary: "to me", reply_to_id: "evt_tp_b" }),
				/Refusing to reply to myself/,
			);
			assert.ok(!published.some((p) => p.summary === "to me"), "a self-addressed override must not publish");
			await reply.execute("call-tp-default", { summary: "plain answer", reply_to_id: "evt_tp_b" });
			const plain = published.find((p) => p.summary === "plain answer");
			assert.deepEqual([plain.delivery, plain.to_team, plain.to_ws, plain.to, plain.corr_id], ["direct", "team-b", "wb", "pb", "c_tp_b"]);

			// The no_reply guard holds for an overridden route as well.
			await assert.rejects(
				() => reply.execute("call-tp-nr", { ...route, summary: "no way", reply_to_id: "evt_tp_nr" }),
				/marked no_reply/,
			);
			assert.ok(!published.some((p) => p.summary === "no way"), "no_reply must not be answered by override");
		},
	);
	console.log("  ok  reply third-party override (route, thread kept, partial/self/no_reply refused)");
}

async function testNoAuthRejected() {
	// A no-auth bridge (presence_v1 only, auth_enabled=false) is rejected with a clear
	// auth-required error before any /hub/* call.
	const hubPaths = [];
	const noAuth = await serveRaw((req, res) => {
		const path = new URL(req.url, "http://127.0.0.1").pathname;
		if (path.startsWith("/hub/")) hubPaths.push(path);
		if (path === "/healthz") return writeJSON(res, 200, { ok: true });
		if (path === "/api/whoami") {
			return writeJSON(res, 200, { auth_enabled: false, role: "operator", name: "human", team: "", default_ws: "", protocol_version: 1, capabilities: ["presence_v1"] });
		}
		writeJSON(res, 404, {});
	});
	try {
		const notes = [];
		const pi = makeMockPi();
		ext(pi);
		await pi.commands.get("nervebus").handler(`join t a w --url ${noAuth.url}`, makeCtx(notes));
		assert.equal(notes[0].level, "error");
		assert.match(notes[0].msg, /without token authentication/);
		assert.match(notes[0].msg, /-auth-file/);
		await new Promise((r) => setTimeout(r, 100));
		assert.deepEqual(hubPaths, [], "no /hub/* call against a no-auth bridge");
	} finally {
		noAuth.server.close();
	}
	console.log("  ok  no-auth bridge rejected before /hub/join");
}

async function testHubOnly() {
	// A bridge without hub_v2 is rejected; there is no legacy polling fallback.
	let inboxHits = 0;
	const legacy = await serveRaw((req, res) => {
		const path = new URL(req.url, "http://127.0.0.1").pathname;
		if (path === "/healthz") return writeJSON(res, 200, { ok: true });
		if (path === "/api/whoami") return writeJSON(res, 200, { team: "t", default_ws: "w", name: "a", protocol_version: 1 });
		if (path.startsWith("/api/inbox")) inboxHits += 1;
		writeJSON(res, 404, {});
	});
	try {
		const notes = [];
		const pi = makeMockPi();
		ext(pi);
		await pi.commands.get("nervebus").handler(`join t a w --url ${legacy.url}`, makeCtx(notes));
		assert.equal(notes[0].level, "error");
		assert.match(notes[0].msg, /hub_v2/);
		await new Promise((r) => setTimeout(r, 100));
		assert.equal(inboxHits, 0, "no legacy inbox fallback");
	} finally {
		legacy.server.close();
	}

	// A revoked token on the hub stream tears the session down once.
	let streamHits = 0;
	const revoked = await serveRaw((req, res) => {
		const path = new URL(req.url, "http://127.0.0.1").pathname;
		if (path === "/healthz") return writeJSON(res, 200, { ok: true });
		if (path === "/api/whoami") return writeJSON(res, 200, { team: "t", default_ws: "w", name: "a", protocol_version: 1, capabilities: ["hub_v2"] });
		if (path === "/hub/join") return writeJSON(res, 202, { joined: true });
		if (path === "/hub/leave") return writeJSON(res, 200, {});
		if (path === "/hub/agent") {
			streamHits += 1;
			return writeJSON(res, 401, { error: "revoked" });
		}
		writeJSON(res, 404, {});
	});
	try {
		const notes = [];
		const pi = makeMockPi();
		ext(pi);
		await pi.commands.get("nervebus").handler(`join t a w --url ${revoked.url}`, makeCtx(notes));
		await waitFor(() => notes.some((n) => /Left Nervebus/.test(n.msg)));
		assert.equal(notes.filter((n) => n.level === "error" && /auth failed.*disconnecting/.test(n.msg)).length, 1);
		assert.equal(streamHits, 1, "no retry after auth failure");
	} finally {
		revoked.server.closeAllConnections?.();
		revoked.server.close();
	}

	const src = readFileSync(new URL("./nervebus.ts", import.meta.url), "utf8");
	for (const gone of ["/api/inbox", "runPollLoop", "deliver_new", "MSGBUS_CONSUMER", "heartbeatIntervalMs", "nextEmptyFloor"]) {
		assert.ok(!src.includes(gone), `legacy path ${gone} must be gone`);
	}
	console.log("  ok  hub-only: non-hub bridge rejected, auth teardown, no legacy code");
}

console.log("Running Pi Nervebus extension tests...");
await testValidationAndProbe();
await testQueueDedupRetry();
await testSharedContractFixtures();
await testReplyGuardrails();
await testConcurrentReplyGuard();
await testPayloadPassthrough();
await testPayloadNormalization();
await testBurstFollowUp();
await testBusySelfHeal();
await testBusySelfHealAgentStartCancels();
await testStatusTool();
await testSendHopPropagation();
await testExpiredMessageSkipped();
await testStartupAutoJoinBackoff();
await testSelfTeamReply();
await testDeliveryCommitAfterEffect();
await testPendingCap();
await testReplyDeliveryGuidance();
await testSeenAfterEarlyReturn();
await testIncomingFooters();
await testBroadcastReplyDirect();
await testNoReply();
await testSendKindInference();
await testIncomingHeaderAndRelay();
await testReplyPreflight();
await testReplyThirdPartyOverride();
await testSendInheritAndEcho();
await testForwardConsumesParent();
await testHopCeiling();
await testInheritNoReplyCarry();
await testClientContract();
await testReplyStateSurvivesRejoin();
await testHubV2Stream();
await testHubDedup();
await testHubDedupTail();
await testHubBlankLines();
await testHubOnly();
await testNoAuthRejected();
console.log("PASS: integrations/pi/nervebus.test.mjs");
