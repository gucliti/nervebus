// Automated regression test suite for integrations/pi/nervebus.ts.
// Runs against real loopback HTTP servers using Pi's bundled jiti loader.
// Run: node integrations/pi/nervebus.test.mjs (or `make test-pi`).

import assert from "node:assert/strict";
import { readdirSync, readFileSync } from "node:fs";
import http from "node:http";
import { homedir } from "node:os";
import { join } from "node:path";
import { pathToFileURL } from "node:url";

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

function serve(handler) {
	return new Promise((resolve) => {
		const s = http.createServer(handler);
		s.listen(0, "127.0.0.1", () => resolve({ server: s, url: `http://127.0.0.1:${s.address().port}` }));
	});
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
				const shouldFailOnce = parsed.summary === "retry test" || parsed.event_type === "leave";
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

		await new Promise((r) => setTimeout(r, 200));
		assert.equal(sent.length, 2, `expected 2 unique wakeups, got ${sent.length}`);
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
		const leaveEvt = published.find((p) => p.event_type === "leave");
		assert.ok(leaveEvt, "expected leave event to succeed on retry");
		assert.equal(postIds.filter((id) => id === leaveEvt.id).length, 2, "expected leave to retry once with same id");
		console.log("  ok  canonical url, dedup, FIFO replies & retry idempotency");
	} finally {
		good.server.closeAllConnections?.();
		good.server.close();
	}
}

async function testReconnectAndAuthTeardown() {
	let down = false;
	let pollMode = "ok";
	let eventMode = "ok";
	let healthCalls = 0;
	let rejoinMs = -1;
	let recoveredAt = 0;
	const openReqs = new Set();

	const srv = await serve((req, res) => {
		if (req.url === "/healthz") {
			healthCalls++;
			if (down) {
				res.writeHead(503);
				return res.end("down");
			}
			res.writeHead(200);
			return res.end(JSON.stringify({ ok: true }));
		}
		if (req.url === "/api/whoami") {
			res.writeHead(200);
			return res.end(JSON.stringify({ team: "team-a", default_ws: "ws-a", name: "pi_a", protocol_version: 99 }));
		}
		if (req.url === "/api/events") {
			if (eventMode === "500") {
				res.writeHead(500);
				return res.end("evt boom");
			}
			let body = "";
			req.on("data", (c) => (body += c));
			req.on("end", () => {
				const ev = JSON.parse(body);
				if (ev.summary === "pi interactive session online") assert.equal(ev.event_type, "join");
				if (ev.summary === "pi session left") assert.equal(ev.event_type, "leave");
				if (ev.summary === "pi interactive session reconnected") {
					assert.equal(ev.event_type, "rejoin");
					rejoinMs = Date.now() - recoveredAt;
				}
				res.writeHead(200);
				res.end(JSON.stringify({ id: "e1", seq: 1 }));
			});
			return;
		}
		if (req.url?.startsWith("/api/inbox")) {
			if (down) {
				res.writeHead(503);
				return res.end("down");
			}
			if (pollMode === "401") {
				res.writeHead(401);
				return res.end("revoked");
			}
			openReqs.add(res);
			const t = setTimeout(() => {
				openReqs.delete(res);
				res.writeHead(200);
				res.end(JSON.stringify({ messages: [] }));
			}, 25000);
			res.on("close", () => {
				clearTimeout(t);
				openReqs.delete(res);
			});
			return;
		}
		res.writeHead(404);
		res.end();
	});

	try {
		const notes = [];
		const pi = makeMockPi();
		ext(pi);
		await pi.commands.get("nervebus").handler(`join team-a pi_a --url=${srv.url}`, makeCtx(notes));
		const initialHealth = healthCalls;
		await new Promise((r) => setTimeout(r, 80));
		assert.equal(healthCalls, initialHealth, "steady state must make zero /healthz calls");

		// Simulate emitState failure flipping healthy -> false (after 2 publish retries: ~750ms)
		eventMode = "500";
		pi.handlers.get("agent_start")({}, makeCtx(notes));
		await new Promise((r) => setTimeout(r, 1050));
		const st = [];
		await pi.commands.get("nervebus").handler("status", makeCtx(st));
		assert.match(st[0].msg, /reconnecting: HTTP 500/);
		eventMode = "ok";

		// Drop active long-polls and recover quickly despite 25s long-poll
		down = true;
		for (const r of openReqs) {
			r.writeHead(503);
			r.end("context canceled");
		}
		openReqs.clear();
		await new Promise((r) => setTimeout(r, 150));
		recoveredAt = Date.now();
		down = false;
		await new Promise((r) => setTimeout(r, 1500));
		assert.ok(rejoinMs >= 0 && rejoinMs < 1500, `expected fast rejoin <1500ms, got ${rejoinMs}ms`);

		// 401 triggers single guarded auth teardown with "Left Nervebus" notice
		pollMode = "401";
		for (const r of openReqs) {
			r.writeHead(401);
			r.end("revoked");
		}
		openReqs.clear();
		await new Promise((r) => setTimeout(r, 200));
		const authErrors = notes.filter((n) => n.level === "error" && /auth failed.*disconnecting/.test(n.msg));
		assert.equal(authErrors.length, 1, `expected exactly 1 auth error, got ${authErrors.length}`);
		assert.ok(notes.some((n) => /Left Nervebus/.test(n.msg)));
		const after = [];
		await pi.commands.get("nervebus").handler("status", makeCtx(after));
		assert.match(after[0].msg, /disconnected/);

		console.log(`  ok  fast rejoin (${rejoinMs}ms, steady /healthz=0) & single 401 teardown`);
	} finally {
		srv.server.closeAllConnections?.();
		srv.server.close();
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
	assert.equal(apiContract.inbox_auto_ack.messages[0].ack_token, undefined);
	assert.equal(apiContract.inbox_manual_ack.messages[0].envelope.received_at, undefined);
	assert.equal(apiContract.sse_envelope.received_at, "2026-12-22T15:00:00.050Z");

	let inboxPulls = 0;
	let ackCalls = 0;
	const posted = [];
	const srv = await serve((req, res) => {
		if (req.url === "/healthz") {
			return res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(apiContract.health));
		}
		if (req.url === "/api/whoami") {
			return res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(apiContract.whoami));
		}
		if (req.url.startsWith("/api/inbox/ack")) {
			ackCalls++;
			return res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(apiContract.inbox_ack));
		}
		if (req.url.startsWith("/api/inbox")) {
			inboxPulls++;
			const body =
				inboxPulls === 1
					? {
							...apiContract.inbox_manual_ack,
							messages: envContract
								.filter((e) => e.kind !== "event" && e.state !== "pending_review")
								.map((e, i) => ({ seq: i + 1, subject: "agents.inbox.team-a.request", num_delivered: 1, ack_token: `tok_${i}`, envelope: e })),
						}
					: inboxPulls === 2
						? apiContract.inbox_auto_ack
						: { consumer: "inb_contract", max_deliver: 5, messages: [] };
			res.writeHead(200, { "Content-Type": "application/json" }).end(JSON.stringify(body));
			return;
		}
		if (req.url === "/api/events" && req.method === "POST") {
			let raw = "";
			req.on("data", (c) => (raw += c));
			req.on("end", () => {
				posted.push(JSON.parse(raw));
				res.writeHead(202, { "Content-Type": "application/json" }).end(JSON.stringify(apiContract.publish));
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
		await new Promise((r) => setTimeout(r, 150));
		assert.ok(sent.length >= 4, `expected contract envelopes woken (got ${sent.length})`);
		assert.ok(sent.some((m) => m.msg.content.includes("refs: https://intranet.local/specs/orders-v2.yaml")));
		assert.ok(ackCalls >= 1, "expected manual-ack fixture envelopes acked");
		await pi.commands.get("nervebus").handler("leave", makeCtx(notes));
		assert.ok(posted.some((p) => p.event_type === "leave"));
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
		await new Promise((r) => setTimeout(r, 250));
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

async function testConcurrentReplyGuard() {
	const published = [];
	let concurrentMessagesDelivered = false;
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
		if (req.url?.startsWith("/api/inbox?team=") && !concurrentMessagesDelivered) {
			concurrentMessagesDelivered = true;
			return res.writeHead(200, { "Content-Type": "application/json" }).end(
				JSON.stringify({
					messages: [{ seq: 1, ack_token: "cr1", envelope: { id: "evt_concurrent_1", team: "team-x", ws: "wx", from: "px", kind: "request", corr_id: "cr1", summary: "concurrent one" } }],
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
				// Delay to keep the first call in-flight while the second races.
				setTimeout(() => {
					published.push(parsed);
					res.writeHead(202, { "Content-Type": "application/json" }).end(
						JSON.stringify({ id: parsed.id, subject: "agents.inbox.team-a.request", seq: published.length }),
					);
				}, 200);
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
		await new Promise((r) => setTimeout(r, 250));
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

// optional payload passthrough on nervebus_send + nervebus_reply.
async function testPayloadPassthrough() {
	const published = [];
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
		if (req.url?.startsWith("/api/inbox?team=")) {
			return res.writeHead(200, { "Content-Type": "application/json" }).end(
				JSON.stringify({
					messages: [
						{ seq: 1, ack_token: "p1", envelope: { id: "evt_payload_src", team: "team-b", ws: "wb", from: "pb", kind: "request", corr_id: "cp1", summary: "needs data" } },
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
				published.push(JSON.parse(body));
				res.writeHead(202, { "Content-Type": "application/json" }).end(
					JSON.stringify({ id: "evt_x", subject: "agents.inbox.team-a.request", seq: published.length }),
				);
			});
			return;
		}
		res.writeHead(404).end();
	});

	try {
		const pi = makeMockPi();
		ext(pi);
		await pi.commands.get("nervebus").handler(`join team-a pi_a --url=${srv.url}`, makeCtx([]));
		await new Promise((r) => setTimeout(r, 250));

		// send with payload -> published envelope carries it.
		await pi.tools.get("nervebus_send").execute("call-payload-send", {
			to_team: "team-b",
			summary: "with payload",
			payload: { rows: [1, 2, 3], note: "structured" },
		});
		const sent = published.find((p) => p.summary === "with payload");
		assert.ok(sent, "send with payload must publish");
		assert.deepEqual(sent.payload, { rows: [1, 2, 3], note: "structured" });

		// send without payload -> key omitted (not null/undefined in JSON).
		await pi.tools.get("nervebus_send").execute("call-payload-none", {
			to_team: "team-b",
			summary: "no payload",
		});
		const noPayload = published.find((p) => p.summary === "no payload");
		assert.ok(noPayload, "send without payload must publish");
		assert.ok(!("payload" in noPayload), "payload key must be omitted when unset");

		// reply with payload -> published response carries it.
		await pi.tools.get("nervebus_reply").execute("call-payload-reply", {
			summary: "reply with payload",
			payload: { verdict: "ok" },
		});
		const replied = published.find((p) => p.summary === "reply with payload");
		assert.ok(replied, "reply with payload must publish");
		assert.equal(replied.kind, "response");
		assert.deepEqual(replied.payload, { verdict: "ok" });

		// Stop the background long-poll so the process can exit (other tests do the same).
		await pi.commands.get("nervebus").handler("leave", makeCtx([]));

		console.log("  ok  payload passthrough (send + reply, omitted when unset)");
	} finally {
		srv.server.closeAllConnections?.();
		srv.server.close();
	}
}

console.log("Running Pi Nervebus extension tests...");
await testValidationAndProbe();
await testQueueDedupRetry();
await testReconnectAndAuthTeardown();
await testSharedContractFixtures();
await testReplyGuardrails();
await testConcurrentReplyGuard();
await testPayloadPassthrough();
console.log("PASS: integrations/pi/nervebus.test.mjs");
