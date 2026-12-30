// Drives the built Board in blood-browser over raw CDP. Zero dependencies: Node's global
// WebSocket and fetch. Run through scripts/smoke-board.sh, which owns the throwaway stack.
import fs from 'node:fs';

const BASE = process.env.SMOKE_BASE;
const CDP = process.env.SMOKE_CDP;
const AUTH_FILE = process.env.SMOKE_AUTH_FILE;
const OPERATOR_TOKEN = 'nb_smoke_op';
const AGENT_TOKEN = 'nb_smoke_agent';

const results = [];
function check(name, ok, evidence = '') {
  results.push(ok);
  console.log(`${ok ? 'PASS' : 'FAIL'} ${name}${evidence ? ` | ${evidence}` : ''}`);
}
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// --- minimal CDP client -----------------------------------------------------------------
const version = await (await fetch(`${CDP}/json/version`)).json();
const ws = new WebSocket(version.webSocketDebuggerUrl);
await new Promise((res, rej) => {
  ws.onopen = res;
  ws.onerror = () => rej(new Error('cdp websocket failed'));
});
let nextId = 0;
const pending = new Map();
const listeners = [];
ws.onmessage = (m) => {
  const msg = JSON.parse(m.data);
  if (msg.id !== undefined) {
    const p = pending.get(msg.id);
    pending.delete(msg.id);
    if (p) (msg.error ? p.rej(new Error(`${msg.error.message}`)) : p.res(msg.result));
  } else {
    listeners.forEach((fn) => fn(msg));
  }
};
const send = (method, params = {}, sessionId) =>
  new Promise((res, rej) => {
    const id = ++nextId;
    pending.set(id, { res, rej });
    ws.send(JSON.stringify({ id, method, params, ...(sessionId ? { sessionId } : {}) }));
  });

const { targetId } = await send('Target.createTarget', { url: 'about:blank' });
const { sessionId } = await send('Target.attachToTarget', { targetId, flatten: true });
const cdp = (method, params) => send(method, params, sessionId);

// Network log: every /api request and response status the page makes.
const requests = [];
const responses = [];
listeners.push((msg) => {
  if (msg.sessionId !== sessionId) return;
  if (msg.method === 'Network.requestWillBeSent') {
    const u = new URL(msg.params.request.url);
    if (u.pathname.startsWith('/api')) requests.push(`${msg.params.request.method} ${u.pathname}`);
  }
  if (msg.method === 'Network.responseReceived') {
    const u = new URL(msg.params.response.url);
    if (u.pathname.startsWith('/api')) responses.push({ path: u.pathname, status: msg.params.response.status });
  }
});
await cdp('Page.enable');
await cdp('Runtime.enable');
await cdp('Network.enable');

async function evaluate(expression) {
  const r = await cdp('Runtime.evaluate', { expression, returnByValue: true, awaitPromise: true });
  if (r.exceptionDetails) throw new Error(`page eval failed: ${r.exceptionDetails.text}`);
  return r.result.value;
}
const bodyText = () => evaluate('document.body.innerText');
async function waitFor(desc, fn, timeout = 8000) {
  const end = Date.now() + timeout;
  while (Date.now() < end) {
    if (await fn()) return true;
    await sleep(50);
  }
  console.log(`  (timed out waiting for ${desc})`);
  return false;
}
const active = () => evaluate('({tag: document.activeElement?.tagName, type: document.activeElement?.type})');

// Clicks the center of the first element matching a page-side finder, with real mouse events.
async function clickWhere(finder) {
  const box = await evaluate(`(() => { const el = (${finder})(); if (!el) return null;
    el.scrollIntoView({block: 'center'}); const r = el.getBoundingClientRect();
    return { x: r.left + r.width / 2, y: r.top + r.height / 2 }; })()`);
  if (!box) throw new Error(`nothing to click for ${finder}`);
  for (const type of ['mouseMoved', 'mousePressed', 'mouseReleased']) {
    await cdp('Input.dispatchMouseEvent', { type, x: box.x, y: box.y, button: 'left', clickCount: 1 });
  }
}
const elementWithText = (tag, text) =>
  `() => [...document.querySelectorAll(${JSON.stringify(tag)})].find(e => e.innerText && e.innerText.trim().startsWith(${JSON.stringify(text)}))`;
const buttonInRow = (label, row) =>
  `() => [...document.querySelectorAll('button')].find(b => b.innerText.trim() === ${JSON.stringify(label)} && b.closest('.p-4') && b.closest('.p-4').innerText.includes(${JSON.stringify(row)}))`;
async function typeText(text) {
  for (const ch of text) {
    await cdp('Input.dispatchKeyEvent', { type: 'keyDown', text: ch, key: ch });
    await cdp('Input.dispatchKeyEvent', { type: 'keyUp', key: ch });
    await sleep(15);
  }
}
async function setToken(tok) {
  await clickWhere(`() => document.querySelector('input[type=password]')`);
  await evaluate(`(() => { const i = document.querySelector('input[type=password]'); i.select(); })()`);
  await cdp('Input.dispatchKeyEvent', { type: 'keyDown', key: 'Backspace', windowsVirtualKeyCode: 8 });
  await cdp('Input.dispatchKeyEvent', { type: 'keyUp', key: 'Backspace', windowsVirtualKeyCode: 8 });
  await typeText(tok);
}
const post = (tok, body) =>
  fetch(`${BASE}/api/events`, { method: 'POST', headers: { 'content-type': 'application/json', authorization: `Bearer ${tok}` }, body: JSON.stringify(body) }).then((r) => r.status);
const draft = (id, summary) => ({ id, team: 'team-a', to_team: 'team-b', ws: 'ws', from: 'smoke_agent', kind: 'artifact', artifact_type: 'spec', state: 'pending_review', summary, delivery: 'queue' });
const dataRoutes = () => requests.filter((r) => /\/api\/(stream|presence|reviews|history|delivery)/.test(r));

try {
  // 1. LoginShell: focus and draft survive debounce, a failed check and Retry; fail closed.
  await cdp('Page.navigate', { url: `${BASE}/` });
  await waitFor('login input', async () => evaluate(`!!document.querySelector('input[type=password]')`));
  await clickWhere(`() => document.querySelector('input[type=password]')`);
  await typeText('nb_bad_token');
  const input = () => evaluate(`document.querySelector('input[type=password]').value`);
  let a = await active();
  check('1a focus and draft held while typing', a.tag === 'INPUT' && (await input()) === 'nb_bad_token', `${JSON.stringify(a)}`);
  await waitFor('identity error', async () => /Identity check failed/.test(await bodyText()));
  a = await active();
  check('1b error shown, focus and draft kept', a.tag === 'INPUT' && (await input()) === 'nb_bad_token', `${JSON.stringify(a)}`);
  await clickWhere(elementWithText('button', 'Retry'));
  await sleep(500);
  check('1c Retry keeps the draft and the error', (await input()) === 'nb_bad_token' && /Identity check failed/.test(await bodyText()));
  check('1d no data route requested with a bad token', dataRoutes().length === 0, dataRoutes().join(','));

  console.log('seed drafts', await post(AGENT_TOKEN, draft('evt_smoke_approve', 'draft to approve')), await post(AGENT_TOKEN, draft('evt_smoke_reject', 'draft to reject')), await post(AGENT_TOKEN, draft('evt_smoke_withdraw', 'draft to withdraw')));
  console.log('seed request', await post(AGENT_TOKEN, { id: 'evt_smoke_req', team: 'team-a', to_team: 'team-b', ws: 'ws', from: 'smoke_agent', kind: 'request', summary: 'smoke request', delivery: 'queue' }));

  await setToken(OPERATOR_TOKEN);
  check('1e operator token reaches the Board', await waitFor('board', async () => /Event Stream/.test(await bodyText())));

  // 2. L2 Review Gate: Approve and Reject by real clicks.
  await clickWhere(elementWithText('button', 'L2 Review Gate'));
  await waitFor('review rows', async () => /draft to approve/.test(await bodyText()));
  await clickWhere(buttonInRow('Approve & Forward', 'draft to approve'));
  const approved = await waitFor('approve response', async () => responses.some((r) => /evt_smoke_approve\/approve$/.test(r.path) && r.status === 202));
  check('2a Approve sends POST .../approve and gets 202', approved);
  check('2b queue shows the draft APPROVED', await waitFor('APPROVED', async () => /APPROVED/.test(await bodyText())));
  await clickWhere(buttonInRow('Reject', 'draft to reject'));
  await clickWhere(`() => document.querySelector('input[placeholder^="Revision feedback"]')`);
  await typeText('needs work');
  await clickWhere(elementWithText('button', 'Send'));
  const rejected = await waitFor('reject response', async () => responses.some((r) => /evt_smoke_reject\/reject$/.test(r.path) && r.status === 202));
  check('2c Reject sends POST .../reject with feedback and gets 202', rejected);
  check('2d queue shows the draft REJECTED', await waitFor('REJECTED', async () => /REJECTED/.test(await bodyText())));

  await waitFor('withdraw row', async () => /draft to withdraw/.test(await bodyText()));
  await clickWhere(buttonInRow('Withdraw', 'draft to withdraw'));
  const withdrawn = await waitFor('withdraw response', async () => responses.some((r) => /evt_smoke_withdraw$/.test(r.path) && r.status === 200));
  check('2e Withdraw sends DELETE .../evt_smoke_withdraw and gets 200', withdrawn);
  check('2f queue shows the draft withdrawn with its withdrawn by metadata', await waitFor('withdrawn by', async () => /withdrawn by \S+/.test(await bodyText())));
  check('2g Withdraw published no rejection', !requests.some((r) => /evt_smoke_withdraw\/reject/.test(r)) && !responses.some((r) => /evt_smoke_withdraw\/(reject|approve)$/.test(r.path)));

  // 3. SSE: a live event arrives; a revoked token ends the stream with a 401 on reconnect.
  check('3a /api/stream opened with 200', responses.some((r) => r.path === '/api/stream' && r.status === 200));
  await clickWhere(elementWithText('button', 'Event Stream'));
  await post(AGENT_TOKEN, { id: 'evt_smoke_live', team: 'team-a', to_team: 'team-b', ws: 'ws', from: 'smoke_agent', kind: 'request', summary: 'live marker zzlive', delivery: 'queue' });
  check('3b a live event appears without reload', await waitFor('live event', async () => /zzlive/.test(await bodyText()), 5000));

  // 4. DeliveryRow: one fetch on select, one more per Refresh, no polling.
  await clickWhere(`() => [...document.querySelectorAll('*')].filter(e => e.children.length === 0 && /smoke request/.test(e.textContent)).pop()`);
  const loaded = await waitFor('delivery row', async () => /Delivery\s*\n?.*unowned/s.test(await bodyText()));
  check('4a selecting an event shows its delivery receipt', loaded);
  const fetches = () => requests.filter((r) => r === 'GET /api/delivery/evt_smoke_req').length;
  check('4b exactly one delivery request so far', fetches() === 1, `${fetches()}`);
  await clickWhere(elementWithText('button', 'Refresh'));
  await waitFor('refresh fetch', async () => fetches() === 2);
  await sleep(1500);
  check('4c Refresh fetches once more and nothing polls', fetches() === 2, `${fetches()}`);

  // 3c. Revoke the operator token: the bridge ends the stream, the reconnect is refused.
  const before = responses.filter((r) => r.path === '/api/stream' && r.status === 401).length;
  const entries = JSON.parse(fs.readFileSync(AUTH_FILE, 'utf8')).filter((e) => e.name !== 'smoke_op');
  fs.writeFileSync(AUTH_FILE, JSON.stringify(entries), { mode: 0o600 });
  const kicked = await waitFor('401 after revoke', async () => responses.filter((r) => r.path === '/api/stream' && r.status === 401).length > before, 12000);
  check('3c a revoked token gets 401 on reconnect', kicked);
  check('3d the Board shows the auth failure', await waitFor('auth failed', async () => /auth failed/i.test(await bodyText())));
} catch (err) {
  check('smoke run completed', false, String(err.message || err));
}
ws.close();
const failed = results.filter((ok) => !ok).length;
console.log(`smoke-board: ${results.length - failed}/${results.length} checks passed`);
process.exit(failed === 0 ? 0 : 1);
