// Regression tests for the DeepSeek Harness Nervebus Host plugin.
// Run: node integrations/dsh/nervebus.test.mjs

import assert from 'node:assert/strict'
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs'
import { tmpdir } from 'node:os'
import { join } from 'node:path'
import http from 'node:http'

import { apply } from './index.js'

// The DSH side of testdata/client_contract.json, the shared contract every client runs (the Go
// CLI in cmd/nervebus/client_contract_test.go and Pi in its own suite).
const CONTRACT = JSON.parse(
  readFileSync(new URL('../../testdata/client_contract.json', import.meta.url), 'utf8')
    .replaceAll('$CALLER_TEAM', 'team-a')
    .replaceAll('$CALLER_WS', 'ws-a')
    .replaceAll('$CALLER_AGENT', 'dsh_test'),
)

// The plugin waits a fixed 250/500ms between publish retries and 1000ms before a hub
// reconnect or auto-join retry. fastTimers() makes exactly those delays fire at once for the
// section that calls it, and restore() (call it in that section's finally) puts the original
// setTimeout/clearTimeout back, so no other wait in the file is ever altered. Sections do
// not nest. holdRetry keeps the 1000ms timer pending (cancellable through clearTimeout) so a
// test can decide when "a second later" happens; holdPublish does the same for 250/500ms.
function fastTimers() {
  const origSetTimeout = globalThis.setTimeout
  const origClearTimeout = globalThis.clearTimeout
  const fast = { holdRetry: false, holdPublish: false, held: [] }
  globalThis.setTimeout = (fn, ms, ...args) => {
    if (ms !== 250 && ms !== 500 && ms !== 1000) return origSetTimeout(fn, ms, ...args)
    if ((fast.holdRetry && ms === 1000) || (fast.holdPublish && ms !== 1000)) {
      const timer = { run: () => fn(...args), cancelled: false }
      timer.unref = timer.ref = () => timer // the plugin unrefs its retry timers
      fast.held.push(timer)
      return timer
    }
    return origSetTimeout(fn, 0, ...args)
  }
  globalThis.clearTimeout = (timer) => {
    if (timer && typeof timer === 'object' && 'cancelled' in timer) timer.cancelled = true
    else origClearTimeout(timer)
  }
  // release lets held timers elapse until promise settles.
  fast.release = async (promise) => {
    let settled = false
    void promise.finally(() => {
      settled = true
    })
    while (!settled) {
      for (const timer of fast.held.splice(0)) if (!timer.cancelled) timer.run()
      await new Promise((resolve) => origSetTimeout(resolve, 20))
    }
  }
  fast.restore = () => {
    globalThis.setTimeout = origSetTimeout
    globalThis.clearTimeout = origClearTimeout
  }
  return fast
}

const dedupDir = mkdtempSync(join(tmpdir(), 'nervebus-dsh-dedup-'))
process.env.MSGBUS_DEDUP_DIR = dedupDir
process.once('exit', () => {
  try {
    rmSync(dedupDir, { recursive: true, force: true })
  } catch {
    // Best-effort test cleanup.
  }
})

// shimServer wraps a request/response style mock bridge so the hub-only plugin can talk to
// it: whoami gains hub_v2, /hub/join and /hub/leave succeed, /hub/ack is replayed to the
// mock as POST /api/inbox/ack {ack_token}, and /hub/agent turns the mock's GET /api/inbox
// replies (team and direct queries) into ndjson frames. The plugin never calls /api/inbox.
function shimServer(handler) {
  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1')
    const base = `http://${req.headers.host}`
    if (url.pathname === '/hub/join') {
      server.hubJoins.push(Date.now())
      return res.writeHead(202, { 'Content-Type': 'application/json' }).end('{"joined":true}')
    }
    if (url.pathname === '/hub/leave') {
      server.hubLeaves.push(Date.now())
      return res.writeHead(200, { 'Content-Type': 'application/json' }).end('{"left":true}')
    }
    if (url.pathname === '/hub/ack') {
      const ids = JSON.parse((await readBody(req)) || '[]')
      for (const id of ids) {
        await fetch(`${base}/api/inbox/ack`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ ack_token: id, action: 'ack' }),
        }).catch(() => {})
      }
      return res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify(ids))
    }
    if (url.pathname === '/hub/agent') {
      server.hubStreams.push(Date.now())
      res.writeHead(200, { 'Content-Type': 'application/x-ndjson' })
      res.flushHeaders?.()
      let closed = false
      res.on('close', () => { closed = true })
      void (async () => {
        const who = await fetch(`${base}/api/whoami`).then((r) => r.json()).catch(() => ({}))
        let seq = 0
        while (!closed) {
          const queries = [
            `team=${who.team}&consumer=team`,
            `ws=${who.default_ws}&agent=${who.name}&agent_team=${who.team}`,
          ]
          for (const q of queries) {
            if (closed) return
            try {
              const r = await fetch(`${base}/api/inbox?${q}&max=5&wait=1s&auto_ack=false`, { signal: AbortSignal.timeout(2_000) })
              const body = await r.json().catch(() => ({}))
              for (const m of body.messages ?? []) {
                seq += 1
                res.write(JSON.stringify({ seq: m.seq ?? seq, kind: 'q', id: m.ack_token, num_delivered: m.num_delivered ?? 1, env: m.envelope }) + '\n')
              }
            } catch {
              // mock closed or slow: retry below
            }
          }
          await new Promise((r) => setTimeout(r, 100))
        }
      })()
      return
    }
    if (url.pathname === '/api/whoami') {
      const end = res.end.bind(res)
      res.end = (chunk, ...rest) => {
        try {
          const j = JSON.parse(chunk)
          if (j && typeof j === 'object' && !j.error) j.capabilities = ['hub_v2']
          chunk = JSON.stringify(j)
        } catch {
          // not JSON: pass through
        }
        return end(chunk, ...rest)
      }
    }
    return handler(req, res)
  })
  server.hubJoins = []
  server.hubStreams = []
  server.hubLeaves = []
  return server
}

function createMockCtx(agent) {
  const tools = new Map()
  const commands = new Map()
  const handlers = new Map()
  const disposers = []
  const logs = []
  const subscribeEvent = (event, handler) => {
    dataOf(handlers, event).push(handler)
    return () => {}
  }
  const ctx = {
    tools: {
      register(tool) {
        tools.set(tool.name, tool)
        return () => tools.delete(tool.name)
      },
    },
    commands: {
      register(definition) {
        commands.set(definition.name, definition)
        return () => commands.delete(definition.name)
      },
    },
    on: subscribeEvent,
    effect(callback) {
      const dispose = callback()
      if (typeof dispose === 'function') disposers.push(dispose)
      return () => {}
    },
    agents: {
      list: () => (agent ? [agent] : []),
      get: (id) => (agent?.id === id ? agent : undefined),
    },
    logger: {
      info: (...args) => logs.push(['info', ...args]),
      warn: (...args) => logs.push(['warn', ...args]),
      error: (...args) => logs.push(['error', ...args]),
    },
    emit(event, payload) {
      for (const handler of handlers.get(event) ?? []) handler(payload)
    },
    dispose() {
      for (const dispose of disposers.splice(0)) dispose()
    },
    toolsMap: tools,
    commandsMap: commands,
    logs,
  }
  return ctx
}

function dataOf(map, key) {
  if (!map.has(key)) map.set(key, [])
  return map.get(key)
}

function makeAgent(id = 'session-1') {
  const followups = []
  const agent = {
    id,
    status: 'idle',
    session: { id, header: { origin: 'chat', delegationDepth: 0 } },
    followup(message) {
      followups.push(message)
    },
    inject() {},
  }
  return { agent, followups }
}

function readBody(req) {
  return new Promise((resolve, reject) => {
    let raw = ''
    req.on('data', (chunk) => {
      raw += chunk
    })
    req.on('end', () => resolve(raw))
    req.on('error', reject)
  })
}

async function handleMockEventPost(req, res, events, state) {
  const body = JSON.parse(await readBody(req))
  if (body.event_type === 'leave' && state.leaveDelayMs > 0) await new Promise((r) => setTimeout(r, state.leaveDelayMs))
  if (state.failSummary && body.summary === state.failSummary && state.failSummaryRemaining > 0) {
    state.failSummaryRemaining -= 1
    res.writeHead(state.failStatus, { 'Content-Type': 'application/json' })
    res.end(state.failBody ?? JSON.stringify({ error: 'temporary' }))
    return
  }
  const finish = () => {
    if (res.destroyed || res.writableEnded) return
    events.push(body)
    const seq = events.length
    res.writeHead(202, { 'Content-Type': 'application/json' })
    res.end(JSON.stringify({ id: body.id, subject: 'agents.inbox.team-a.request', seq, duplicate: false }))
  }
  if (state.staleGen !== undefined && body.event_type === 'heartbeat' && body.presence_gen !== state.staleGen) {
    events.push({ ...body, __rejected: true })
    res.writeHead(400, { 'Content-Type': 'application/json' })
    res.end(JSON.stringify({ error: `stale presence lease for ${body.id}` }))
    return
  }
  if (state.publishDelayMs > 0) setTimeout(finish, state.publishDelayMs)
  else finish()
}

async function startServer(options = {}) {
  const events = []
  const acks = []
  const inboxRequests = []
  const teamCalls = new Map()
  const open = new Set()
  const state = {
    failSummary: options.failSummary,
    failSummaryRemaining: options.failSummaryRemaining ?? 0,
    failStatus: options.failStatus ?? 503,
    failBody: options.failBody,
    whoami: options.whoami ?? { team: 'team-a', default_ws: 'ws-a', name: 'dsh_test' },
    publishDelayMs: options.publishDelayMs ?? 0,
    leaveDelayMs: options.leaveDelayMs ?? 0,
    staleGen: options.staleGen,
  }
  let whoamiCalls = 0
  let healthFailures = options.healthFailures ?? 0
  const messageTeam = options.messageTeam ?? 'team-a'
  const messageKind = options.messageKind ?? 'request'
  const messageSummary = options.messageSummary ?? 'first'
  const messageReplyTo = options.messageReplyTo
  const messageHops = options.messageHops ?? {}
  const messagePayload = options.messagePayload
  const messageExtra = options.messageExtra ?? {}
  const laterMessages = options.laterMessages ?? []
  const messages = options.messages
  const server = shimServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1')
    if (url.pathname === '/healthz') {
      if (healthFailures > 0) {
        healthFailures -= 1
        res.writeHead(503, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({ ok: false, nats: 'reconnecting' }))
        return
      }
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end(JSON.stringify({ ok: true, protocol_version: 1, bridge_version: 'test' }))
      return
    }
    if (url.pathname === '/api/whoami') {
      if (++whoamiCalls === 1 && options.firstWhoamiDelayMs > 0) await new Promise((r) => setTimeout(r, options.firstWhoamiDelayMs))
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end(JSON.stringify({ ...state.whoami, protocol_version: 1, bridge_version: 'test' }))
      return
    }
    if (url.pathname === '/api/events' && req.method === 'POST') {
      await handleMockEventPost(req, res, events, state)
      return
    }
    if (url.pathname === '/api/inbox/ack' && req.method === 'POST') {
      acks.push(JSON.parse(await readBody(req)))
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end(JSON.stringify({ ok: true }))
      return
    }
    if (url.pathname === '/api/inbox') {
      inboxRequests.push(url)
      const team = url.searchParams.get('team')
      if (team) {
        const count = (teamCalls.get(team) ?? 0) + 1
        teamCalls.set(team, count)
        if (messages) {
          if (count === 1 && messages.length > 0) {
            res.writeHead(200, { 'Content-Type': 'application/json' })
            res.end(JSON.stringify({ messages }))
            return
          }
        } else if (team === messageTeam && count === 1) {
          const envelope = {
            id: 'evt_msg_1',
            team: 'team-x',
            ws: 'ws-x',
            from: 'px',
            kind: messageKind,
            corr_id: 'c1',
            trace_id: 't1',
            summary: messageSummary,
            ...(messageReplyTo ? { reply_to: messageReplyTo } : {}),
            ...messageHops,
            ...messageExtra,
            ...(messagePayload !== undefined ? { payload: messagePayload } : {}),
          }
          res.writeHead(200, { 'Content-Type': 'application/json' })
          res.end(JSON.stringify({
            messages: [
              { seq: 1, ack_token: 'a1', envelope },
              { seq: 1, ack_token: 'a1-dup', envelope },
            ],
          }))
          return
        }
      }
      if (!messages && team && team === messageTeam && laterMessages.length > 0 && teamCalls.get(team) === 2) {
        res.writeHead(200, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({ messages: laterMessages }))
        return
      }
      const timer = setTimeout(() => {
        if (res.destroyed) return
        open.delete(res)
        res.writeHead(200, { 'Content-Type': 'application/json' })
        res.end(JSON.stringify({ messages: [] }))
      }, 150)
      open.add(res)
      res.on('close', () => {
        clearTimeout(timer)
        open.delete(res)
      })
      return
    }
    res.writeHead(404)
    res.end()
  })
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  const address = server.address()
  return {
    server,
    state,
    url: `http://127.0.0.1:${address.port}`,
    events,
    acks,
    inboxRequests,
    hubJoins: server.hubJoins,
    hubStreams: server.hubStreams,
    hubLeaves: server.hubLeaves,
    inflight: () => open.size,
    close: async () => {
      for (const res of open) res.destroy()
      server.closeAllConnections?.()
      await new Promise((resolve) => server.close(resolve))
    },
  }
}

async function waitFor(predicate, timeoutMs = 5_000) {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    if (predicate()) return
    await new Promise((resolve) => setTimeout(resolve, 20))
  }
  assert.fail('timed out waiting for condition')
}

// Legacy inbox response fixtures. They used to live in internal/api/testdata/api_contract.json
// until the bridge inbox API was removed; the hub shim below still replays /api/inbox mocks
// as hub frames, so the contract test keeps them locally.
const legacyInbox = {
  inbox_ack: { ok: true, action: 'ack', consumer: 'inb_6_team-b_default' },
  inbox_manual_ack: { consumer: 'inb_6_team-b_default', max_deliver: 5, messages: [] },
  inbox_auto_ack: {
    consumer: 'inb_6_team-b_auto',
    max_deliver: 5,
    messages: [
      {
        seq: 11,
        subject: 'agents.inbox.team-b.request',
        num_delivered: 1,
        envelope: {
          id: 'evt_2',
          ts: '2026-12-22T15:00:01.000Z',
          schema_version: 2,
          team: 'team-a',
          to_team: 'team-b',
          ws: 'ws_a',
          from: 'pi_a',
          kind: 'request',
          delivery: 'queue',
          summary: 'Auto-acked notice',
        },
      },
    ],
  },
}

async function startContractServer() {
  const envContract = JSON.parse(
    readFileSync(new URL('../../internal/bus/testdata/envelope_contract.json', import.meta.url), 'utf8'),
  )
  const apiContract = JSON.parse(
    readFileSync(new URL('../../internal/api/testdata/api_contract.json', import.meta.url), 'utf8'),
  )
  const events = []
  const acks = []
  const pulls = { team: 0, p2p: 0 }
  const server = shimServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1')
    if (url.pathname === '/healthz') {
      return res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify(apiContract.health))
    }
    if (url.pathname === '/api/whoami') {
      return res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify(apiContract.whoami))
    }
    if (url.pathname === '/api/inbox/ack' && req.method === 'POST') {
      acks.push(JSON.parse(await readBody(req)))
      return res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify(legacyInbox.inbox_ack))
    }
    if (url.pathname === '/api/inbox') {
      // The DSH plugin runs two concurrent poll loops (team inbox + P2P inbox), so route
      // deterministically by inbox type rather than a global pull counter.
      return res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify(contractInboxBody(url, pulls, envContract, legacyInbox)))
    }
    if (url.pathname === '/api/events' && req.method === 'POST') {
      events.push(JSON.parse(await readBody(req)))
      return res.writeHead(202, { 'Content-Type': 'application/json' }).end(JSON.stringify(apiContract.publish))
    }
    res.writeHead(404).end()
  })
  await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
  const address = server.address()
  return {
    server,
    url: `http://127.0.0.1:${address.port}`,
    events,
    acks,
    hubLeaves: server.hubLeaves,
    close: async () => {
      server.closeAllConnections?.()
      await new Promise((resolve) => server.close(resolve))
    },
  }
}

// contractInboxBody returns the /api/inbox response for a contract pull: the first team
// pull yields the manual-ack contract envelopes plus a cross-team reply_to envelope, the
// first P2P pull yields the auto_ack fixture (no ack_token), and later pulls are empty.
function contractInboxBody(url, pulls, envContract, legacyInbox) {
  if (url.searchParams.get('team')) {
    pulls.team += 1
    if (pulls.team === 1) {
      // Cross-team reply_to envelope: reply_to.team (team-z) differs from the connection's
      // team (team-a), so nervebus_reply must set to_team=team-z and omit to.
      const crossTeam = {
        id: 'evt_cross_resp_1',
        ts: '2026-12-22T15:00:07.000Z',
        schema_version: 2,
        trace_id: 'trc_cross_1',
        corr_id: 'c_cross_1',
        team: 'team-a',
        to_team: 'team-z',
        ws: 'ws_a',
        from: 'agent_a',
        kind: 'request',
        delivery: 'queue',
        summary: 'A -> Z cross-team request',
        reply_to: { team: 'team-z', corr_id: 'c_cross_1', mode: 'queue' },
        hop: 0,
        max_hops: 4,
      }
      const manual = envContract
        .filter((e) => e.kind !== 'event' && e.state !== 'pending_review')
        .map((e, i) => ({ seq: i + 1, subject: 'agents.inbox.team-a.request', num_delivered: 1, ack_token: `tok_${i}`, envelope: e }))
      return {
        ...legacyInbox.inbox_manual_ack,
        messages: [...manual, { seq: manual.length + 1, subject: 'agents.inbox.team-a.response', num_delivered: 1, ack_token: 'tok_cross', envelope: crossTeam }],
      }
    }
  } else if (url.searchParams.get('ws')) {
    pulls.p2p += 1
    if (pulls.p2p === 1) return legacyInbox.inbox_auto_ack
  }
  return { consumer: 'inb_contract', max_deliver: 5, messages: [] }
}

const savedEnv = {
  MSGBUS_TOKEN: process.env.MSGBUS_TOKEN,
  MSGBUS_URL: process.env.MSGBUS_URL,
  MSGBUS_TEAM: process.env.MSGBUS_TEAM,
  MSGBUS_WS: process.env.MSGBUS_WS,
  MSGBUS_AGENT: process.env.MSGBUS_AGENT,
  MSGBUS_DSH_AUTOJOIN: process.env.MSGBUS_DSH_AUTOJOIN,
}

function restoreEnv() {
  for (const [key, value] of Object.entries(savedEnv)) {
    if (value === undefined) delete process.env[key]
    else process.env[key] = value
  }
}

try {
  process.env.MSGBUS_TOKEN = 'tok-test'
  delete process.env.MSGBUS_URL
  delete process.env.MSGBUS_TEAM
  delete process.env.MSGBUS_WS
  delete process.env.MSGBUS_AGENT
  process.env.MSGBUS_DSH_AUTOJOIN = '0'

  const stack = await startServer()
  try {
    const { agent, followups } = makeAgent()
    const ctx = createMockCtx(agent)
    apply(ctx)
    assert.deepEqual([...ctx.toolsMap.keys()].sort(), ['nervebus_reply', 'nervebus_send', 'nervebus_state', 'nervebus_status'])
    assert.ok(ctx.commandsMap.has('nervebus'))
    const replyTool = ctx.toolsMap.get('nervebus_reply')
    assert.match(replyTool.description, /OMIT delivery, to_team, to_ws and to/)
    assert.match(replyTool.description, /direct request -> direct reply/)
    assert.match(replyTool.parameters.properties.delivery.description, /^OMIT to mirror the request/)

    const command = ctx.commandsMap.get('nervebus')
    const joined = await command.handler({
      agent,
      rawInput: `join team-a dsh_test ws-a --url ${stack.url}`,
      signal: new AbortController().signal,
    })
    assert.equal(joined.kind, 'success', joined.text)
    assert.match(joined.text, /Joined Nervebus: team-a\/ws-a\/dsh_test/)

    await waitFor(() => followups.length > 0)
    assert.equal(stack.hubJoins.length, 1, 'initial connect must join exactly once')
    assert.equal(followups.length, 1, 'duplicate envelope must not wake twice')
    assert.equal(followups[0].role, 'user')
    assert.equal(followups[0].source.kind, 'nervebus')
    assert.match(followups[0].content[0].text, /\[Nervebus\] from team-x\/ws-x\/px -> you \(team-a\/ws-a\/dsh_test\) \(/)
    await waitFor(() => stack.acks.length >= 2)
    assert.deepEqual(stack.acks.map((entry) => entry.action), ['ack', 'ack'])

    const reply = await ctx.toolsMap.get('nervebus_reply').execute(
      { summary: 'reply-1' },
      { agent, signal: new AbortController().signal },
    )
    assert.ok(reply.id)
    const sent = await ctx.toolsMap.get('nervebus_send').execute(
      { to_team: 'team-z', summary: 'please review' },
      { agent, signal: new AbortController().signal },
    )
    assert.equal(sent.subject, 'agents.inbox.team-a.request')
    const state = await ctx.toolsMap.get('nervebus_state').execute(
      { state: 'working', summary: 'doing work' },
      { agent, signal: new AbortController().signal },
    )
    assert.ok(state.id)

    await waitFor(() => stack.events.some((event) => event.kind === 'response'))
    const response = stack.events.find((event) => event.kind === 'response')
    assert.equal(response.to_team, 'team-x')
    assert.equal(response.corr_id, 'c1')
    assert.equal(response.trace_id, 't1')
    assert.equal(response.hop, 1)
    assert.equal(stack.events.find((event) => event.summary === 'please review').to_team, 'team-z')
    assert.equal(stack.events.find((event) => event.summary === 'doing work').state, 'working')

    const status = await command.handler({ agent, rawInput: 'status', signal: new AbortController().signal })
    assert.equal(status.kind, 'success')
    assert.match(status.text, /Nervebus: team-a\/ws-a\/dsh_test/)
    const left = await command.handler({ agent, rawInput: 'leave', signal: new AbortController().signal })
    assert.equal(left.kind, 'success')
    const disconnected = await command.handler({ agent, rawInput: 'status', signal: new AbortController().signal })
    assert.match(disconnected.text, /disconnected/)
    ctx.dispose()
  } finally {
    await stack.close()
  }

  // optional payload passthrough on nervebus_send + nervebus_reply.
  const payloadStack = await startServer()
  try {
    const { agent, followups: payloadFollowups } = makeAgent('session-payload')
    const pctx = createMockCtx(agent)
    apply(pctx)
    const command = pctx.commandsMap.get('nervebus')
    const joined = await command.handler({
      agent,
      rawInput: `join team-a dsh_payload ws-a --url ${payloadStack.url}`,
      signal: new AbortController().signal,
    })
    assert.equal(joined.kind, 'success', joined.text)
    await waitFor(() => payloadFollowups.length > 0)

    const sent = await pctx.toolsMap.get('nervebus_send').execute(
      { to_team: 'team-z', summary: 'with payload', payload: { rows: [1, 2, 3], note: 'structured' } },
      { agent, signal: new AbortController().signal },
    )
    assert.ok(sent.id)
    const sentEvt = payloadStack.events.find((e) => e.summary === 'with payload')
    assert.deepEqual(sentEvt.payload, { rows: [1, 2, 3], note: 'structured' })

    const sentNone = await pctx.toolsMap.get('nervebus_send').execute(
      { to_team: 'team-z', summary: 'no payload' },
      { agent, signal: new AbortController().signal },
    )
    assert.ok(sentNone.id)
    const noneEvt = payloadStack.events.find((e) => e.summary === 'no payload')
    assert.ok(!('payload' in noneEvt), 'payload key must be omitted when unset')

    const replied = await pctx.toolsMap.get('nervebus_reply').execute(
      { summary: 'reply with payload', payload: { verdict: 'ok' } },
      { agent, signal: new AbortController().signal },
    )
    assert.ok(replied.id)
    const replyEvt = payloadStack.events.find((e) => e.summary === 'reply with payload')
    assert.equal(replyEvt.kind, 'response')
    assert.deepEqual(replyEvt.payload, { verdict: 'ok' })

    console.log('  ok  payload passthrough (send + reply, omitted when unset)')
    pctx.dispose()
  } finally {
    await payloadStack.close()
  }

  // payload normalization: a JSON-encoded string that parses to a plain object is published as
  // that object; a real object, a non-object JSON string, a plain string, a JSON array string
  // and invalid JSON all stay as they are. The reply path normalizes identically.
  {
    const normStack = await startServer()
    try {
      const { agent } = makeAgent('session-norm')
      const nctx = createMockCtx(agent)
      apply(nctx)
      const command = nctx.commandsMap.get('nervebus')
      const joined = await command.handler({
        agent,
        rawInput: `join team-a dsh_norm ws-a --url ${normStack.url}`,
        signal: new AbortController().signal,
      })
      assert.equal(joined.kind, 'success', joined.text)

      const send = (summary, payload) => nctx.toolsMap.get('nervebus_send').execute(
        { to_team: 'team-z', summary, payload },
        { agent, signal: new AbortController().signal },
      )
      const payloadOf = (summary) => normStack.events.find((e) => e.summary === summary).payload

      await send('norm stringified object', '{"a":1,"b":"x"}')
      assert.deepEqual(payloadOf('norm stringified object'), { a: 1, b: 'x' }, 'a JSON object string must be parsed to an object')

      await send('norm real object', { a: 1 })
      assert.deepEqual(payloadOf('norm real object'), { a: 1 }, 'a real object passes through')

      await send('norm json number', '42')
      assert.equal(payloadOf('norm json number'), '42', 'a non-object JSON string stays a string')

      await send('norm plain string', 'hello')
      assert.equal(payloadOf('norm plain string'), 'hello', 'a non-JSON string stays a string')

      await send('norm array string', '[1,2]')
      assert.equal(payloadOf('norm array string'), '[1,2]', 'a JSON array string is not a plain object')

      await send('norm invalid json', '{not json')
      assert.equal(payloadOf('norm invalid json'), '{not json', 'invalid JSON stays a string')

      await send('norm no payload')
      assert.ok(!('payload' in normStack.events.find((e) => e.summary === 'norm no payload')), 'payload stays omitted when unset')

      const nudged = await nctx.toolsMap.get('nervebus_send').execute(
        { to_team: 'team-z', summary: 'norm whitespace object', payload: '  {"a":1}  ' },
        { agent, signal: new AbortController().signal },
      )
      assert.ok(nudged.id)
      assert.deepEqual(payloadOf('norm whitespace object'), { a: 1 }, 'surrounding whitespace is trimmed before parsing')

      await nctx.toolsMap.get('nervebus_reply').execute(
        { summary: 'norm reply object', payload: '{"verdict":"ok"}' },
        { agent, signal: new AbortController().signal },
      )
      assert.deepEqual(payloadOf('norm reply object'), { verdict: 'ok' }, 'the reply path normalizes too')

      console.log('  ok  payload normalization (string object -> object; plain/number/array/invalid/real as-is)')
      nctx.dispose()
    } finally {
      await normStack.close()
    }
  }

  // nervebus_status is a read-only self-status: identity + health, never a token, env value or
  // file path, and a subagent reports the session connection it inherits from its parent.
  {
    const statusStack = await startServer()
    try {
      const { agent } = makeAgent('session-status')
      const sctx = createMockCtx(agent)
      apply(sctx)
      const status = sctx.toolsMap.get('nervebus_status')
      assert.ok(status, 'nervebus_status must be registered')
      assert.deepEqual(status.parameters.properties, {}, 'nervebus_status takes no arguments')

      const before = await status.execute({}, { agent, signal: new AbortController().signal })
      assert.deepEqual(before, { connected: false }, 'a session without a connection reports connected:false')

      const command = sctx.commandsMap.get('nervebus')
      const joined = await command.handler({
        agent,
        rawInput: `join team-a dsh_status ws-a --url ${statusStack.url}`,
        signal: new AbortController().signal,
      })
      assert.equal(joined.kind, 'success', joined.text)

      const after = await status.execute({}, { agent, signal: new AbortController().signal })
      assert.equal(after.connected, true)
      assert.equal(after.team, 'team-a')
      assert.equal(after.ws, 'ws-a')
      // whoami wins over the join argument (the hub binds the token identity), and the mock's
      // default whoami names this agent dsh_test.
      assert.equal(after.agent, 'dsh_test')
      assert.equal(after.url, statusStack.url)
      assert.equal(after.healthy, true)
      assert.equal(typeof after.busy, 'boolean')
      assert.ok(!('last_error' in after), 'last_error is omitted while healthy')

      // The only keys are the documented non-secret ones: no token, env value or file path.
      assert.deepEqual(
        Object.keys(after).sort(),
        ['agent', 'busy', 'connected', 'healthy', 'team', 'url', 'ws'],
        'nervebus_status returns exactly the non-secret fields',
      )
      const text = JSON.stringify(after)
      assert.doesNotMatch(text, /Bearer|MSGBUS_TOKEN|token|dedup|\/tmp\//i, 'the status text must not leak a token, env value or path')

      // A subagent inherits the parent's session connection (same public lookup as the tools).
      const childAgent = {
        id: 'session-status-child',
        status: 'running',
        session: { header: { origin: 'subagent', delegationDepth: 1, parentSession: agent.id } },
      }
      sctx.agents.list = () => [agent, childAgent]
      sctx.agents.get = (id) => (id === agent.id ? agent : id === childAgent.id ? childAgent : undefined)
      const inherited = await status.execute({}, { agent: childAgent, signal: new AbortController().signal })
      assert.equal(inherited.connected, true, 'a subagent inherits the parent session connection')
      assert.equal(inherited.team, 'team-a')
      assert.equal(inherited.agent, 'dsh_test', 'the inherited connection keeps the parent identity')

      console.log('  ok  nervebus_status (disconnected, connected, non-secret fields, subagent inheritance)')
      sctx.dispose()
    } finally {
      await statusStack.close()
    }
  }

  // Reply target guards: unknown ids, publish rollback, manual overrides, and consume-once.
  const guardStack = await startServer({ failSummary: 'rollback reply', failSummaryRemaining: 3 })
  const guardTimers = fastTimers()
  try {
    const { agent, followups } = makeAgent('session-guard')
    const ctx = createMockCtx(agent)
    apply(ctx)
    const command = ctx.commandsMap.get('nervebus')
    const joined = await command.handler({
      agent,
      rawInput: `join team-a dsh_test ws-a --url ${guardStack.url}`,
      signal: new AbortController().signal,
    })
    assert.equal(joined.kind, 'success', joined.text)
    await waitFor(() => followups.length > 0)

    const reply = ctx.toolsMap.get('nervebus_reply')
    const exec = { agent, signal: new AbortController().signal }
    await assert.rejects(
      () => reply.execute({ summary: 'unknown', reply_to_id: 'evt_missing' }, exec),
      /No pending Nervebus message with id evt_missing/,
    )

    const override = {
      summary: 'rollback reply',
      reply_to_id: 'evt_msg_1',
      to_team: 'team-z',
      corr_id: 'corr-override',
    }
    await assert.rejects(() => reply.execute(override, exec), /HTTP 503/)
    assert.equal(
      guardStack.events.filter((event) => event.summary === 'rollback reply').length,
      0,
      'failed publish must not emit an event',
    )

    await reply.execute(override, exec)
    const rollbackEvent = guardStack.events.find((event) => event.summary === 'rollback reply')
    assert.ok(rollbackEvent, 'retry after publish failure must succeed')
    assert.equal(rollbackEvent.to_team, 'team-z')
    assert.equal(rollbackEvent.to, undefined)
    assert.equal(rollbackEvent.to_ws, undefined, 'manual cross-team override must not leak original.ws')
    assert.equal(rollbackEvent.corr_id, 'corr-override')

    await assert.rejects(
      () => reply.execute({ summary: 'duplicate override', reply_to_id: 'evt_msg_1', to_team: 'team-z', corr_id: 'corr-override' }, exec),
      /Already replied to Nervebus message evt_msg_1/,
    )
    await assert.rejects(
      () => reply.execute({ summary: 'no target' }, exec),
      /No pending Nervebus message to reply to/,
    )
    const left = await command.handler({ agent, rawInput: 'leave', signal: new AbortController().signal })
    assert.equal(left.kind, 'success')
    ctx.dispose()
  } finally {
    guardTimers.restore()
    await guardStack.close()
  }

  // Concurrent same-reply_to_id guard: Promise.allSettled on two simultaneous calls with the same
  // reply_to_id must yield fulfilled=1 (the winner), rejected=1 (/Reply already in progress/), only 1
  // event posted (delayed /api/events keeps the first in-flight), and a 3rd call must reject with
  // /Already replied/ (commit ran before inFlight cleared, so zero gap to repliedIds).
  const concurrentStack = await startServer({ publishDelayMs: 200 })
  try {
    const { agent, followups } = makeAgent('session-concurrent')
    const ctx = createMockCtx(agent)
    apply(ctx)
    const command = ctx.commandsMap.get('nervebus')
    const joined = await command.handler({
      agent,
      rawInput: `join team-a dsh_test ws-a --url ${concurrentStack.url}`,
      signal: new AbortController().signal,
    })
    assert.equal(joined.kind, 'success', joined.text)
    await waitFor(() => followups.length > 0)

    const reply = ctx.toolsMap.get('nervebus_reply')
    const exec = { agent, signal: new AbortController().signal }
    const results = await Promise.allSettled([
      reply.execute({ summary: 'concurrent reply', reply_to_id: 'evt_msg_1' }, exec),
      reply.execute({ summary: 'concurrent reply', reply_to_id: 'evt_msg_1' }, exec),
    ])
    assert.equal(results.filter((r) => r.status === 'fulfilled').length, 1, 'expected exactly 1 fulfilled concurrent reply')
    assert.equal(results.filter((r) => r.status === 'rejected').length, 1, 'expected exactly 1 rejected concurrent reply')
    assert.match(String(results.find((r) => r.status === 'rejected').reason), /Reply already in progress/)
    assert.equal(concurrentStack.events.filter((e) => e.summary === 'concurrent reply').length, 1, 'only 1 concurrent reply event must be posted')
    // 3rd sequential call must see Already replied (commit ran before inFlight cleared).
    await assert.rejects(
      () => reply.execute({ summary: 'concurrent reply', reply_to_id: 'evt_msg_1' }, exec),
      /Already replied to Nervebus message evt_msg_1/,
    )
    const left = await command.handler({ agent, rawInput: 'leave', signal: new AbortController().signal })
    assert.equal(left.kind, 'success')
    ctx.dispose()
  } finally {
    await concurrentStack.close()
  }

  // Auto-join from environment: one top-level session only, never side chats or subagents.
  const autoStack = await startServer({ healthFailures: 1 })
  const autoTimers = fastTimers()
  try {
    process.env.MSGBUS_TEAM = 'team-auto'
    process.env.MSGBUS_WS = 'ws-auto'
    process.env.MSGBUS_AGENT = 'dsh_auto'
    process.env.MSGBUS_URL = autoStack.url
    delete process.env.MSGBUS_DSH_AUTOJOIN
    const { agent, followups } = makeAgent('session-auto')
    const ctx = createMockCtx(null)
    ctx.agents.list = () => []
    ctx.agents.get = (id) => (id === agent.id ? agent : undefined)
    apply(ctx)

    const sideAgent = makeAgent('side-1')
    sideAgent.agent.session.header = { origin: 'side', parentSession: agent.id, delegationDepth: 0 }
    ctx.emit('agent/created', { agent: sideAgent.agent, source: 'startup' })
    await new Promise((resolve) => setTimeout(resolve, 80))
    assert.equal(autoStack.hubStreams.length, 0, 'side chats must not auto-join')

    // The first health probe fails; auto-join must retry and then succeed.
    ctx.emit('agent/created', { agent, source: 'startup' })
    await waitFor(() => autoStack.hubStreams.length >= 1)

    const secondSession = makeAgent('session-two')
    ctx.emit('agent/created', { agent: secondSession.agent, source: 'startup' })
    await new Promise((resolve) => setTimeout(resolve, 80))
    assert.equal(
      autoStack.hubStreams.length,
      1,
      'environment auto-join must claim only one top-level session',
    )

    await assert.rejects(
      () => ctx.toolsMap.get('nervebus_send').execute(
        { summary: 'side chat send' },
        { agent: sideAgent.agent, signal: new AbortController().signal },
      ),
      /Not joined to Nervebus/,
      'side chats must not inherit the parent connection',
    )

    const subagentFixture = makeAgent('subagent-1')
    subagentFixture.agent.session.header = { origin: 'subagent', parentSession: agent.id, delegationDepth: 1 }
    ctx.emit('agent/created', { agent: subagentFixture.agent, source: 'startup' })
    await new Promise((resolve) => setTimeout(resolve, 80))
    assert.equal(
      autoStack.hubStreams.length,
      1,
      'subagent sessions must not auto-join',
    )
    await assert.rejects(
      () => ctx.toolsMap.get('nervebus_reply').execute(
        { summary: 'borrowed reply' },
        { agent: subagentFixture.agent, signal: new AbortController().signal },
      ),
      /reply_to_id is required/,
      'subagents must identify their queued message when using a parent connection',
    )
    await assert.rejects(
      () => ctx.toolsMap.get('nervebus_reply').execute(
        { summary: 'borrowed reply', reply_to_id: 'evt_missing' },
        { agent: subagentFixture.agent, signal: new AbortController().signal },
      ),
      /No pending Nervebus message with id evt_missing/,
    )
    await waitFor(() => followups.length > 0)
    const subagentReply = await ctx.toolsMap.get('nervebus_reply').execute(
      { summary: 'subagent reply', reply_to_id: 'evt_msg_1' },
      { agent: subagentFixture.agent, signal: new AbortController().signal },
    )
    assert.ok(subagentReply.id, 'subagent must be able to reply through the parent connection')
    await assert.rejects(
      () => ctx.toolsMap.get('nervebus_reply').execute(
        { summary: 'parent duplicate reply', reply_to_id: 'evt_msg_1' },
        { agent, signal: new AbortController().signal },
      ),
      /Already replied to Nervebus message evt_msg_1/,
      'subagent and parent must share repliedIds',
    )
    ctx.dispose()
  } finally {
    autoTimers.restore()
    await autoStack.close()
  }

  // Shared contract fixtures: mirror integrations/pi/nervebus.test.mjs coverage against
  // internal/bus/testdata/envelope_contract.json and internal/api/testdata/api_contract.json.
  process.env.MSGBUS_DSH_AUTOJOIN = '0'
  delete process.env.MSGBUS_TEAM
  delete process.env.MSGBUS_WS
  delete process.env.MSGBUS_AGENT
  delete process.env.MSGBUS_URL
  const envContract = JSON.parse(
    readFileSync(new URL('../../internal/bus/testdata/envelope_contract.json', import.meta.url), 'utf8'),
  )
  const apiContract = JSON.parse(
    readFileSync(new URL('../../internal/api/testdata/api_contract.json', import.meta.url), 'utf8'),
  )
  assert.ok(envContract.length >= 7)
  assert.equal(apiContract.sse_envelope.received_at, '2026-12-22T15:00:00.050Z')

  const contractStack = await startContractServer()
  try {
    const { agent, followups } = makeAgent('session-contract')
    const ctx = createMockCtx(agent)
    apply(ctx)
    const command = ctx.commandsMap.get('nervebus')
    const joined = await command.handler({
      agent,
      rawInput: `join team-a dsh_test ws-a --url ${contractStack.url}`,
      signal: new AbortController().signal,
    })
    assert.equal(joined.kind, 'success', joined.text)

    // 6 team-inbox manual-ack envelopes + 1 P2P auto-ack envelope (evt_2) wake the session.
    await waitFor(() => followups.length >= 7, 5000)
    assert.ok(
      followups.some((m) => m.content[0].text.includes('refs: https://intranet.local/specs/orders-v2.yaml')),
      'expected a contract envelope with refs to wake the session',
    )

    // (a) auto_ack delivery: the P2P inbox_auto_ack fixture (evt_2) wakes the session
    // with NO ack posted (it carries no ack_token).
    assert.ok(
      followups.some((m) => m.content[0].text.includes('Auto-acked notice')),
      'expected the auto_ack contract envelope (evt_2) to wake the session',
    )

    // (b) reply_to.mode=direct routing: reply to evt_a_to_b_req_1 (hop 0, reply_to
    // team-a/ws_a/agent_a) must route direct to agent_a, preserve trace/corr, and bump hop.
    const reply = await ctx.toolsMap.get('nervebus_reply').execute(
      { summary: 'contract reply', reply_to_id: 'evt_a_to_b_req_1' },
      { agent, signal: new AbortController().signal },
    )
    assert.equal(reply.id, apiContract.publish.id, 'reply output must match apiContract.publish.id')
    assert.equal(reply.subject, apiContract.publish.subject)
    assert.equal(reply.seq, apiContract.publish.seq)
    const replyEvent = contractStack.events.find((e) => e.summary === 'contract reply')
    assert.ok(replyEvent, 'reply event must be posted')
    assert.equal(replyEvent.kind, 'response')
    assert.equal(replyEvent.delivery, 'direct', 'reply_to.mode=direct must be preserved')
    assert.equal(replyEvent.to, 'agent_a', 'reply_to.agent must be preserved')
    assert.equal(replyEvent.to_ws, 'ws_a', 'reply_to.ws must be preserved')
    assert.equal(replyEvent.to_team, 'team-a', 'direct reply carries the target team')
    assert.equal(replyEvent.trace_id, 'trc_chain_1', 'trace_id must be preserved')
    assert.equal(replyEvent.corr_id, 'c_chain_1', 'reply_to.corr_id must be preserved')
    assert.equal(replyEvent.parent_id, 'evt_a_to_b_req_1', 'parent_id must link replied message')
    assert.equal(replyEvent.hop, 1, 'hop must increment from 0 to 1')
    assert.equal(replyEvent.max_hops, 4, 'max_hops must be preserved')

    // (b2) reply_to.mode=queue routing: the reply goes to team-z's work queue and names no
    // agent or workspace.
    const crossReply = await ctx.toolsMap.get('nervebus_reply').execute(
      { summary: 'cross-team reply', reply_to_id: 'evt_cross_resp_1' },
      { agent, signal: new AbortController().signal },
    )
    assert.ok(crossReply.id, 'cross-team reply must publish')
    const crossEvent = contractStack.events.find((e) => e.summary === 'cross-team reply')
    assert.ok(crossEvent, 'cross-team reply event must be posted')
    assert.equal(crossEvent.kind, 'response')
    assert.equal(crossEvent.delivery, 'queue')
    assert.equal(crossEvent.to_team, 'team-z', 'reply_to.team must set to_team')
    assert.equal(crossEvent.to, undefined, 'a queue reply names no agent')
    assert.equal(crossEvent.to_ws, undefined, 'a queue reply names no workspace')
    assert.equal(crossEvent.trace_id, 'trc_cross_1', 'trace_id must be preserved')
    assert.equal(crossEvent.corr_id, 'c_cross_1', 'reply_to.corr_id must be preserved')
    assert.equal(crossEvent.parent_id, 'evt_cross_resp_1', 'cross-team reply must set parent_id')
    assert.equal(crossEvent.hop, 1, 'hop must increment from 0 to 1')
    await assert.rejects(
      () => ctx.toolsMap.get('nervebus_send').execute(
        { to_team: 'team-b', hop: -1, summary: 'bad hop' },
        { agent, signal: new AbortController().signal },
      ),
      /Invalid hop/,
    )

    // (c) nervebus_send / nervebus_state outputs must match apiContract.publish.
    const sent = await ctx.toolsMap.get('nervebus_send').execute(
      { delivery: 'queue', to_team: 'team-b', summary: 'contract send' },
      { agent, signal: new AbortController().signal },
    )
    assert.equal(sent.id, apiContract.publish.id, 'send output must match apiContract.publish.id')
    assert.equal(sent.subject, apiContract.publish.subject)
    assert.equal(sent.seq, apiContract.publish.seq)
    const state = await ctx.toolsMap.get('nervebus_state').execute(
      { state: 'working', summary: 'contract state' },
      { agent, signal: new AbortController().signal },
    )
    assert.equal(state.id, apiContract.publish.id, 'state output must match apiContract.publish.id')
    assert.equal(state.subject, apiContract.publish.subject)

    // Only the 7 team manual-ack envelopes post an ack (6 contract fixtures + the
    // cross-team reply_to request); the auto-ack heartbeat fixture posts none.
    await waitFor(() => contractStack.acks.length >= 7, 5000)
    assert.equal(contractStack.acks.length, 7, 'exactly the manual-ack envelopes must be acked')
    assert.ok(contractStack.acks.every((entry) => entry.action === 'ack'))

    const left = await command.handler({ agent, rawInput: 'leave', signal: new AbortController().signal })
    assert.equal(left.kind, 'success')
    await waitFor(() => contractStack.hubLeaves.length >= 1)
    ctx.dispose()
  } finally {
    await contractStack.close()
  }
  console.log('  ok  shared envelope & api contract fixtures')

  // Verify expired messages (expires_at <= now) are acked without waking the session.
  {
    const acks = []
    let served = false
    const expServer = shimServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1')
      res.setHeader('Content-Type', 'application/json')
      if (url.pathname === '/healthz') {
        res.end(JSON.stringify({ ok: true, protocol_version: 1, bridge_version: 'test' }))
        return
      }
      if (url.pathname === '/api/whoami') {
        res.end(JSON.stringify({ team: 'team-a', default_ws: 'ws-a', name: 'dsh_exp', protocol_version: 1, bridge_version: 'test' }))
        return
      }
      if (url.pathname === '/api/events' && req.method === 'POST') {
        req.resume()
        req.on('end', () => res.end(JSON.stringify({ id: 'evt_ok', subject: 'agents.ws-a.evt.dsh_exp.idle', seq: 1 })))
        return
      }
      if (url.pathname === '/api/inbox/ack' && req.method === 'POST') {
        let body = ''
        req.on('data', (c) => { body += c })
        req.on('end', () => {
          acks.push(JSON.parse(body))
          res.end(JSON.stringify({ ok: true }))
        })
        return
      }
      if (url.pathname === '/api/inbox') {
        if (!served && url.searchParams.get('team') === 'team-a') {
          served = true
          res.end(JSON.stringify({
            consumer: 'c',
            max_deliver: 5,
            messages: [{
              seq: 1,
              subject: 'agents.inbox.team-a.request',
              ack_token: 'exp_dsh_1',
              envelope: {
                id: 'evt_exp_dsh_1',
                team: 'team-b',
                to_team: 'team-a',
                ws: 'ws-b',
                from: 'b',
                kind: 'request',
                expires_at: '2020-01-01T00:00:00Z',
                summary: 'dead task',
              },
            }],
          }))
          return
        }
        res.end(JSON.stringify({ consumer: 'c', max_deliver: 5, messages: [] }))
        return
      }
      res.writeHead(404)
      res.end('{}')
    })
    await new Promise((resolve) => expServer.listen(0, '127.0.0.1', resolve))
    const { port } = expServer.address()
    try {
      const { agent, followups } = makeAgent('session-expired')
      const ctx = createMockCtx(agent)
      apply(ctx)
      const joined = await ctx.commandsMap.get('nervebus').handler({
        agent,
        rawInput: `join team-a dsh_exp ws-a --url http://127.0.0.1:${port}`,
        signal: new AbortController().signal,
      })
      assert.equal(joined.kind, 'success', joined.text)
      await waitFor(() => acks.some((a) => a.ack_token === 'exp_dsh_1'), 5000)
      assert.equal(followups.length, 0, 'expired message must not wake DSH session')
      assert.equal(acks[0].action, 'ack')
      ctx.dispose()
    } finally {
      expServer.closeAllConnections?.()
      await new Promise((resolve) => expServer.close(resolve))
    }
    console.log('  ok  expired message skipped and acked without waking session')
  }

  // Verify reply_to.team === conn.team without agent broadcasts '*' instead of foreign orig.from.
  {
    const published = []
    let served = false
    const rtServer = shimServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1')
      res.setHeader('Content-Type', 'application/json')
      if (url.pathname === '/healthz') {
        return res.end(JSON.stringify({ ok: true, protocol_version: 1, bridge_version: 'test' }))
      }
      if (url.pathname === '/api/whoami') {
        return res.end(JSON.stringify({ team: 'team-b', default_ws: 'ws-b', name: 'dsh_rt', protocol_version: 1, bridge_version: 'test' }))
      }
      if (url.pathname === '/api/events' && req.method === 'POST') {
        let body = ''
        req.on('data', (c) => { body += c })
        req.on('end', () => {
          const parsed = JSON.parse(body)
          published.push(parsed)
          res.end(JSON.stringify({ id: parsed.id, subject: 'agents.ws-b.ws.response', seq: published.length }))
        })
        return
      }
      if (url.pathname === '/api/inbox/ack' && req.method === 'POST') {
        req.resume()
        return req.on('end', () => res.end(JSON.stringify({ ok: true })))
      }
      if (url.pathname === '/api/inbox') {
        if (!served && url.searchParams.get('team') === 'team-b') {
          served = true
          return res.end(JSON.stringify({
            consumer: 'c',
            max_deliver: 5,
            messages: [{
              seq: 1,
              subject: 'agents.inbox.team-b.request',
              ack_token: 'st_dsh_1',
              envelope: {
                id: 'evt_st_dsh_1',
                team: 'team-a',
                to_team: 'team-b',
                ws: 'ws-a',
                from: 'alice',
                kind: 'request',
                delivery: 'queue',
                reply_to: { team: 'team-b', corr_id: 'c_st_dsh', mode: 'queue' },
                summary: 'reply local team',
              },
            }],
          }))
        }
        return res.end(JSON.stringify({ consumer: 'c', max_deliver: 5, messages: [] }))
      }
      res.writeHead(404)
      res.end('{}')
    })
    await new Promise((resolve) => rtServer.listen(0, '127.0.0.1', resolve))
    const { port } = rtServer.address()
    try {
      const { agent, followups } = makeAgent('session-self-rt')
      const ctx = createMockCtx(agent)
      apply(ctx)
      const joined = await ctx.commandsMap.get('nervebus').handler({
        agent,
        rawInput: `join team-b dsh_rt ws-b --url http://127.0.0.1:${port}`,
        signal: new AbortController().signal,
      })
      assert.equal(joined.kind, 'success', joined.text)
      await waitFor(() => followups.length >= 1, 5000)
      await ctx.toolsMap.get('nervebus_reply').execute(
        { summary: 'local queue', reply_to_id: 'evt_st_dsh_1' },
        { agent, signal: new AbortController().signal },
      )
      const rep = published.find((p) => p.summary === 'local queue')
      assert.ok(rep, 'reply must publish')
      assert.equal(rep.delivery, 'queue', 'reply_to.mode=queue must answer the team queue')
      assert.equal(rep.to_team, 'team-b')
      assert.equal(rep.to, undefined, 'a queue reply names no agent')
      assert.equal(rep.corr_id, 'c_st_dsh')
      ctx.dispose()
    } finally {
      rtServer.closeAllConnections?.()
      await new Promise((resolve) => rtServer.close(resolve))
    }
    console.log('  ok  reply_to.mode=queue answers the team work queue')
  }

  // Join generation: only the newest join attempt may install a connection.
  {
    let ctxCommand
    const join = (agent, args, url) => ctxCommand.handler({ agent, rawInput: `join ${args} --url ${url}`, signal: new AbortController().signal })
    // Two concurrent joins with a slow leave of the previous connection leave one set of pollers.
    const genStack = await startServer({ leaveDelayMs: 300 })
    const { agent: genAgent } = makeAgent('session-gen')
    const genCtx = createMockCtx(genAgent)
    try {
      apply(genCtx)
      ctxCommand = genCtx.commandsMap.get('nervebus')
      assert.equal((await join(genAgent, 'team-a dsh_a ws-a', genStack.url)).kind, 'success')
      genStack.hubStreams.length = 0
      await Promise.all([join(genAgent, 'team-a dsh_a ws-a', genStack.url), join(genAgent, 'team-a dsh_a ws-a', genStack.url)])
      assert.equal(genStack.hubStreams.length, 1, 'only the newest concurrent join may install a connection')
      await ctxCommand.handler({ agent: genAgent, rawInput: 'leave', signal: new AbortController().signal })
      await waitFor(() => genStack.inflight() === 0)
      await new Promise((resolve) => setTimeout(resolve, 100))
      assert.equal(genStack.inflight(), 0, 'no orphaned pollers may survive leave')
    } finally {
      genCtx.dispose()
      await genStack.close()
    }

    // An auto-join whose whoami is slow must not replace a manual join that finished first.
    const slowStack = await startServer({ firstWhoamiDelayMs: 400 })
    const { agent: slowAgent } = makeAgent('session-slow')
    const slowCtx = createMockCtx(slowAgent)
    try {
      process.env.MSGBUS_TEAM = 'team-auto'
      process.env.MSGBUS_WS = 'ws-auto'
      process.env.MSGBUS_AGENT = 'dsh_auto'
      process.env.MSGBUS_URL = slowStack.url
      delete process.env.MSGBUS_DSH_AUTOJOIN
      apply(slowCtx)
      ctxCommand = slowCtx.commandsMap.get('nervebus')
      slowCtx.emit('agent/created', { agent: slowAgent, source: 'startup' })
      await new Promise((resolve) => setTimeout(resolve, 50))
      assert.equal((await join(slowAgent, 'team-m dsh_m ws-m', slowStack.url)).kind, 'success')
      await new Promise((resolve) => setTimeout(resolve, 450)) // past the 400ms whoami delay
      assert.equal(slowStack.hubStreams.length, 1, 'stale auto-join must not install a connection')
    } finally {
      process.env.MSGBUS_DSH_AUTOJOIN = '0'
      delete process.env.MSGBUS_TEAM
      delete process.env.MSGBUS_WS
      delete process.env.MSGBUS_AGENT
      delete process.env.MSGBUS_URL
      slowCtx.dispose()
      await slowStack.close()
    }
    console.log('  ok  join generation (concurrent joins, stale auto-join)')

    // Leave must beat any earlier auto-join: in flight (slow whoami) and during a retry delay.
    const leaveCmd = (a, c) => c.commandsMap.get('nervebus').handler({ agent: a, rawInput: 'leave', signal: new AbortController().signal })
    const autoEnv = (url) => {
      process.env.MSGBUS_TEAM = 'team-auto'
      process.env.MSGBUS_WS = 'ws-auto'
      process.env.MSGBUS_AGENT = 'dsh_auto'
      process.env.MSGBUS_URL = url
      delete process.env.MSGBUS_DSH_AUTOJOIN
    }
    const resetEnv = () => {
      process.env.MSGBUS_DSH_AUTOJOIN = '0'
      for (const k of ['MSGBUS_TEAM', 'MSGBUS_WS', 'MSGBUS_AGENT', 'MSGBUS_URL']) delete process.env[k]
    }
    const joinCount = (st) => st.hubStreams.length

    const inflight = await startServer({ firstWhoamiDelayMs: 400 })
    const { agent: inAgent } = makeAgent('session-leave-inflight')
    const inCtx = createMockCtx(inAgent)
    try {
      autoEnv(inflight.url)
      apply(inCtx)
      inCtx.emit('agent/created', { agent: inAgent, source: 'startup' })
      await new Promise((resolve) => setTimeout(resolve, 50))
      await leaveCmd(inAgent, inCtx)
      await new Promise((resolve) => setTimeout(resolve, 450)) // past the 400ms whoami delay
      assert.equal(joinCount(inflight), 0, 'leave during an in-flight auto-join must not end connected')
      // The stale attempt must not block a later auto-join, nor be able to cancel it.
      inCtx.emit('agent/created', { agent: inAgent, source: 'startup' })
      await waitFor(() => joinCount(inflight) === 1)
    } finally {
      resetEnv()
      inCtx.dispose()
      await inflight.close()
    }

    const retry = await startServer({ healthFailures: 1 })
    const { agent: retryAgent } = makeAgent('session-leave-retry')
    const retryCtx = createMockCtx(retryAgent)
    const retryTimers = fastTimers()
    try {
      autoEnv(retry.url)
      apply(retryCtx)
      retryTimers.holdRetry = true
      retryCtx.emit('agent/created', { agent: retryAgent, source: 'startup' })
      await waitFor(() => retryTimers.held.length >= 1)
      await leaveCmd(retryAgent, retryCtx)
      // Let every retry timer that leave did not cancel elapse, as a real second would.
      for (const timer of retryTimers.held) if (!timer.cancelled) timer.run()
      await new Promise((resolve) => setTimeout(resolve, 100))
      assert.equal(joinCount(retry), 0, 'leave during a retry delay must cancel the retry')
    } finally {
      retryTimers.restore()
      resetEnv()
      retryCtx.dispose()
      await retry.close()
    }
    console.log('  ok  leave beats earlier auto-join (in flight, retry delay)')
  }

  // Hops advance only on an explicit relay (parent_id); trace/corr match never inherits.
  {
    const hopStack = await startServer({ messageHops: { hop: 1, max_hops: 3 } })
    const { agent: hopAgent, followups: hopFollowups } = makeAgent('session-hop')
    const hopCtx = createMockCtx(hopAgent)
    try {
      apply(hopCtx)
      const joined = await hopCtx.commandsMap.get('nervebus').handler({
        agent: hopAgent,
        rawInput: `join team-a dsh_hop ws-a --url ${hopStack.url}`,
        signal: new AbortController().signal,
      })
      assert.equal(joined.kind, 'success', joined.text)
      await waitFor(() => hopFollowups.length > 0)
      const sendTool = hopCtx.toolsMap.get('nervebus_send')
      const exec = { agent: hopAgent, signal: new AbortController().signal }
      async function send(args) {
        return sendTool.execute({ to_team: 'team-c', ...args }, exec)
      }
      await send({ trace_id: 't1', corr_id: 'c1', summary: 'loop one' })
      await send({ trace_id: 't1', summary: 'loop two' })
      for (const sum of ['loop one', 'loop two']) {
        const m = hopStack.events.find((e) => e.summary === sum)
        assert.ok(m, `${sum} must publish`)
        assert.equal(m.parent_id, undefined, 'trace match must not attach parent_id')
        assert.equal(m.hop, 0, 'trace match must stay at hop 0')
        assert.equal(m.max_hops, 8, 'trace match must use the default max_hops')
      }
      await send({ trace_id: 't1', parent_id: 'evt_msg_1', max_hops: 10, summary: 'forwarded' })
      const relayed = hopStack.events.find((e) => e.summary === 'forwarded')
      assert.equal(relayed.parent_id, 'evt_msg_1')
      assert.equal(relayed.hop, 2, 'explicit relay must be parent hop+1')
      assert.equal(relayed.max_hops, 3, 'must not exceed parent max_hops')
      await assert.rejects(() => send({ parent_id: 'evt_msg_1', hop: 3, summary: 'doomed' }), /Hop budget exhausted/)
      assert.ok(!hopStack.events.some((e) => e.summary === 'doomed'), 'doomed message must not publish')
    } finally {
      hopCtx.dispose()
      await hopStack.close()
    }
      {
      const rpStack = await startServer({ messageHops: { hop: 2, max_hops: 3 } })
      const { agent: rpAgent, followups: rpFollowups } = makeAgent('session-rp')
      const rpCtx = createMockCtx(rpAgent)
      try {
        apply(rpCtx)
        await rpCtx.commandsMap.get('nervebus').handler({ agent: rpAgent, rawInput: `join team-a dsh_rp ws-a --url ${rpStack.url}`, signal: new AbortController().signal })
        await waitFor(() => rpFollowups.length > 0)
        const replyTool = rpCtx.toolsMap.get('nervebus_reply')
        const rpExec = { agent: rpAgent, signal: new AbortController().signal }
        for (let i = 0; i < 2; i++) {
          await assert.rejects(() => replyTool.execute({ summary: 'doomed reply', reply_to_id: 'evt_msg_1' }, rpExec), /Hop budget exhausted/)
        }
        assert.ok(!rpStack.events.some((e) => e.summary === 'doomed reply'), 'doomed reply must not publish')
      } finally {
        rpCtx.dispose()
        await rpStack.close()
      }
      console.log('  ok  reply preflight (rejected before publish, in-flight released)')
    }
  console.log('  ok  send hop propagation (explicit relay only, clamp, preflight)')
  }

  // Pending-reply cap: an in-flight reply is never evicted, so a failed publish stays retryable;
  // the oldest idle entry is evicted instead, with a warning.
  {
    const laterMessages = Array.from({ length: 64 }, (_, i) => ({
      seq: i + 2,
      ack_token: `late${i}`,
      envelope: { id: `evt_late_${i}`, team: 'team-x', ws: 'ws-x', from: 'px', kind: 'request', corr_id: `cl${i}`, summary: `late ${i}` },
    }))
    const capStack = await startServer({ publishDelayMs: 300, failSummary: 'will fail', failSummaryRemaining: 99, laterMessages })
    const { agent: capAgent, followups: capFollowups } = makeAgent('session-cap')
    const capCtx = createMockCtx(capAgent)
    const capTimers = fastTimers()
    try {
      apply(capCtx)
      const joined = await capCtx.commandsMap.get('nervebus').handler({
        agent: capAgent,
        rawInput: `join team-a dsh_cap ws-a --url ${capStack.url}`,
        signal: new AbortController().signal,
      })
      assert.equal(joined.kind, 'success', joined.text)
      await waitFor(() => capFollowups.length > 0)
      const replyTool = capCtx.toolsMap.get('nervebus_reply')
      const capExec = { agent: capAgent, signal: new AbortController().signal }
      // Keep the failing reply in flight (its retry sleeps held) until the cap is exceeded.
      capTimers.holdPublish = true
      const failing = replyTool.execute({ summary: 'will fail', reply_to_id: 'evt_msg_1' }, capExec).then(() => null, (err) => err)
      await waitFor(() => capFollowups.length >= 65)
      await capTimers.release(failing)
      capTimers.holdPublish = false
      assert.ok(await failing, 'publish failure must reject the reply')
      await replyTool.execute({ summary: 'retry ok', reply_to_id: 'evt_msg_1' }, capExec)
      assert.ok(capStack.events.some((e) => e.summary === 'retry ok'), 'in-flight entry must survive the cap and stay retryable')
      await assert.rejects(() => replyTool.execute({ summary: 'gone', reply_to_id: 'evt_late_0' }, capExec), /No pending Nervebus message/)
      assert.ok(
        capCtx.logs.some(([level, msg]) => level === 'warn' && /evt_late_0/.test(msg) && /queue full/.test(msg)),
        'evicting an unreplied entry must warn',
      )
    } finally {
      capTimers.restore()
      capCtx.dispose()
      await capStack.close()
    }
    console.log('  ok  pending-reply cap (in-flight kept, eviction warned)')
  }

  // Explicit unknown parent_id must not steal hop/max_hops from a different pending trace.
  {
    const unkStack = await startServer({ messageHops: { hop: 1, max_hops: 3 } })
    const { agent: unkAgent, followups: unkFollowups } = makeAgent('session-unk')
    const unkCtx = createMockCtx(unkAgent)
    try {
      apply(unkCtx)
      await unkCtx.commandsMap.get('nervebus').handler({ agent: unkAgent, rawInput: `join team-a dsh_unk ws-a --url ${unkStack.url}`, signal: new AbortController().signal })
      await waitFor(() => unkFollowups.length > 0)
      await unkCtx.toolsMap.get('nervebus_send').execute(
        { to_team: 'team-c', trace_id: 't1', parent_id: 'evt_external_parent', summary: 'explicit parent' },
        { agent: unkAgent, signal: new AbortController().signal },
      )
      const explicit = unkStack.events.find((e) => e.summary === 'explicit parent')
      assert.ok(explicit, 'explicit parent send must publish')
      assert.equal(explicit.parent_id, 'evt_external_parent')
      assert.equal(explicit.hop, 0, 'must not mix hop from an unrelated pending trace')
      assert.equal(explicit.max_hops, undefined, 'must omit max_hops so the bridge inherits the parent budget')
    } finally {
      unkCtx.dispose()
      await unkStack.close()
    }
    console.log('  ok  unknown explicit parent_id keeps hop 0 and no max_hops')
  }

  // Footer guidance matches SKILL.md v1.10: receipts/events never print "Reply ONCE".
  const footerCases = [
    { kind: 'response', expectsReply: false, rt: { team: 'master', corr_id: 'corr_r15_review_done' }, want: 'reply_to=master#corr_r15_review_done' },
    { kind: 'event', expectsReply: false, rt: { team: 'master', ws: 'ws_m', agent: 'agy', corr_id: 'corr_1' }, want: 'reply_to=master/ws_m/agy#corr_1' },
    { kind: 'request', expectsReply: true, rt: { team: 'master', corr_id: 'corr_r15_review_done' }, want: 'reply_to=master#corr_r15_review_done' },
    { kind: 'artifact', expectsReply: true, rt: { team: 'master', ws: 'ws_m', agent: 'agy', corr_id: 'corr_1' }, want: 'reply_to=master/ws_m/agy#corr_1' },
  ]
  for (const { kind, expectsReply, rt, want } of footerCases) {
    const kindStack = await startServer({ messageKind: kind, messageSummary: 'body a\\nb', messageReplyTo: rt, messagePayload: { verdict: 'ok', n: 3 } })
    const { agent: kindAgent, followups: kindFollowups } = makeAgent(`session-ft-${kind}`)
    const kindCtx = createMockCtx(kindAgent)
    try {
      apply(kindCtx)
      const joined = await kindCtx.commandsMap.get('nervebus').handler({
        agent: kindAgent,
        rawInput: `join team-a dsh_test ws-a --url ${kindStack.url}`,
        signal: new AbortController().signal,
      })
      assert.equal(joined.kind, 'success', joined.text)
      await waitFor(() => kindFollowups.length > 0)
      const content = kindFollowups[0].content[0].text
      assert.ok(content.includes(want), `${kind} must render full reply_to (want ${want})`)
      if (expectsReply) {
        assert.match(content, /Reply ONCE/, `${kind} must prompt a reply`)
        assert.match(content, /If the body says no reply is needed \(or is a pure receipt, Rule 8\), do NOT reply/)
        assert.match(content, /do NOT also call nervebus_reply/)
        assert.match(content, /Pass reply_to_id=<the id= value above, evt_\.\.\.>/)
        assert.match(content, /Put structured JSON in the tool's payload argument, never inside summary/)
        assert.match(content, /\(the body wins over this footer\)/)
        assert.match(content, /^Format: `STATUS: <TOKEN> - <headline>`/m)
        assert.match(content, /^\[Nervebus\] from \S+ -> you \(\S+\/\S+\/\S+\) \(/m)
        assert.match(content, /\(TOKEN: APPROVE\|REQUEST_CHANGES\|PASS\|FAIL\|DONE\|BLOCKED\|INFO\); <=12 logical lines/)
        assert.doesNotMatch(content, /review:APPROVE|task:DONE/)
      } else {
        assert.doesNotMatch(content, /Reply ONCE/, `${kind} must not print Reply ONCE`)
        assert.match(content, /do not reply unless the body asks a question or requests work\/a reply \(Rule 8\)/)
        assert.match(content, /^Format \(if replying\): `STATUS: <TOKEN> - <headline>`/m, `${kind} must prefix the Format line once`)
        assert.doesNotMatch(content, /Format \(if replying\): Format:/)
      }
      assert.ok(content.includes('body a\\nb'), 'literal backslash-n in summary must pass through verbatim')
      const lines = content.split('\n')
      const start = lines.indexOf('[received envelope.payload (structured data; do NOT paste it into your summary)]')
      assert.ok(start >= 0 && lines[start + 1] === '{"verdict":"ok","n":3}' && lines[start + 2] === '[end envelope.payload]', `${kind} must label incoming payload as a separate block`)
      assert.ok(!lines.some((l) => l.startsWith('payload: ')), 'no bare payload: line')
    } finally {
      kindCtx.dispose()
      kindStack.server.closeAllConnections?.()
      await new Promise((resolve) => kindStack.server.close(resolve))
    }
  }
  console.log('  ok  incoming footers match Rule 8 per kind')

  // Broadcast replies go direct, -ref keeps kind=request, header shows delivery/hop, relay footer.
  // joinSession joins a mock session as team-a/dsh_test/ws-a against a fresh mock bridge.
  const joinSession = async (name, stackOpts) => {
    const stack = await startServer(stackOpts)
    const { agent, followups } = makeAgent(`session-${name}`)
    const ctx = createMockCtx(agent)
    apply(ctx)
    const joined = await ctx.commandsMap.get('nervebus').handler({
      agent,
      rawInput: `join team-a dsh_test ws-a --url ${stack.url}`,
      signal: new AbortController().signal,
    })
    assert.equal(joined.kind, 'success', joined.text)
    const exec = { agent, signal: new AbortController().signal }
    const close = async () => {
      ctx.dispose()
      stack.server.closeAllConnections?.()
      await new Promise((resolve) => stack.server.close(resolve))
    }
    return { stack, followups, exec, ctx, agent, command: ctx.commandsMap.get('nervebus'), tool: (n) => ctx.toolsMap.get(n), close }
  }

  {
    const runIncoming = async (name, stackOpts, fn) => {
      const session = await joinSession(`w6-${name}`, stackOpts)
      try {
        await waitFor(() => session.followups.length > 0)
        await fn({ stack: session.stack, content: session.followups[0].content[0].text, tool: session.tool, exec: session.exec })
      } finally {
        await session.close()
      }
    }
    const routeOf = (stack, summary) => {
      const e = stack.events.find((ev) => ev.summary === summary)
      return [e.delivery, e.to_team, e.to_ws, e.to]
    }

    await runIncoming('bc', { messageExtra: { delivery: 'broadcast' }, messageHops: { hop: 0, max_hops: 5 } }, async ({ stack, content, tool, exec }) => {
      assert.match(content, /delivery=broadcast hop=0\/5/, 'header must show delivery and a non-default hop budget')
      await tool('nervebus_reply').execute({ summary: 'r-default' }, exec)
      assert.deepEqual(routeOf(stack, 'r-default'), ['direct', 'team-x', 'ws-x', 'px'], 'broadcast request must be answered direct to the sender')
    })
    await runIncoming('bc-override', { messageExtra: { delivery: 'broadcast' } }, async ({ stack, content, tool, exec }) => {
      assert.doesNotMatch(content, /hop=/, 'hop 0 with the default budget stays hidden')
      await tool('nervebus_reply').execute({ summary: 'r-override', delivery: 'broadcast' }, exec)
      assert.deepEqual(routeOf(stack, 'r-override'), ['broadcast', 'team-x', undefined, undefined], 'explicit delivery=broadcast must still work')
    })
    await runIncoming('bc-anon', { messageExtra: { delivery: 'broadcast', ws: undefined, from: undefined } }, async ({ stack, tool, exec }) => {
      await tool('nervebus_reply').execute({ summary: 'r-anon' }, exec)
      assert.deepEqual(routeOf(stack, 'r-anon'), ['queue', 'team-x', undefined, undefined], 'no sender ws/agent falls back to the queue')
    })
    await runIncoming('kind', { messageExtra: { delivery: 'direct' } }, async ({ stack, content, tool, exec }) => {
      assert.match(content, /\(id=evt_msg_1 kind=request .*delivery=direct\)/)
      assert.doesNotMatch(content, /reply_to is not the sender/)
      const send = (summary, extra) => tool('nervebus_send').execute({ to_team: 'team-z', summary, ref: 'https://example.com/a', ...extra }, exec)
      await send('ref only')
      await send('typed', { artifact_type: 'spec' })
      await send('explicit', { kind: 'artifact' })
      const kind = (summary) => stack.events.find((ev) => ev.summary === summary).kind
      assert.equal(kind('ref only'), 'request', 'ref alone must not promote to artifact')
      assert.equal(stack.events.find((ev) => ev.summary === 'ref only').refs?.length, 1, 'ref is still attached')
      assert.equal(kind('typed'), 'artifact')
      assert.equal(kind('explicit'), 'artifact')
    })
    await runIncoming('relay', { messageHops: { hop: 1, max_hops: 8 }, messageReplyTo: { team: 'master', ws: 'wm', agent: 'agy', corr_id: 'c', mode: 'direct' } }, async ({ content }) => {
      assert.match(content, /hop=1\/8/)
      assert.match(content, /reply_to is not the sender: nervebus_reply \(reply_to_id=<id>\) answers reply_to directly; to forward the work instead, call nervebus_send with parent_id=<id>/)
      assert.ok(content.indexOf('reply_to is not the sender') >= 0 && content.indexOf('reply_to is not the sender') < content.indexOf('Reply ONCE'), 'the relay note must come before Reply ONCE')
      assert.match(content, /parent_id=<id> and inherit_reply_to=true/)
    })
    await runIncoming('self-rt', { messageReplyTo: { team: 'team-x', ws: 'ws-x', agent: 'px', corr_id: 'c', mode: 'direct' } }, async ({ content }) => {
      assert.doesNotMatch(content, /reply_to is not the sender/, 'reply_to equal to the sender is not a relay')
    })
    console.log('  ok  broadcast reply direct, ref keeps request, header delivery/hop, relay footer')
  }

  // A direct reply override is all or nothing: the request sender's address is never mixed into
  // another route, a refusal publishes nothing and leaves the message repliable by default, and
  // a full third-party override stays a response in the same thread.
  {
    const hops = { hop: 1, max_hops: 4 }
    const viaReplyTo = { team: 'master', ws: 'wm', agent: 'agy', corr_id: 'c-rt', mode: 'direct' }
    const cases = [
      { name: 'direct', opts: { messageExtra: { delivery: 'direct' }, messageHops: hops }, route: ['direct', 'team-x', 'ws-x', 'px'], corr: 'c1' },
      { name: 'broadcast', opts: { messageExtra: { delivery: 'broadcast' }, messageHops: hops }, route: ['direct', 'team-x', 'ws-x', 'px'], corr: 'c1' },
      { name: 'reply-to', opts: { messageExtra: { delivery: 'queue' }, messageReplyTo: viaReplyTo, messageHops: hops }, route: ['direct', 'master', 'wm', 'agy'], corr: 'c-rt' },
    ]
    const third = { delivery: 'direct', to_team: 'team-c', to_ws: 'wc', to: 'pc' }
    const partials = [{ to_team: 'team-c' }, { to: 'pc' }, { to_ws: 'wc', to: 'pc' }, { delivery: 'direct' }, { delivery: 'direct', to_team: 'team-c', to_ws: 'wc' }]
    const routeOf = (stack, summary) => {
      const e = stack.events.find((ev) => ev.summary === summary)
      return [e.delivery, e.to_team, e.to_ws, e.to]
    }
    const withIncoming = async (name, opts, fn) => {
      const session = await joinSession(`ov-${name}`, opts)
      try {
        await waitFor(() => session.followups.length > 0)
        await fn(session)
      } finally {
        await session.close()
      }
    }
    for (const c of cases) {
      await withIncoming(`${c.name}-refuse`, c.opts, async (session) => {
        const reply = session.tool('nervebus_reply')
        for (const [i, over] of partials.entries()) {
          await assert.rejects(
            () => reply.execute({ summary: `partial ${c.name} ${i}`, reply_to_id: 'evt_msg_1', ...over }, session.exec),
            /needs to_team, to_ws and to together/,
            `${c.name}: partial override ${JSON.stringify(over)} must be refused`,
          )
        }
        await assert.rejects(
          () => reply.execute({ summary: 'to me', reply_to_id: 'evt_msg_1', delivery: 'direct', to_team: 'team-a', to_ws: 'ws-a', to: 'dsh_test' }, session.exec),
          /reply to myself/,
        )
        assert.equal(session.stack.events.filter((e) => /^(partial|to me)/.test(e.summary)).length, 0, `${c.name}: a refused reply must not publish`)
        await reply.execute({ summary: 'default', reply_to_id: 'evt_msg_1' }, session.exec)
        assert.deepEqual(routeOf(session.stack, 'default'), c.route, `${c.name}: the message is still repliable by its default route`)
      })
      await withIncoming(`${c.name}-third`, c.opts, async (session) => {
        const reply = session.tool('nervebus_reply')
        await reply.execute({ ...third, summary: 'third party', reply_to_id: 'evt_msg_1', payload: { verdict: 'ok' } }, session.exec)
        const e = session.stack.events.find((ev) => ev.summary === 'third party')
        assert.deepEqual([e.kind, e.delivery, e.to_team, e.to_ws, e.to], ['response', 'direct', 'team-c', 'wc', 'pc'], `${c.name}: third-party route`)
        assert.deepEqual([e.trace_id, e.corr_id, e.parent_id, e.hop, e.max_hops], ['t1', c.corr, 'evt_msg_1', 2, 4], `${c.name}: the thread is kept`)
        assert.deepEqual(e.payload, { verdict: 'ok' })
        await assert.rejects(() => reply.execute({ ...third, summary: 'again', reply_to_id: 'evt_msg_1' }, session.exec), /Already replied to Nervebus message evt_msg_1/)
      })
    }
    await withIncoming('no-reply', { messageExtra: { delivery: 'direct', no_reply: true } }, async (session) => {
      await assert.rejects(
        () => session.tool('nervebus_reply').execute({ ...third, summary: 'no way', reply_to_id: 'evt_msg_1' }, session.exec),
        /marked no_reply/,
      )
      assert.ok(!session.stack.events.some((e) => e.summary === 'no way'), 'no_reply must not be answered by an override')
    })
    console.log('  ok  reply third-party override (full route, thread kept, partial/self/no_reply refused, default still works)')
  }

  // nervebus_send / nervebus_reply echo the metadata they published, and inherit_reply_to keeps
  // the original requester reachable when a relay is forwarded.
  {
    const fwd = { delivery: 'direct', to_team: 'team-c', to_ws: 'wc', to: 'pc', summary: 'please take over' }
    const withIncoming = async (name, opts, fn) => {
      const session = await joinSession(`ir-${name}`, opts)
      try {
        await waitFor(() => session.followups.length > 0)
        await fn(session)
      } finally {
        await session.close()
      }
    }
    const publishedOf = (session, res) => new Map(session.stack.events.map((e) => [e.id, e])).get(res.id)

    await withIncoming('relay', { messageHops: { hop: 1, max_hops: 6 }, messageReplyTo: { team: 'master', ws: 'wm', agent: 'agy', corr_id: 'c_master', mode: 'direct' } }, async (session) => {
      const send = session.tool('nervebus_send')
      const res = await send.execute({ ...fwd, parent_id: 'evt_msg_1', inherit_reply_to: true }, session.exec)
      const p = publishedOf(session, res)
      assert.deepEqual(p.reply_to, { team: 'master', ws: 'wm', agent: 'agy', corr_id: 'c_master', mode: 'direct' }, 'a relay keeps the request reply_to')
      assert.deepEqual([p.trace_id, p.corr_id, p.parent_id, p.hop, p.max_hops], ['t1', 'c1', 'evt_msg_1', 2, 6])
      assert.deepEqual(
        [res.kind, res.delivery, res.to_team, res.to_ws, res.to, res.trace_id, res.corr_id, res.parent_id, res.hop, res.max_hops],
        ['request', 'direct', 'team-c', 'wc', 'pc', 't1', 'c1', 'evt_msg_1', 2, 6],
        'the result echoes what was published',
      )
      assert.deepEqual(res.reply_to, p.reply_to)
      assert.ok(res.id && res.subject && res.seq !== undefined, 'the original publish fields stay')
      assert.ok(!('no_reply' in res), 'no_reply is echoed only when set')

      // Fail closed before publishing.
      const before = session.stack.events.length
      await assert.rejects(() => send.execute({ ...fwd, inherit_reply_to: true }, session.exec), /inherit_reply_to requires parent_id/)
      await assert.rejects(
        () => send.execute({ ...fwd, parent_id: 'evt_msg_1', inherit_reply_to: true, reply_to_team: 'x', reply_to_mode: 'queue' }, session.exec),
        /cannot be combined with explicit reply_to_\* fields/,
      )
      // reply_to_team without reply_to_mode alone would ask for the mode; with inherit_reply_to it is a conflict.
      await assert.rejects(
        () => send.execute({ ...fwd, parent_id: 'evt_msg_1', inherit_reply_to: true, reply_to_team: 'x' }, session.exec),
        /inherit_reply_to cannot be combined with explicit reply_to_\* fields/,
      )
      await assert.rejects(() => send.execute({ ...fwd, parent_id: 'evt_msg_1', reply_to_team: 'x' }, session.exec), /reply_to_mode is required with reply_to_team/)
      await assert.rejects(() => send.execute({ ...fwd, parent_id: 'evt_unknown', inherit_reply_to: true }, session.exec), /matching a pending incoming message/)
      assert.equal(session.stack.events.length, before, 'a refused relay must not publish')

      // Without the flag, parent_id alone never attaches a reply_to.
      const plain = await send.execute({ ...fwd, parent_id: 'evt_msg_1' }, session.exec)
      assert.equal(publishedOf(session, plain).reply_to, undefined)
      assert.ok(!('reply_to' in plain))
    })
    await withIncoming('direct', {
      messageExtra: { delivery: 'direct' },
      laterMessages: [{
        seq: 2,
        ack_token: 'ir2',
        envelope: { id: 'evt_ir_2', team: 'team-x', ws: 'ws-x', from: 'px', kind: 'request', delivery: 'direct', trace_id: 't1', corr_id: 'c_ir_2', summary: 'answer me' },
      }],
    }, async (session) => {
      const res = await session.tool('nervebus_send').execute({ ...fwd, parent_id: 'evt_msg_1', inherit_reply_to: true }, session.exec)
      assert.deepEqual(res.reply_to, { mode: 'direct', team: 'team-x', ws: 'ws-x', agent: 'px', corr_id: 'c1' }, 'without reply_to the sender becomes the target')
      await waitFor(() => session.followups.length >= 2)
      const answer = await session.tool('nervebus_reply').execute({ summary: 'done', reply_to_id: 'evt_ir_2' }, session.exec)
      assert.deepEqual([answer.kind, answer.delivery, answer.to_team, answer.to_ws, answer.to, answer.parent_id, answer.hop, answer.corr_id], ['response', 'direct', 'team-x', 'ws-x', 'px', 'evt_ir_2', 1, 'c_ir_2'])
      assert.ok(!('reply_to' in answer) && !('no_reply' in answer))
    })
    await withIncoming('queue', { messageExtra: { delivery: 'queue' } }, async (session) => {
      const res = await session.tool('nervebus_send').execute({ ...fwd, parent_id: 'evt_msg_1', inherit_reply_to: true }, session.exec)
      assert.deepEqual(res.reply_to, { mode: 'queue', team: 'team-x', corr_id: 'c1' })
      assert.ok(!('ws' in publishedOf(session, res).reply_to) && !('agent' in publishedOf(session, res).reply_to), 'a queue reply_to carries no ws or agent')
    })
    console.log('  ok  send inherit_reply_to (relay keeps requester, fail closed) and result metadata echo')
  }

  // A relay parent forwarded with inherit_reply_to leaves the pending replies: the final recipient
  // answers it. A plain parent_id delegation keeps the parent repliable.
  {
    const base = { team: 'team-x', ws: 'ws-x', from: 'px', kind: 'request', delivery: 'direct', trace_id: 'tr_fw' }
    const laterMessages = [
      { seq: 2, ack_token: 'fw2', envelope: { ...base, id: 'evt_fw_2', corr_id: 'c_fw_2', summary: 'answer me' } },
      { seq: 3, ack_token: 'fw3', envelope: { ...base, id: 'evt_fw_3', corr_id: 'c_fw_3', summary: 'delegate from me' } },
    ]
    const session = await joinSession('fw', {
      messageSummary: 'forward me',
      messageExtra: { delivery: 'direct' },
      laterMessages,
      failSummary: 'please take over',
      failSummaryRemaining: 3,
    })
    const timers = fastTimers()
    try {
      await waitFor(() => session.followups.length >= 3)
      const send = session.tool('nervebus_send')
      const reply = session.tool('nervebus_reply')
      const fwd = { delivery: 'direct', to_team: 'team-c', to_ws: 'wc', to: 'pc', summary: 'please take over' }

      // A failed publish keeps the parent pending (the retry below can still forward it).
      await assert.rejects(() => send.execute({ ...fwd, parent_id: 'evt_msg_1', inherit_reply_to: true }, session.exec), /HTTP 503/)
      await send.execute({ ...fwd, parent_id: 'evt_msg_1', inherit_reply_to: true }, session.exec)
      await assert.rejects(
        () => reply.execute({ summary: 'too late', reply_to_id: 'evt_msg_1' }, session.exec),
        /Already forwarded Nervebus message evt_msg_1; let the final recipient reply/,
      )
      const r2 = await reply.execute({ summary: 'default' }, session.exec)
      assert.equal(r2.parent_id, 'evt_fw_2', 'a default reply must skip the forwarded parent')

      await send.execute({ ...fwd, parent_id: 'evt_fw_3' }, session.exec)
      const r3 = await reply.execute({ summary: 'back to the requester', reply_to_id: 'evt_fw_3' }, session.exec)
      assert.equal(r3.parent_id, 'evt_fw_3', 'delegating without the flag keeps the parent repliable')

      await assert.rejects(() => send.execute({ ...fwd, parent_id: 'evt_msg_1', inherit_reply_to: true }, session.exec), /was already forwarded/)
      await assert.rejects(() => send.execute({ ...fwd, parent_id: 'evt_fw_2', inherit_reply_to: true }, session.exec), /was already replied to/)
    } finally {
      timers.restore()
      await session.close()
    }
    console.log('  ok  relay forward consumes the parent (default reply skips it, plain delegation keeps it)')
  }

  // A message with no hop budget left (hop+1 >= max_hops) says so instead of "Reply ONCE", never
  // enters the pending replies, and is refused clearly when addressed by id.
  {
    const base = { team: 'team-x', ws: 'ws-x', from: 'px', kind: 'request', delivery: 'direct', trace_id: 'tr_hc' }
    const laterMessages = [
      { seq: 2, ack_token: 'hc2', envelope: { ...base, id: 'evt_hc_2', corr_id: 'c_hc_2', summary: 'm2', hop: 1, max_hops: 4 } },
      { seq: 3, ack_token: 'hc3', envelope: { ...base, id: 'evt_hc_3', corr_id: 'c_hc_3', summary: 'm3', hop: 7, max_hops: 8 } },
    ]
    const session = await joinSession('hc', {
      messageSummary: 'm1',
      messageExtra: { delivery: 'direct' },
      messageHops: { hop: 3, max_hops: 4 },
      laterMessages,
    })
    try {
      await waitFor(() => session.followups.length >= 3)
      const contentOf = (id) => session.followups.map((m) => m.content[0].text).find((c) => c.includes(`id=${id} `))
      assert.match(contentOf('evt_msg_1'), /Hop budget reached \(hop=3\/4\): do not call nervebus_reply or forward with parent_id=<id>; any further hop would exceed max_hops\./)
      assert.doesNotMatch(contentOf('evt_msg_1'), /Reply ONCE|reply_to is not the sender|Format:/)
      assert.match(contentOf('evt_hc_3'), /Hop budget reached \(hop=7\/8\)/, 'the default budget of 8 counts too')
      assert.match(contentOf('evt_hc_2'), /Reply ONCE/, 'a message with budget left keeps the reply guidance')

      const send = session.tool('nervebus_send')
      const reply = session.tool('nervebus_reply')
      const res = await reply.execute({ summary: 'default' }, session.exec)
      assert.equal(res.parent_id, 'evt_hc_2', 'a default reply must not pick the exhausted messages')
      const fwd = { delivery: 'direct', to_team: 'team-c', to_ws: 'wc', to: 'pc', summary: 'x' }
      await assert.rejects(() => reply.execute({ summary: 'x', reply_to_id: 'evt_msg_1' }, session.exec), /Hop budget exhausted for Nervebus message evt_msg_1/)
      await assert.rejects(() => send.execute({ ...fwd, parent_id: 'evt_msg_1' }, session.exec), /Hop budget exhausted for Nervebus message evt_msg_1/)
      await assert.rejects(() => send.execute({ ...fwd, parent_id: 'evt_msg_1', inherit_reply_to: true }, session.exec), /no hop budget left/)
      await assert.rejects(() => reply.execute({ summary: 'none left' }, session.exec), /No pending Nervebus message to reply to/)
      assert.ok(!session.stack.events.some((e) => e.summary === 'x' || e.summary === 'none left'), 'refused calls must not publish')
    } finally {
      await session.close()
    }
    console.log('  ok  hop ceiling (footer note, never pending, explicit refusals)')
  }

  // inherit_reply_to refuses a no_reply parent, and forwarded and hop-exhausted ids survive a
  // same-identity rejoin like the rest of the reply state; an explicit leave drops them.
  {
    const base = { team: 'team-x', ws: 'ws-x', from: 'px', kind: 'request', delivery: 'direct', trace_id: 'tr_nc' }
    const laterMessages = [
      { seq: 2, ack_token: 'nc2', envelope: { ...base, id: 'evt_nc_2', corr_id: 'c_nc_2', summary: 'm2' } },
      { seq: 3, ack_token: 'nc3', envelope: { ...base, id: 'evt_nc_3', corr_id: 'c_nc_3', summary: 'm3', hop: 3, max_hops: 4 } },
    ]
    const session = await joinSession('nc', {
      messageSummary: 'm1',
      messageExtra: { delivery: 'direct', no_reply: true },
      laterMessages,
    })
    try {
      await waitFor(() => session.followups.length >= 3)
      const send = session.tool('nervebus_send')
      const reply = session.tool('nervebus_reply')
      const fwd = { delivery: 'direct', to_team: 'team-c', to_ws: 'wc', to: 'pc', summary: 'please take over', inherit_reply_to: true }
      await assert.rejects(() => send.execute({ ...fwd, parent_id: 'evt_msg_1' }, session.exec), /inherit_reply_to cannot forward a no_reply message \(no answer is expected\)/)
      assert.ok(!session.stack.events.some((e) => e.summary === 'please take over'), 'a refused relay must not publish')
      await send.execute({ ...fwd, parent_id: 'evt_nc_2' }, session.exec)

      const join = () => session.command.handler({
        agent: session.agent,
        rawInput: `join team-a dsh_test ws-a --url ${session.stack.url}`,
        signal: new AbortController().signal,
      })
      const joined = await join() // same identity: the state carries over
      assert.equal(joined.kind, 'success', joined.text)
      await assert.rejects(() => reply.execute({ summary: 'x', reply_to_id: 'evt_nc_2' }, session.exec), /Already forwarded/)
      await assert.rejects(() => reply.execute({ summary: 'x', reply_to_id: 'evt_nc_3' }, session.exec), /Hop budget exhausted/)
      await assert.rejects(() => send.execute({ ...fwd, parent_id: 'evt_msg_1' }, session.exec), /no_reply/)

      await session.command.handler({ agent: session.agent, rawInput: 'leave', signal: new AbortController().signal })
      const rejoined = await join()
      assert.equal(rejoined.kind, 'success', rejoined.text)
      await assert.rejects(() => reply.execute({ summary: 'x', reply_to_id: 'evt_nc_2' }, session.exec), /No pending Nervebus message/)
    } finally {
      await session.close()
    }
    console.log('  ok  inherit_reply_to refuses no_reply; forwarded and hop-exhausted ids survive a rejoin')
  }

  // A bridge error body {"error":"..."} reaches the model as plain text (the \u003e escape is
  // decoded, the JSON wrapper dropped); any other body is shown as received.
  {
    const session = await joinSession('he', { failSummary: 'fail probe', failSummaryRemaining: 3, failStatus: 400 })
    try {
      const send = session.tool('nervebus_send')
      const fail = (body) => {
        session.stack.state.failBody = body
        return send.execute({ delivery: 'queue', to_team: 'team-b', summary: 'fail probe' }, session.exec)
      }
      await assert.rejects(
        () => fail('{"error":"hop limit exceeded (hop 4 \\u003e= max_hops 4)"}'),
        (err) => err.message.includes('HTTP 400: hop limit exceeded (hop 4 >= max_hops 4)')
          && !err.message.includes('\\u003e')
          && !err.message.includes('{"error"'),
      )
      await assert.rejects(() => fail('{"error":"a","detail":"b"}'), /HTTP 400: \{"error":"a","detail":"b"\}/)
      await assert.rejects(() => fail('plain text'), /HTTP 400: plain text/)
      assert.ok(!session.stack.events.some((e) => e.summary === 'fail probe'), 'failed publishes must not emit an event')
    } finally {
      await session.close()
    }
    console.log('  ok  single-field bridge error JSON is decoded; other bodies kept')
  }

  // A join as a different identity drops the carried reply state (pending, replied, no_reply,
  // forwarded and hop-exhausted ids); only the same identity keeps it.
  {
    const base = { team: 'team-x', ws: 'ws-x', from: 'px', kind: 'request', delivery: 'direct', trace_id: 'tr_di' }
    const laterMessages = [
      { seq: 2, ack_token: 'di2', envelope: { ...base, id: 'evt_di_2', corr_id: 'c_di_2', summary: 'plain pending' } },
      { seq: 3, ack_token: 'di3', envelope: { ...base, id: 'evt_di_3', corr_id: 'c_di_3', summary: 'no reply', no_reply: true } },
      { seq: 4, ack_token: 'di4', envelope: { ...base, id: 'evt_di_4', corr_id: 'c_di_4', summary: 'forward me' } },
      { seq: 5, ack_token: 'di5', envelope: { ...base, id: 'evt_di_5', corr_id: 'c_di_5', summary: 'hop exhausted', hop: 1, max_hops: 2 } },
      { seq: 6, ack_token: 'di6', envelope: { ...base, id: 'evt_di_6', corr_id: 'c_di_6', summary: 'already answered' } },
    ]
    const session = await joinSession('di', { messageExtra: { delivery: 'direct' }, laterMessages })
    try {
      await waitFor(() => session.followups.length >= 6)
      const send = session.tool('nervebus_send')
      const reply = session.tool('nervebus_reply')
      const fwd = { delivery: 'direct', to_team: 'team-c', to_ws: 'wc', to: 'pc', summary: 'forwarded to take over', inherit_reply_to: true }
      await send.execute({ ...fwd, parent_id: 'evt_di_4' }, session.exec)
      await reply.execute({ summary: 'answer', reply_to_id: 'evt_di_6' }, session.exec)

      // The bridge now resolves the token to a different identity; rejoining drops the carry.
      session.stack.state.whoami.name = 'dsh_other'
      const joined = await session.command.handler({
        agent: session.agent,
        rawInput: `join team-a dsh_other ws-a --url ${session.stack.url}`,
        signal: new AbortController().signal,
      })
      assert.equal(joined.kind, 'success', joined.text)
      for (const id of ['evt_msg_1', 'evt_di_2', 'evt_di_3', 'evt_di_4', 'evt_di_5', 'evt_di_6']) {
        await assert.rejects(
          () => reply.execute({ summary: 'late', reply_to_id: id }, session.exec),
          /No pending Nervebus message with id/,
          `${id} must not leak across identities`,
        )
      }
      assert.ok(!session.stack.events.some((e) => e.summary === 'late'), 'late replies must not publish')
    } finally {
      await session.close()
    }
    console.log('  ok  a join as a different identity drops the carried reply state')
  }

  // The shared cross-client contract (testdata/client_contract.json): all six sections against
  // the DSH plugin, the same vectors the Go CLI and Pi run.
  {
    const contractEnvelope = (cs) => {
      const from = cs.from ?? { team: CONTRACT.sender.team, ws: CONTRACT.sender.ws, agent: CONTRACT.sender.agent }
      const env = {
        id: 'evt_ct_in', kind: 'request', delivery: 'direct', trace_id: 'trc_ct', corr_id: 'corr_ct', hop: 1,
        team: from.team, ws: from.ws, from: from.agent, to_team: 'team-a', ...cs.incoming,
      }
      if (env.delivery === 'direct') Object.assign(env, { to_ws: 'ws-a', to: 'dsh_test' })
      return env
    }
    const withContractMessage = async (name, cs, fn) => {
      const session = await joinSession(`ct-${name}`, {
        messages: [{ seq: 1, ack_token: 'ct1', envelope: contractEnvelope(cs) }],
      })
      try {
        await waitFor(() => session.followups.length >= 1)
        await fn(session)
      } finally {
        await session.close()
      }
    }

    // 1. Partial direct overrides are refused locally, publish nothing, and leave the message
    // repliable.
    for (const [i, cs] of CONTRACT.partial_direct_overrides.entries()) {
      await withContractMessage(`p${i}`, cs, async (session) => {
        const reply = session.tool('nervebus_reply')
        await assert.rejects(
          () => reply.execute({ summary: 'x', reply_to_id: 'evt_ct_in', ...cs.override }, session.exec),
          undefined,
          `partial override ${cs.name}`,
        )
        assert.equal(session.stack.events.length, 0, `${cs.name}: nothing may be published`)
        await reply.execute({ summary: 'still repliable', reply_to_id: 'evt_ct_in' }, session.exec)
        assert.equal(session.stack.events.length, 1, `${cs.name}: the message stays repliable`)
      })
    }
    // 2. Self-direct replies are refused for the cases that apply to the DSH plugin; teammates
    // differing in agent, workspace or team are allowed.
    for (const [i, cs] of CONTRACT.self_direct_reply.refused
      .filter((c) => !c.applies_to || c.applies_to.includes('dsh')).entries()) {
      await withContractMessage(`sref${i}`, cs, async (session) => {
        const reply = session.tool('nervebus_reply')
        await assert.rejects(
          () => reply.execute({ summary: 'x', reply_to_id: 'evt_ct_in', ...cs.override }, session.exec),
          undefined,
          cs.name,
        )
        assert.equal(session.stack.events.length, 0, `${cs.name}: nothing may be published`)
      })
    }
    for (const [i, cs] of CONTRACT.self_direct_reply.allowed.entries()) {
      await withContractMessage(`sok${i}`, cs, async (session) => {
        const reply = session.tool('nervebus_reply')
        await reply.execute({ summary: 'x', reply_to_id: 'evt_ct_in', ...cs.override }, session.exec)
        assert.equal(session.stack.events.length, 1, `${cs.name} must be allowed`)
      })
    }
    // 3. Reply routing: direct, broadcast->direct, queue->queue, and a reply_to override with
    // its own corr_id, all at hop+1.
    for (const [i, cs] of CONTRACT.reply_routing.entries()) {
      await withContractMessage(`rt${i}`, cs, async (session) => {
        await session.tool('nervebus_reply').execute({ summary: 'x' }, session.exec)
        const got = session.stack.events[0]
        for (const [k, want] of Object.entries(cs.expect)) assert.equal(got[k], want, `${cs.name}: ${k}`)
        assert.equal(got.parent_id, 'evt_ct_in', `${cs.name}: parent_id`)
      })
    }
    // 4. A no_reply message is never answered.
    await withContractMessage('nr', CONTRACT.no_reply_refusal, async (session) => {
      await assert.rejects(
        () => session.tool('nervebus_reply').execute({ summary: 'x', reply_to_id: 'evt_ct_in' }, session.exec),
        /no_reply/,
      )
      assert.equal(session.stack.events.length, 0, 'a no_reply message must not be answered')
    })
    // 5. Bridge error bodies: a single-field {"error":"..."} is decoded; multi-field JSON and
    // plain text stay as received.
    {
      const cases = CONTRACT.http_error_decode
      const session = await joinSession('ct-err', {
        messages: [],
        failSummary: 'fail probe',
        failSummaryRemaining: cases.length,
        failStatus: cases[0].status,
      })
      try {
        const send = session.tool('nervebus_send')
        for (const cs of cases) {
          session.stack.state.failStatus = cs.status
          session.stack.state.failBody = cs.body
          await assert.rejects(
            () => send.execute({ delivery: 'queue', to_team: 'team-b', summary: 'fail probe' }, session.exec),
            (err) => cs.contains.every((s) => err.message.includes(s)) && cs.absent.every((s) => !err.message.includes(s)),
            cs.name,
          )
        }
      } finally {
        await session.close()
      }
    }
    // 6. Plugin relay/hop/carry scenarios: message delivery and footer text first, then
    // tool-neutral steps (forward/reply/rejoin).
    {
      const playStep = async (session, step, sc) => {
        const where = `${sc.name}: ${step.do}`
        if (step.do === 'rejoin') {
          const name = step.same_identity ? 'dsh_test' : 'dsh_other'
          session.stack.state.whoami.name = name
          const joined = await session.command.handler({
            agent: session.agent,
            rawInput: `join team-a ${name} ws-a --url ${session.stack.url}`,
            signal: new AbortController().signal,
          })
          assert.equal(joined.kind, 'success', joined.text)
          return
        }
        const tool = session.tool(step.do === 'forward' ? 'nervebus_send' : 'nervebus_reply')
        const params = step.do === 'forward'
          ? { delivery: 'direct', to_team: 'team-c', to_ws: 'wc', to: 'pc', summary: 'relay', parent_id: step.parent, inherit_reply_to: step.inherit_reply_to }
          : { summary: 'answer', ...(step.reply_to_id ? { reply_to_id: step.reply_to_id } : {}) }
        if (step.expect_error) {
          return assert.rejects(
            () => tool.execute(params, session.exec),
            { message: new RegExp(step.expect_error.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')) },
            where,
          )
        }
        const res = await tool.execute(params, session.exec)
        if (step.expect_parent) assert.equal(res.parent_id, step.expect_parent, where)
      }
      for (const [i, sc] of CONTRACT.plugin_relay_and_hop.entries()) {
        const base = { team: 'team-x', ws: 'ws-x', from: 'px', kind: 'request', delivery: 'direct', trace_id: 'tr_ct' }
        const messages = sc.incoming.map((m, j) => ({
          seq: j + 1,
          ack_token: `sc${j}`,
          envelope: { ...base, corr_id: `c_${m.id}`, summary: m.id, ...m },
        }))
        const session = await joinSession(`ct-sc${i}`, { messages })
        try {
          await waitFor(() => session.followups.length >= sc.incoming.length)
          const contentOf = (id) => session.followups.map((m) => m.content[0].text).find((c) => c.includes(`id=${id} `))
          for (const [id, text] of Object.entries(sc.footer_contains ?? {})) assert.ok(contentOf(id)?.includes(text), `${sc.name}: ${id} must say ${text}`)
          for (const [id, text] of Object.entries(sc.footer_absent ?? {})) assert.ok(!contentOf(id)?.includes(text), `${sc.name}: ${id} must not say ${text}`)
          for (const step of sc.steps) await playStep(session, step, sc)
        } finally {
          await session.close()
        }
      }
    }
    console.log('  ok  shared client contract (refusals, routing, error decode, relay/hop/carry)')
  }

  // no_reply drops the reply instruction and makes nervebus_reply refuse the message; a session
  // never receives or answers its own direct mail, while queue work is kept.
  {
    const nr = await joinSession('nr-noreply', { messageExtra: { no_reply: true }, messageSummary: 'fyi only' })
    try {
      await waitFor(() => nr.followups.length > 0)
      const content = nr.followups[0].content[0].text
      assert.match(content, /no_reply/)
      assert.match(content, /No reply expected/)
      assert.doesNotMatch(content, /Reply ONCE/, 'no_reply must drop the reply instruction')
      await assert.rejects(() => nr.tool('nervebus_reply').execute({ summary: 'oops', reply_to_id: 'evt_msg_1' }, nr.exec), /marked no_reply/)
      await assert.rejects(() => nr.tool('nervebus_reply').execute({ summary: 'oops' }, nr.exec), /No pending Nervebus message/)
      assert.ok(!nr.stack.events.some((e) => e.summary === 'oops'), 'refused replies must not publish')
      const send = nr.tool('nervebus_send')
      await send.execute({ delivery: 'queue', to_team: 'team-b', summary: 'no answer needed', no_reply: true }, nr.exec)
      await send.execute({ delivery: 'queue', to_team: 'team-b', summary: 'answer needed', reply_required: true }, nr.exec)
      assert.equal(nr.stack.events.find((e) => e.summary === 'no answer needed').no_reply, true)
      assert.equal(nr.stack.events.find((e) => e.summary === 'answer needed').reply_required, true)
      await assert.rejects(() => send.execute({ delivery: 'queue', to_team: 'team-b', summary: 'both', no_reply: true, reply_required: true }, nr.exec), /mutually exclusive/)
    } finally {
      await nr.close()
    }

    const own = await joinSession('nr-own', { messageExtra: { team: 'team-a', ws: 'ws-a', from: 'dsh_test', delivery: 'direct' }, messageSummary: 'to myself' })
    try {
      await waitFor(() => own.stack.acks.some((a) => a.ack_token === 'a1'))
      assert.equal(own.followups.length, 0, 'own direct mail must not wake the session')
    } finally {
      await own.close()
    }
    const ownQueue = await joinSession('nr-ownq', { messageExtra: { team: 'team-a', ws: 'ws-a', from: 'dsh_test', delivery: 'queue' }, messageSummary: 'queue work' })
    try {
      await waitFor(() => ownQueue.followups.length > 0)
    } finally {
      await ownQueue.close()
    }
    const loop = await joinSession('nr-loop', { messageReplyTo: { team: 'team-a', ws: 'ws-a', agent: 'dsh_test', mode: 'direct' }, messageSummary: 'answer me elsewhere' })
    try {
      await waitFor(() => loop.followups.length > 0)
      await assert.rejects(() => loop.tool('nervebus_reply').execute({ summary: 'loop', reply_to_id: 'evt_msg_1' }, loop.exec), /reply to myself/)
      assert.ok(!loop.stack.events.some((e) => e.summary === 'loop'), 'a self-addressed reply must not publish')
    } finally {
      await loop.close()
    }
    console.log('  ok  no_reply footer/reply guard, own direct skip, self-reply refused')
  }

  // Hub v2: persistent NDJSON stream, batched acks, reconnect, and no legacy polling/presence.
  {
    const hubFrame = (id, summary = 'hub message') => ({
      seq: 1,
      kind: 'q',
      id,
      sent: new Date().toISOString(),
      replay: false,
      reassigned: false,
      num_delivered: 1,
      env: { id, team: 'team-x', ws: 'wx', from: 'px', kind: 'request', corr_id: 'c-hub', summary },
    })
    const startHubFixture = async () => {
      const streams = []
      const ackBatches = []
      const events = []
      const state = {
        hubJoinCalls: 0,
        hubLeaveCalls: 0,
        legacyInboxHits: 0,
        legacyAckHits: 0,
        get streamCount() {
          return streams.length
        },
        get ackBatches() {
          return ackBatches
        },
        write(frames) {
          this.writeRaw(frames.map((frame) => JSON.stringify(frame) + '\n').join(''))
        },
        writeRaw(text) {
          const stream = streams[streams.length - 1]
          if (!stream) throw new Error('no open hub stream')
          stream.write(text)
        },
        endStream(index) {
          streams[index]?.end()
        },
      }
      const server = http.createServer(async (req, res) => {
        const url = new URL(req.url ?? '/', 'http://127.0.0.1')
        const send = (status, data) => res.writeHead(status, { 'Content-Type': 'application/json' }).end(JSON.stringify(data))
        if (url.pathname === '/healthz') return send(200, { ok: true, protocol_version: 1, bridge_version: 'test' })
        if (url.pathname === '/api/whoami') {
          return send(200, { team: 'team-h', default_ws: 'ws-h', name: 'dsh_h', protocol_version: 1, capabilities: ['hub_v2'] })
        }
        if (url.pathname === '/hub/join' && req.method === 'POST') {
          state.hubJoinCalls += 1
          return send(202, { joined: true })
        }
        if (url.pathname === '/hub/agent') {
          res.writeHead(200, { 'Content-Type': 'application/x-ndjson', 'Cache-Control': 'no-store' })
          res.flushHeaders?.()
          streams.push(res)
          return
        }
        if (url.pathname === '/hub/ack' && req.method === 'POST') {
          const ids = JSON.parse(await readBody(req))
          ackBatches.push(ids)
          return send(200, ids)
        }
        if (url.pathname === '/hub/leave' && req.method === 'POST') {
          state.hubLeaveCalls += 1
          return send(200, { left: true })
        }
        if (url.pathname === '/api/events' && req.method === 'POST') {
          const event = JSON.parse(await readBody(req))
          events.push(event)
          return send(202, { id: event.id, subject: 's', seq: events.length })
        }
        if (url.pathname === '/api/inbox') {
          state.legacyInboxHits += 1
          return send(200, { messages: [] })
        }
        if (url.pathname === '/api/inbox/ack') {
          state.legacyAckHits += 1
          return send(200, { ok: true })
        }
        res.writeHead(404)
        res.end('{}')
      })
      await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
      const { port } = server.address()
      return {
        url: `http://127.0.0.1:${port}`,
        state,
        events,
        close: async () => {
          for (const stream of streams) stream.end()
          server.closeAllConnections?.()
          await new Promise((resolve) => server.close(resolve))
        },
      }
    }

    const fixture = await startHubFixture()
    const { agent, followups } = makeAgent('session-hub')
    const ctx = createMockCtx(agent)
    apply(ctx)
    const reconnectTimers = fastTimers()
    try {
      const joined = await ctx.commandsMap.get('nervebus').handler({
        agent,
        rawInput: `join team-h dsh_h ws-h --url ${fixture.url}`,
        signal: new AbortController().signal,
      })
      assert.equal(joined.kind, 'success', joined.text)
      await waitFor(() => fixture.state.streamCount >= 1)
      fixture.state.write([hubFrame('evt_hub_1'), hubFrame('evt_hub_2')])
      await waitFor(() => followups.length >= 2)
      await waitFor(() => fixture.state.ackBatches.some((batch) => batch.length >= 2))
      fixture.state.endStream(0)
      await waitFor(() => fixture.state.streamCount >= 2, 8000)
      fixture.state.write([hubFrame('evt_hub_3')])
      await waitFor(() => followups.length >= 3)
      await waitFor(() => fixture.state.ackBatches.flat().includes('evt_hub_3'))
      assert.equal(fixture.state.legacyInboxHits, 0, 'hub mode must not poll /api/inbox')
      assert.equal(fixture.state.legacyAckHits, 0, 'hub mode must not ack /api/inbox')
      assert.ok(fixture.state.hubJoinCalls >= 2, 'reconnect must re-join the hub')
      assert.equal(
        fixture.events.filter((e) => ['join', 'rejoin', 'heartbeat', 'leave'].includes(e.event_type)).length,
        0,
        'hub mode must not publish legacy presence join/heartbeat/leave events',
      )
      const left = await ctx.commandsMap.get('nervebus').handler({ agent, rawInput: 'leave', signal: new AbortController().signal })
      assert.equal(left.kind, 'success', left.text)
      await waitFor(() => fixture.state.hubLeaveCalls >= 1)
      assert.equal(fixture.events.filter((e) => e.event_type === 'leave').length, 0)
    } finally {
      reconnectTimers.restore()
      ctx.dispose()
      await fixture.close()
    }
    console.log('  ok  hub v2 stream, batched ack, reconnect, no polling')

    const blankFixture = await startHubFixture()
    const { agent: blankAgent, followups: blankFollowups } = makeAgent('session-hub-blank')
    const blankCtx = createMockCtx(blankAgent)
    apply(blankCtx)
    try {
      const joined = await blankCtx.commandsMap.get('nervebus').handler({
        agent: blankAgent,
        rawInput: `join team-h dsh_h ws-h --url ${blankFixture.url}`,
        signal: new AbortController().signal,
      })
      assert.equal(joined.kind, 'success', joined.text)
      await waitFor(() => blankFixture.state.streamCount >= 1)
      const f1 = hubFrame('evt_blank_1')
      const f2 = hubFrame('evt_blank_2')
      blankFixture.state.writeRaw(`${JSON.stringify(f1)}\n\n${JSON.stringify(f2)}\n`)
      await waitFor(() => blankFollowups.length >= 2)
      await waitFor(() => blankFixture.state.ackBatches.flat().includes('evt_blank_2'))
      assert.equal(blankFollowups.length, 2, `bare newline between frames must yield exactly 2 frames, got ${blankFollowups.length}`)
      assert.match(blankFollowups[0].content[0].text, /evt_blank_1/)
      assert.match(blankFollowups[1].content[0].text, /evt_blank_2/)
      assert.ok(
        !blankCtx.logs.some(([level]) => level === 'error' || level === 'warn'),
        `blank-line keepalive must not cause a parse error: ${JSON.stringify(blankCtx.logs)}`,
      )
      const left = await blankCtx.commandsMap.get('nervebus').handler({
        agent: blankAgent,
        rawInput: 'leave',
        signal: new AbortController().signal,
      })
      assert.equal(left.kind, 'success', left.text)
      await waitFor(() => blankFixture.state.hubLeaveCalls >= 1)
    } finally {
      blankCtx.dispose()
      await blankFixture.close()
    }
    console.log('  ok  hub stream ignores bare newline between frames')
  }

  // Durable dedup reload across sessions sharing the same bridge URL and agent identity.
  {
    const hubFrame = (id, summary = 'hub dedup') => ({
      seq: 1,
      kind: 'q',
      id,
      sent: new Date().toISOString(),
      replay: false,
      reassigned: false,
      num_delivered: 1,
      env: { id, team: 'team-x', ws: 'wx', from: 'px', kind: 'request', corr_id: 'c-dedup', summary },
    })
    const streams = []
    const ackBatches = []
    const server = http.createServer(async (req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1')
      const send = (status, data) => res.writeHead(status, { 'Content-Type': 'application/json' }).end(JSON.stringify(data))
      if (url.pathname === '/healthz') return send(200, { ok: true, protocol_version: 1, bridge_version: 'test' })
      if (url.pathname === '/api/whoami') {
        return send(200, { team: 'team-h', default_ws: 'ws-h', name: 'dsh_dur', protocol_version: 1, capabilities: ['hub_v2'] })
      }
      if (url.pathname === '/hub/join') return send(202, { joined: true })
      if (url.pathname === '/hub/agent') {
        res.writeHead(200, { 'Content-Type': 'application/x-ndjson' })
        res.flushHeaders?.()
        streams.push(res)
        return
      }
      if (url.pathname === '/hub/ack') {
        const ids = JSON.parse(await readBody(req))
        ackBatches.push(ids)
        return send(200, ids)
      }
      if (url.pathname === '/hub/leave') return send(200, { left: true })
      if (url.pathname === '/api/events') return send(202, { id: 'evt', subject: 's', seq: 1 })
      res.writeHead(404)
      res.end('{}')
    })
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    const { port } = server.address()
    const baseURL = `http://127.0.0.1:${port}`
    try {
      const first = makeAgent('session-dedup-1')
      const ctx1 = createMockCtx(first.agent)
      apply(ctx1)
      const joined1 = await ctx1.commandsMap.get('nervebus').handler({
        agent: first.agent,
        rawInput: `join team-h dsh_dur ws-h --url ${baseURL}`,
        signal: new AbortController().signal,
      })
      assert.equal(joined1.kind, 'success', joined1.text)
      await waitFor(() => streams.length >= 1)
      streams[streams.length - 1].write(JSON.stringify(hubFrame('evt_dur_1')) + '\n')
      await waitFor(() => first.followups.length >= 1)
      await waitFor(() => ackBatches.flat().includes('evt_dur_1'))
      await ctx1.commandsMap.get('nervebus').handler({ agent: first.agent, rawInput: 'leave', signal: new AbortController().signal })
      ctx1.dispose()

      const second = makeAgent('session-dedup-2')
      const ctx2 = createMockCtx(second.agent)
      apply(ctx2)
      const joined2 = await ctx2.commandsMap.get('nervebus').handler({
        agent: second.agent,
        rawInput: `join team-h dsh_dur ws-h --url ${baseURL}`,
        signal: new AbortController().signal,
      })
      assert.equal(joined2.kind, 'success', joined2.text)
      await waitFor(() => streams.length >= 2)
      streams[streams.length - 1].write(
        JSON.stringify(hubFrame('evt_dur_1')) + '\n' + JSON.stringify(hubFrame('evt_dur_2')) + '\n',
      )
      await waitFor(() => second.followups.length >= 1)
      await waitFor(() => ackBatches.flat().filter((id) => id === 'evt_dur_1').length >= 2)
      await waitFor(() => ackBatches.flat().includes('evt_dur_2'))
      assert.equal(
        second.followups.filter((m) => JSON.stringify(m).includes('evt_dur_1')).length,
        0,
        'reloaded dedup ID must not wake the session',
      )
      assert.equal(second.followups.filter((m) => JSON.stringify(m).includes('evt_dur_2')).length, 1)
      await ctx2.commandsMap.get('nervebus').handler({ agent: second.agent, rawInput: 'leave', signal: new AbortController().signal })
      ctx2.dispose()
    } finally {
      for (const stream of streams) stream.end()
      server.closeAllConnections?.()
      await new Promise((resolve) => server.close(resolve))
    }
    console.log('  ok  hub v2 durable dedup reload')
  }

  // Partial-tail durable dedup: a crash-truncated tail must not swallow the next batch.
  {
    const streams = []
    const ackBatches = []
    const server = http.createServer(async (req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1')
      const send = (status, data) => res.writeHead(status, { 'Content-Type': 'application/json' }).end(JSON.stringify(data))
      if (url.pathname === '/healthz') return send(200, { ok: true, protocol_version: 1, bridge_version: 'test' })
      if (url.pathname === '/api/whoami') {
        return send(200, { team: 'team-h', default_ws: 'ws-h', name: 'dsh_tail', protocol_version: 1, capabilities: ['hub_v2'] })
      }
      if (url.pathname === '/hub/join') return send(202, { joined: true })
      if (url.pathname === '/hub/agent') {
        res.writeHead(200, { 'Content-Type': 'application/x-ndjson' })
        res.flushHeaders?.()
        streams.push(res)
        return
      }
      if (url.pathname === '/hub/ack') {
        const ids = JSON.parse(await readBody(req))
        ackBatches.push(ids)
        return send(200, ids)
      }
      if (url.pathname === '/hub/leave') return send(200, { left: true })
      if (url.pathname === '/api/events') return send(202, { id: 'evt', subject: 's', seq: 1 })
      res.writeHead(404)
      res.end('{}')
    })
    await new Promise((resolve) => server.listen(0, '127.0.0.1', resolve))
    const { port } = server.address()
    const baseURL = `http://127.0.0.1:${port}`
    const dir = mkdtempSync(join(tmpdir(), 'nervebus-dedup-tail-'))
    const file = join(dir, 'dedup.jsonl')
    const savedFile = process.env.MSGBUS_DEDUP_FILE
    writeFileSync(file, '{"id":"evt_tail_old"}\n{"id":"evt_tail_partial"')
    process.env.MSGBUS_DEDUP_FILE = file
    const frame = (id) => ({
      seq: 1,
      kind: 'q',
      id,
      sent: new Date().toISOString(),
      replay: false,
      reassigned: false,
      num_delivered: 1,
      env: { id, team: 'team-x', ws: 'wx', from: 'px', kind: 'request', corr_id: 'c-tail', summary: 'tail dedup' },
    })
    try {
      const first = makeAgent('session-tail-1')
      const ctx1 = createMockCtx(first.agent)
      apply(ctx1)
      const joined1 = await ctx1.commandsMap.get('nervebus').handler({
        agent: first.agent,
        rawInput: `join team-h dsh_tail ws-h --url ${baseURL}`,
        signal: new AbortController().signal,
      })
      assert.equal(joined1.kind, 'success', joined1.text)
      await waitFor(() => streams.length >= 1)
      streams[streams.length - 1].write(JSON.stringify(frame('evt_tail_new')) + '\n')
      await waitFor(() => first.followups.length >= 1)
      await waitFor(() => ackBatches.flat().includes('evt_tail_new'))
      await ctx1.commandsMap.get('nervebus').handler({ agent: first.agent, rawInput: 'leave', signal: new AbortController().signal })
      ctx1.dispose()

      const second = makeAgent('session-tail-2')
      const ctx2 = createMockCtx(second.agent)
      apply(ctx2)
      const joined2 = await ctx2.commandsMap.get('nervebus').handler({
        agent: second.agent,
        rawInput: `join team-h dsh_tail ws-h --url ${baseURL}`,
        signal: new AbortController().signal,
      })
      assert.equal(joined2.kind, 'success', joined2.text)
      await waitFor(() => streams.length >= 2)
      streams[streams.length - 1].write(JSON.stringify(frame('evt_tail_new')) + '\n')
      await waitFor(() => ackBatches.flat().filter((id) => id === 'evt_tail_new').length >= 2)
      assert.equal(
        second.followups.filter((m) => JSON.stringify(m).includes('evt_tail_new')).length,
        0,
        'post-tail batch must survive reload',
      )
      await ctx2.commandsMap.get('nervebus').handler({ agent: second.agent, rawInput: 'leave', signal: new AbortController().signal })
      ctx2.dispose()
    } finally {
      if (savedFile === undefined) delete process.env.MSGBUS_DEDUP_FILE
      else process.env.MSGBUS_DEDUP_FILE = savedFile
      rmSync(dir, { recursive: true, force: true })
      for (const stream of streams) stream.end()
      server.closeAllConnections?.()
      await new Promise((resolve) => server.close(resolve))
    }
    console.log('  ok  hub v2 partial-tail dedup reload')
  }

  // Hub only: a bridge without hub_v2 is rejected, a revoked token on the stream tears the
  // session down once, and no legacy polling/presence code is left.
  {
    let inboxHits = 0
    const legacy = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1')
      res.setHeader('Content-Type', 'application/json')
      if (url.pathname === '/healthz') return res.end(JSON.stringify({ ok: true }))
      if (url.pathname === '/api/whoami') return res.end(JSON.stringify({ team: 't', default_ws: 'w', name: 'a', protocol_version: 1 }))
      if (url.pathname.startsWith('/api/inbox')) inboxHits += 1
      res.writeHead(404).end('{}')
    })
    await new Promise((resolve) => legacy.listen(0, '127.0.0.1', resolve))
    const { agent } = makeAgent('session-legacy')
    const lctx = createMockCtx(agent)
    try {
      apply(lctx)
      const r = await lctx.commandsMap.get('nervebus').handler({
        agent,
        rawInput: `join t a w --url http://127.0.0.1:${legacy.address().port}`,
        signal: new AbortController().signal,
      })
      assert.equal(r.kind, 'error')
      assert.match(r.text, /hub_v2/)
      await new Promise((resolve) => setTimeout(resolve, 100))
      assert.equal(inboxHits, 0, 'no legacy inbox fallback')
    } finally {
      lctx.dispose()
      legacy.closeAllConnections?.()
      await new Promise((resolve) => legacy.close(resolve))
    }

    // A no-auth bridge (presence_v1 only, auth_enabled=false) is rejected with a clear
    // auth-required error before any /hub/* call.
    const hubPaths = []
    const noAuth = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1')
      res.setHeader('Content-Type', 'application/json')
      if (url.pathname.startsWith('/hub/')) hubPaths.push(url.pathname)
      if (url.pathname === '/healthz') return res.end(JSON.stringify({ ok: true }))
      if (url.pathname === '/api/whoami') {
        return res.end(JSON.stringify({ auth_enabled: false, role: 'operator', name: 'human', team: '', default_ws: '', protocol_version: 1, capabilities: ['presence_v1'] }))
      }
      res.writeHead(404).end('{}')
    })
    await new Promise((resolve) => noAuth.listen(0, '127.0.0.1', resolve))
    const { agent: noAuthAgent } = makeAgent('session-noauth')
    const nctx = createMockCtx(noAuthAgent)
    try {
      apply(nctx)
      const r = await nctx.commandsMap.get('nervebus').handler({
        agent: noAuthAgent,
        rawInput: `join t a w --url http://127.0.0.1:${noAuth.address().port}`,
        signal: new AbortController().signal,
      })
      assert.equal(r.kind, 'error')
      assert.match(r.text, /without token authentication/)
      assert.match(r.text, /-auth-file/)
      await new Promise((resolve) => setTimeout(resolve, 100))
      assert.deepEqual(hubPaths, [], 'no /hub/* call against a no-auth bridge')
    } finally {
      nctx.dispose()
      noAuth.closeAllConnections?.()
      await new Promise((resolve) => noAuth.close(resolve))
    }

    let streamHits = 0
    const revoked = http.createServer((req, res) => {
      const url = new URL(req.url ?? '/', 'http://127.0.0.1')
      res.setHeader('Content-Type', 'application/json')
      if (url.pathname === '/healthz') return res.end(JSON.stringify({ ok: true }))
      if (url.pathname === '/api/whoami') {
        return res.end(JSON.stringify({ team: 't', default_ws: 'w', name: 'a', protocol_version: 1, capabilities: ['hub_v2'] }))
      }
      if (url.pathname === '/hub/join') return res.writeHead(202).end('{}')
      if (url.pathname === '/hub/leave') return res.end('{}')
      if (url.pathname === '/hub/agent') {
        streamHits += 1
        return res.writeHead(401).end(JSON.stringify({ error: 'revoked' }))
      }
      res.writeHead(404).end('{}')
    })
    await new Promise((resolve) => revoked.listen(0, '127.0.0.1', resolve))
    const { agent: rAgent } = makeAgent('session-revoked')
    const rctx = createMockCtx(rAgent)
    try {
      apply(rctx)
      const cmd = rctx.commandsMap.get('nervebus')
      const r = await cmd.handler({ agent: rAgent, rawInput: `join t a w --url http://127.0.0.1:${revoked.address().port}`, signal: new AbortController().signal })
      assert.equal(r.kind, 'success', r.text)
      const deadline = Date.now() + 3_000
      let status
      while (Date.now() < deadline) {
        status = await cmd.handler({ agent: rAgent, rawInput: 'status', signal: new AbortController().signal })
        if (/disconnected/.test(status.text)) break
        await new Promise((resolve) => setTimeout(resolve, 50))
      }
      assert.match(status.text, /disconnected/, 'auth failure on the stream must disconnect')
      await new Promise((resolve) => setTimeout(resolve, 100))
      assert.equal(streamHits, 1, 'no retry after auth failure')
    } finally {
      rctx.dispose()
      revoked.closeAllConnections?.()
      await new Promise((resolve) => revoked.close(resolve))
    }

    const src = readFileSync(new URL('./index.js', import.meta.url), 'utf8')
    for (const gone of ['/api/inbox', 'runPollLoop', 'deliver_new', 'MSGBUS_CONSUMER', 'heartbeatIntervalMs', 'nextEmptyFloor', 'leaseGen']) {
      assert.ok(!src.includes(gone), `legacy path ${gone} must be gone`)
    }
    console.log('  ok  hub-only: non-hub bridge rejected, auth teardown, no legacy code')
  }

  console.log('PASS: integrations/dsh/nervebus.test.mjs')
} finally {
  restoreEnv()
}
