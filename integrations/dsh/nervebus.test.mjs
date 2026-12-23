// Regression tests for the DeepSeek Harness Nervebus Host plugin.
// Run: node integrations/dsh/nervebus.test.mjs

import assert from 'node:assert/strict'
import { readFileSync } from 'node:fs'
import http from 'node:http'

import { apply } from './index.js'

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
  if (state.failSummary && body.summary === state.failSummary && state.failSummaryRemaining > 0) {
    state.failSummaryRemaining -= 1
    res.writeHead(503, { 'Content-Type': 'application/json' })
    res.end(JSON.stringify({ error: 'temporary' }))
    return
  }
  const finish = () => {
    if (res.destroyed || res.writableEnded) return
    events.push(body)
    const seq = events.length
    res.writeHead(202, { 'Content-Type': 'application/json' })
    res.end(JSON.stringify({ id: body.id, subject: 'agents.inbox.team-a.request', seq, duplicate: false }))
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
    publishDelayMs: options.publishDelayMs ?? 0,
  }
  let healthFailures = options.healthFailures ?? 0
  const messageTeam = options.messageTeam ?? 'team-a'
  const server = http.createServer(async (req, res) => {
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
      res.writeHead(200, { 'Content-Type': 'application/json' })
      res.end(JSON.stringify({ team: 'team-a', default_ws: 'ws-a', name: 'dsh_test', protocol_version: 1, bridge_version: 'test' }))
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
        if (team === messageTeam && count === 1) {
          const envelope = {
            id: 'evt_msg_1',
            team: 'team-x',
            ws: 'ws-x',
            from: 'px',
            kind: 'request',
            corr_id: 'c1',
            trace_id: 't1',
            summary: 'first',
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
    url: `http://127.0.0.1:${address.port}`,
    events,
    acks,
    inboxRequests,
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
  const server = http.createServer(async (req, res) => {
    const url = new URL(req.url ?? '/', 'http://127.0.0.1')
    if (url.pathname === '/healthz') {
      return res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify(apiContract.health))
    }
    if (url.pathname === '/api/whoami') {
      return res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify(apiContract.whoami))
    }
    if (url.pathname === '/api/inbox/ack' && req.method === 'POST') {
      acks.push(JSON.parse(await readBody(req)))
      return res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify(apiContract.inbox_ack))
    }
    if (url.pathname === '/api/inbox') {
      // The DSH plugin runs two concurrent poll loops (team inbox + P2P inbox), so route
      // deterministically by inbox type rather than a global pull counter.
      return res.writeHead(200, { 'Content-Type': 'application/json' }).end(JSON.stringify(contractInboxBody(url, pulls, envContract, apiContract)))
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
    close: async () => {
      server.closeAllConnections?.()
      await new Promise((resolve) => server.close(resolve))
    },
  }
}

// contractInboxBody returns the /api/inbox response for a contract pull: the first team
// pull yields the manual-ack contract envelopes plus a cross-team reply_to envelope, the
// first P2P pull yields the auto_ack fixture (no ack_token), and later pulls are empty.
function contractInboxBody(url, pulls, envContract, apiContract) {
  if (url.searchParams.get('team')) {
    pulls.team += 1
    if (pulls.team === 1) {
      // Cross-team reply_to envelope: reply_to.team (team-z) differs from the connection's
      // team (team-a), so nervebus_reply must set to_team=team-z and omit to.
      const crossTeam = {
        id: 'evt_cross_resp_1',
        ts: '2026-12-22T15:00:07.000Z',
        schema_version: 1,
        trace_id: 'trc_cross_1',
        corr_id: 'c_cross_1',
        team: 'team-a',
        to_team: 'team-z',
        ws: 'ws_a',
        from: 'agent_a',
        kind: 'request',
        summary: 'A -> Z cross-team request',
        reply_to: { team: 'team-z', ws: 'ws_z', agent: 'agent_z', corr_id: 'c_cross_1' },
        hop: 0,
        max_hops: 4,
      }
      const manual = envContract
        .filter((e) => e.kind !== 'event' && e.state !== 'pending_review')
        .map((e, i) => ({ seq: i + 1, subject: 'agents.inbox.team-a.request', num_delivered: 1, ack_token: `tok_${i}`, envelope: e }))
      return {
        ...apiContract.inbox_manual_ack,
        messages: [...manual, { seq: manual.length + 1, subject: 'agents.inbox.team-a.response', num_delivered: 1, ack_token: 'tok_cross', envelope: crossTeam }],
      }
    }
  } else if (url.searchParams.get('ws')) {
    pulls.p2p += 1
    if (pulls.p2p === 1) return apiContract.inbox_auto_ack
  }
  return { consumer: 'inb_contract', max_deliver: 5, messages: [] }
}

const savedEnv = {
  MSGBUS_TOKEN: process.env.MSGBUS_TOKEN,
  MSGBUS_URL: process.env.MSGBUS_URL,
  MSGBUS_TEAM: process.env.MSGBUS_TEAM,
  MSGBUS_WS: process.env.MSGBUS_WS,
  MSGBUS_AGENT: process.env.MSGBUS_AGENT,
  MSGBUS_CONSUMER: process.env.MSGBUS_CONSUMER,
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
  delete process.env.MSGBUS_CONSUMER
  process.env.MSGBUS_DSH_AUTOJOIN = '0'

  const stack = await startServer()
  try {
    const { agent, followups } = makeAgent()
    const ctx = createMockCtx(agent)
    apply(ctx)
    assert.deepEqual([...ctx.toolsMap.keys()].sort(), ['nervebus_reply', 'nervebus_send', 'nervebus_state'])
    assert.ok(ctx.commandsMap.has('nervebus'))

    const command = ctx.commandsMap.get('nervebus')
    const joined = await command.handler({
      agent,
      rawInput: `join team-a dsh_test ws-a --consumer custom-consumer --url ${stack.url}`,
      signal: new AbortController().signal,
    })
    assert.equal(joined.kind, 'success', joined.text)
    assert.match(joined.text, /Joined Nervebus: team-a\/ws-a\/dsh_test/)

    await waitFor(() => followups.length > 0)
    assert.equal(followups.length, 1, 'duplicate envelope must not wake twice')
    assert.equal(followups[0].role, 'user')
    assert.equal(followups[0].source.kind, 'nervebus')
    assert.match(followups[0].content[0].text, /\[Nervebus\] team-x\/ws-x\/px/)
    await waitFor(() => stack.acks.length >= 2)
    assert.deepEqual(stack.acks.map((entry) => entry.action), ['ack', 'ack'])
    assert.ok(stack.inboxRequests.some((url) => url.searchParams.get('team') === 'team-a'))
    assert.ok(stack.inboxRequests.some((url) => url.searchParams.get('consumer') === 'custom-consumer'))
    assert.ok(stack.inboxRequests.some((url) => url.searchParams.get('ws') === 'ws-a'))
    assert.ok(stack.inboxRequests.every((url) => url.searchParams.get('deliver_new') === 'true'))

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
    await waitFor(() => stack.events.some((event) => event.event_type === 'leave'))
    const disconnected = await command.handler({ agent, rawInput: 'status', signal: new AbortController().signal })
    assert.match(disconnected.text, /disconnected/)
    ctx.dispose()
  } finally {
    await stack.close()
  }

  // optional payload passthrough on nervebus_send + nervebus_reply.
  const payloadStack = await startServer()
  try {
    const { agent } = makeAgent('session-payload')
    const pctx = createMockCtx(agent)
    apply(pctx)
    const command = pctx.commandsMap.get('nervebus')
    const joined = await command.handler({
      agent,
      rawInput: `join team-a dsh_payload ws-a --consumer payload-consumer --url ${payloadStack.url}`,
      signal: new AbortController().signal,
    })
    assert.equal(joined.kind, 'success', joined.text)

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

  // Reply target guards: unknown ids, publish rollback, manual overrides, and consume-once.
  const guardStack = await startServer({ failSummary: 'rollback reply', failSummaryRemaining: 3 })
  try {
    const { agent, followups } = makeAgent('session-guard')
    const ctx = createMockCtx(agent)
    apply(ctx)
    const command = ctx.commandsMap.get('nervebus')
    const joined = await command.handler({
      agent,
      rawInput: `join team-a dsh_test ws-a --consumer guard-consumer --url ${guardStack.url}`,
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
      rawInput: `join team-a dsh_test ws-a --consumer concurrent-consumer --url ${concurrentStack.url}`,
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
  const autoStack = await startServer({ healthFailures: 1, messageTeam: 'team-auto' })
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
    await new Promise((resolve) => setTimeout(resolve, 250))
    assert.equal(autoStack.events.filter((event) => event.event_type === 'join').length, 0, 'side chats must not auto-join')

    // The first health probe fails; auto-join must retry and then succeed.
    ctx.emit('agent/created', { agent, source: 'startup' })
    await waitFor(() => autoStack.events.some((event) => event.event_type === 'join'))
    const joinEvent = autoStack.events.find((event) => event.event_type === 'join')
    assert.equal(joinEvent.team, 'team-auto')
    assert.equal(joinEvent.from, 'dsh_auto')

    const secondSession = makeAgent('session-two')
    ctx.emit('agent/created', { agent: secondSession.agent, source: 'startup' })
    await new Promise((resolve) => setTimeout(resolve, 250))
    assert.equal(
      autoStack.events.filter((event) => event.event_type === 'join').length,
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
    await new Promise((resolve) => setTimeout(resolve, 250))
    assert.equal(
      autoStack.events.filter((event) => event.event_type === 'join').length,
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
  assert.equal(apiContract.inbox_auto_ack.messages[0].ack_token, undefined)
  assert.equal(apiContract.inbox_manual_ack.messages[0].envelope.received_at, undefined)
  assert.equal(apiContract.sse_envelope.received_at, '2026-12-22T15:00:00.050Z')

  const contractStack = await startContractServer()
  try {
    const { agent, followups } = makeAgent('session-contract')
    const ctx = createMockCtx(agent)
    apply(ctx)
    const command = ctx.commandsMap.get('nervebus')
    const joined = await command.handler({
      agent,
      rawInput: `join team-a dsh_test ws-a --consumer contract-consumer --url ${contractStack.url}`,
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

    // (b) reply_to/hop routing preservation: reply to evt_a_to_b_req_1 (hop 0, reply_to
    // agent_a/c_chain_1) must route to agent_a, preserve trace/corr, and bump hop to 1.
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
    assert.equal(replyEvent.to, 'agent_a', 'reply_to.agent must be preserved')
    assert.equal(replyEvent.to_ws, 'ws_a', 'reply_to.ws must be preserved')
    assert.equal(replyEvent.to_team, undefined, 'same-team reply_to must not set to_team')
    assert.equal(replyEvent.trace_id, 'trc_chain_1', 'trace_id must be preserved')
    assert.equal(replyEvent.corr_id, 'c_chain_1', 'reply_to.corr_id must be preserved')
    assert.equal(replyEvent.hop, 1, 'hop must increment from 0 to 1')
    assert.equal(replyEvent.max_hops, 4, 'max_hops must be preserved')

    // (b2) cross-team reply_to.team routing: reply to evt_cross_resp_1 whose reply_to.team
    // (team-z) differs from the connection's team (team-a). The plugin must set to_team
    // and omit to (P2P agent addressing is only for same-team replies).
    const crossReply = await ctx.toolsMap.get('nervebus_reply').execute(
      { summary: 'cross-team reply', reply_to_id: 'evt_cross_resp_1' },
      { agent, signal: new AbortController().signal },
    )
    assert.ok(crossReply.id, 'cross-team reply must publish')
    const crossEvent = contractStack.events.find((e) => e.summary === 'cross-team reply')
    assert.ok(crossEvent, 'cross-team reply event must be posted')
    assert.equal(crossEvent.kind, 'response')
    assert.equal(crossEvent.to_team, 'team-z', 'cross-team reply_to.team must set to_team')
    assert.equal(crossEvent.to, undefined, 'cross-team reply must omit to (no P2P agent)')
    assert.equal(crossEvent.to_ws, 'ws_z', 'reply_to.ws must be preserved')
    assert.equal(crossEvent.trace_id, 'trc_cross_1', 'trace_id must be preserved')
    assert.equal(crossEvent.corr_id, 'c_cross_1', 'reply_to.corr_id must be preserved')
    assert.equal(crossEvent.hop, 1, 'hop must increment from 0 to 1')

    // (c) nervebus_send / nervebus_state outputs must match apiContract.publish.
    const sent = await ctx.toolsMap.get('nervebus_send').execute(
      { to_team: 'team-b', summary: 'contract send' },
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
    await waitFor(() => contractStack.events.some((event) => event.event_type === 'leave'))
    ctx.dispose()
  } finally {
    await contractStack.close()
  }
  console.log('  ok  shared envelope & api contract fixtures')

  console.log('PASS: integrations/dsh/nervebus.test.mjs')
} finally {
  restoreEnv()
}
