/**
 * Nervebus integration for DeepSeek Harness.
 *
 * Host-only bundle: registers the Nervebus tools and `/nervebus` command for
 * every live session, long-polls a team inbox and the session's P2P inbox, and
 * wakes idle sessions with `agent.followup()` when work arrives.
 *
 * `MSGBUS_*` environment variables mirror the Pi integration:
 *   MSGBUS_URL (default http://127.0.0.1:8081), MSGBUS_TOKEN,
 *   MSGBUS_TEAM, MSGBUS_WS, MSGBUS_AGENT, MSGBUS_CONSUMER
 *
 * Set `MSGBUS_DSH_AUTOJOIN=0` to disable automatic joining from those
 * variables. Without an invitation, join explicitly:
 *   /nervebus join <team> [agent] [ws] [--url <url>]
 */

import { randomUUID } from 'node:crypto'
import { hostname } from 'node:os'

const DEFAULT_URL = 'http://127.0.0.1:8081'
const POLL_WAIT_SECS = 25
const PROBE_TIMEOUT_MS = 3_000
const PUBLISH_TIMEOUT_MS = 10_000
const PUBLISH_MAX_RETRIES = 2
const SEEN_ID_LIMIT = 2_048
const PENDING_REPLY_LIMIT = 64
const HEARTBEAT_MS = 60_000
const DEFAULT_MAX_HOPS = 8
const EXPECTED_PROTOCOL_VERSION = 1

export const inject = ['agents', 'commands', 'tools']

function generateEventId() {
  return `evt_${randomUUID().replace(/-/g, '').slice(0, 16)}`
}

function errMessage(err) {
  return err instanceof Error ? err.message : String(err)
}

function normalizeUrl(raw) {
  const trimmed = raw.trim().replace(/\/+$/, '')
  let parsed
  try {
    parsed = new URL(trimmed)
  } catch {
    const error = new Error(`Invalid URL "${raw}" (expected http://host:port)`)
    error.retryable = false
    throw error
  }
  if (parsed.protocol !== 'http:' && parsed.protocol !== 'https:') {
    const error = new Error(`Unsupported URL scheme "${parsed.protocol}" (use http:// or https://)`)
    error.retryable = false
    throw error
  }
  return `${parsed.origin}${parsed.pathname.replace(/\/+$/, '')}`
}

function sanitizeToken(raw, fallback) {
  const cleaned = String(raw ?? '').trim().replace(/[^a-zA-Z0-9_-]+/g, '-').replace(/^[-_]+|[-_]+$/g, '')
  return (cleaned || fallback).slice(0, 48)
}

function authHeaders(token, json = false) {
  const headers = {}
  if (json) headers['Content-Type'] = 'application/json'
  if (token) headers.Authorization = `Bearer ${token}`
  return headers
}

class HttpError extends Error {
  constructor(status, body) {
    super(`HTTP ${status}${body ? `: ${body}` : ''}`)
    this.status = status
  }
}

async function fetchJson(url, init) {
  const res = await fetch(url, init)
  const text = await res.text()
  if (!res.ok) {
    throw new HttpError(res.status, text.slice(0, 200).replace(/\s+/g, ' ').trim())
  }
  try {
    return JSON.parse(text)
  } catch {
    throw new Error(`Expected JSON from ${url}, got: ${text.slice(0, 120).replace(/\s+/g, ' ').trim()}`)
  }
}

function combinedSignal(signals) {
  const active = signals.filter(Boolean)
  if (active.length === 0) return undefined
  return active.length === 1 ? active[0] : AbortSignal.any(active)
}

function sleep(ms, signal) {
  return new Promise((resolve) => {
    if (signal?.aborted) return resolve()
    const timer = setTimeout(resolve, ms)
    signal?.addEventListener('abort', () => {
      clearTimeout(timer)
      resolve()
    }, { once: true })
  })
}

function formatIncoming(env) {
  const src = [env.team, env.ws, env.from].filter(Boolean).join('/')
  const meta = [
    env.id ? `id=${env.id}` : '',
    `kind=${env.kind}`,
    env.trace_id ? `trace=${env.trace_id}` : '',
    env.corr_id ? `corr=${env.corr_id}` : '',
    env.hop !== undefined ? `hop=${env.hop}/${env.max_hops ?? DEFAULT_MAX_HOPS}` : '',
    env.reply_to?.team ? `reply_to=${env.reply_to.team}` : '',
  ].filter(Boolean).join(' ')
  const lines = [
    `[Nervebus] ${src} (${meta})`,
    env.summary || '(no summary)',
  ]
  if (env.refs?.length) lines.push(`refs: ${env.refs.map((ref) => ref.uri).join(', ')}`)
  if (env.payload !== undefined) lines.push(`payload: ${JSON.stringify(env.payload)}`)
  lines.push('Reply ONCE via the nervebus_reply tool (it auto-routes reply_to; pass reply_to_id if queued). If delegating, let the final agent reply.')
  lines.push('Format: `STATUS: <TOKEN> - <headline>` (review:APPROVE|REQUEST_CHANGES test:PASS|FAIL task:DONE|BLOCKED info:INFO); <=12 lines; short bullets ok; no JSON/fences/logs; omit empty sections.')
  return lines.join('\n')
}

function log(ctx, level, message) {
  const logger = ctx.logger
  if (logger && typeof logger[level] === 'function') {
    logger[level](`nervebus: ${message}`)
  } else if (level === 'error') {
    console.error(`nervebus: ${message}`)
  } else if (level === 'warn') {
    console.warn(`nervebus: ${message}`)
  } else {
    console.log(`nervebus: ${message}`)
  }
}

function createConnection(agent, config) {
  return {
    target: agent,
    id: agent.id,
    url: config.url,
    token: config.token,
    team: config.team,
    ws: config.ws,
    agentName: config.agent,
    consumer: config.consumer,
    abort: new AbortController(),
    heartbeat: undefined,
    busy: agent.status === 'running',
    healthy: true,
    lastError: '',
    lastIncoming: null,
    pendingReplies: [],
    seenIds: new Set(),
    seenOrder: [],
    repliedIds: new Set(),
    repliedOrder: [],
    inFlightReplyIds: new Set(),
    alive: true,
  }
}

function isSubagentSession(agent) {
  const header = agent?.session?.header
  return header?.origin === 'subagent' || (header?.delegationDepth ?? 0) > 0
}

function isAutoJoinEligible(agent) {
  const header = agent?.session?.header
  if (header?.origin === 'subagent' || header?.origin === 'side' || header?.origin === 'rewind') return false
  return (header?.delegationDepth ?? 0) === 0
}

function connectionForAgent(ctx, connections, agent) {
  if (!agent) return undefined
  const direct = connections.get(agent.id)
  if (direct?.alive) return direct
  if (!isSubagentSession(agent)) return undefined
  let parent = agent.session?.header?.parentSession
  for (let depth = 0; parent && depth < 16; depth++) {
    const parentConnection = connections.get(parent)
    if (parentConnection?.alive) return parentConnection
    parent = ctx.agents.get(parent)?.session?.header?.parentSession
  }
  return undefined
}

function requireConnection(ctx, connections, agent) {
  const conn = connectionForAgent(ctx, connections, agent)
  if (!conn) {
    throw new Error('Not joined to Nervebus. Run /nervebus join <team> [agent] [ws] [--url <url>] or set MSGBUS_* in the Harness process environment.')
  }
  return conn
}

function markConnHealthy(ctx, conn) {
  if (!conn.healthy) {
    conn.healthy = true
    conn.lastError = ''
    log(ctx, 'info', `reconnected to ${conn.url}`)
    void publishEvent(conn, {
      kind: 'event',
      event_type: 'rejoin',
      state: conn.busy ? 'working' : 'idle',
      summary: 'dsh session reconnected',
    }).catch(() => {})
  }
}

function markConnError(ctx, conn, err) {
  conn.lastError = errMessage(err)
  if (conn.healthy) {
    conn.healthy = false
    log(ctx, 'warn', `lost connection to ${conn.url}: ${conn.lastError}. Retrying...`)
  }
}

function emitState(ctx, conn, state, summary, extra) {
  void publishEvent(conn, { kind: 'event', state, summary, ...extra }).then(
    () => {
      if (conn.abort.signal.aborted) return
      markConnHealthy(ctx, conn)
    },
    (err) => {
      if (conn.abort.signal.aborted) return
      markConnError(ctx, conn, err)
    },
  )
}

function rememberBoundedId(ids, order, id) {
  if (!id) return false
  if (ids.has(id)) return true
  ids.add(id)
  order.push(id)
  while (order.length > SEEN_ID_LIMIT) {
    const oldest = order.shift()
    if (oldest) ids.delete(oldest)
  }
  return false
}

function recordSeenId(conn, id) {
  return rememberBoundedId(conn.seenIds, conn.seenOrder, id)
}

function recordRepliedId(conn, id) {
  rememberBoundedId(conn.repliedIds, conn.repliedOrder, id)
}

function enqueueIncoming(conn, env) {
  conn.lastIncoming = env
  conn.pendingReplies.push(env)
  while (conn.pendingReplies.length > PENDING_REPLY_LIMIT) {
    conn.pendingReplies.shift()
  }
}

function selectReplyTarget(conn, replyToId) {
  if (replyToId) {
    if (conn.inFlightReplyIds.has(replyToId)) {
      throw new Error(`Reply already in progress for Nervebus message ${replyToId}`)
    }
    if (conn.repliedIds.has(replyToId)) {
      throw new Error(`Already replied to Nervebus message ${replyToId}`)
    }
    const pending = conn.pendingReplies.find((entry) => entry.id === replyToId)
    if (pending) return pending
    if (conn.lastIncoming?.id === replyToId) return conn.lastIncoming
    throw new Error(`No pending Nervebus message with id ${replyToId}`)
  }
  const pending = conn.pendingReplies.find((entry) => !entry.id || (!conn.repliedIds.has(entry.id) && !conn.inFlightReplyIds.has(entry.id)))
  if (pending) return pending
  if (conn.lastIncoming && (!conn.lastIncoming.id || (!conn.repliedIds.has(conn.lastIncoming.id) && !conn.inFlightReplyIds.has(conn.lastIncoming.id)))) {
    return conn.lastIncoming
  }
  return null
}

function commitReplyTarget(conn, original) {
  recordRepliedId(conn, original.id)
  const index = conn.pendingReplies.findIndex(
    (entry) => entry === original || (Boolean(original.id) && entry.id === original.id),
  )
  if (index >= 0) conn.pendingReplies.splice(index, 1)
  if (conn.lastIncoming === original || (Boolean(original.id) && conn.lastIncoming?.id === original.id)) {
    conn.lastIncoming = conn.pendingReplies.length > 0 ? conn.pendingReplies[conn.pendingReplies.length - 1] : null
  }
}

function eventSignals(conn, externalSignal, timeoutMs, ignoreAbort = false) {
  const signals = []
  if (!ignoreAbort) {
    signals.push(conn.abort.signal)
    if (externalSignal) signals.push(externalSignal)
  }
  signals.push(AbortSignal.timeout(timeoutMs))
  return combinedSignal(signals)
}

async function publishEvent(conn, env, externalSignal) {
  const isLeave = env.event_type === 'leave'
  const body = {
    id: env.id || generateEventId(),
    team: conn.team,
    ws: conn.ws,
    from: conn.agentName,
    ...env,
  }
  let lastErr
  for (let attempt = 0; attempt <= PUBLISH_MAX_RETRIES; attempt++) {
    if (!isLeave) {
      if (conn.abort.signal.aborted) throw new Error('Nervebus session closed')
      if (externalSignal?.aborted) throw new Error('Nervebus operation aborted')
    }
    try {
      return await fetchJson(`${conn.url}/api/events`, {
        method: 'POST',
        headers: authHeaders(conn.token, true),
        body: JSON.stringify(body),
        signal: eventSignals(conn, externalSignal, isLeave ? 1_000 : PUBLISH_TIMEOUT_MS, isLeave),
      })
    } catch (err) {
      lastErr = err
      if (err instanceof HttpError && err.status >= 400 && err.status < 500) throw err
      if (attempt < PUBLISH_MAX_RETRIES) {
        const retrySignal = isLeave
          ? AbortSignal.timeout(1_000)
          : combinedSignal([conn.abort.signal, externalSignal])
        await sleep(250 * 2 ** attempt, retrySignal)
      }
    }
  }
  throw lastErr
}

async function ackMessage(conn, token, action) {
  if (!token) return
  try {
    await fetchJson(`${conn.url}/api/inbox/ack`, {
      method: 'POST',
      headers: authHeaders(conn.token, true),
      body: JSON.stringify({ ack_token: token, action }),
      signal: combinedSignal([conn.abort.signal, AbortSignal.timeout(5_000)]),
    })
  } catch (err) {
    if (!conn.abort.signal.aborted) {
      log(conn.ctx, 'warn', `inbox ${action} failed: ${errMessage(err)}`)
    }
  }
}

async function handleIncomingMessage(ctx, conn, item) {
  const env = item.envelope
  if (env.id && conn.seenIds.has(env.id)) {
    await ackMessage(conn, item.ack_token, 'ack')
    return
  }
  const maxHops = env.max_hops && env.max_hops > 0 ? env.max_hops : DEFAULT_MAX_HOPS
  if ((env.hop ?? 0) >= maxHops) {
    emitState(ctx, conn, 'error', `hop limit exceeded (${env.hop}/${maxHops}) for ${env.id ?? ''}`, {
      trace_id: env.trace_id,
      corr_id: env.corr_id || env.id,
      reply_to: env.reply_to,
      hop: env.hop,
      max_hops: maxHops,
      payload: { reason: 'hop_limit_exceeded', event_id: env.id, hop: env.hop, max_hops: maxHops },
    })
    if (env.id) recordSeenId(conn, env.id)
    await ackMessage(conn, item.ack_token, 'ack')
    log(ctx, 'warn', `hop limit (${env.hop}/${maxHops}) dropped ${env.id}`)
    return
  }

  const message = {
    id: randomUUID(),
    role: 'user',
    content: [{ type: 'text', text: formatIncoming(env) }],
    source: { kind: 'nervebus' },
  }
  const previousLastIncoming = conn.lastIncoming
  enqueueIncoming(conn, env)
  try {
    if (!conn.alive || !conn.target) throw new Error('session is no longer live')
    conn.target.followup(message)
  } catch (err) {
    const index = conn.pendingReplies.lastIndexOf(env)
    if (index >= 0) conn.pendingReplies.splice(index, 1)
    if (conn.lastIncoming === env) conn.lastIncoming = previousLastIncoming
    log(ctx, 'warn', `wake failed for ${env.id || 'unnamed event'}: ${errMessage(err)}; leaving it unacked for redelivery`)
    return
  }
  if (env.id) recordSeenId(conn, env.id)
  await ackMessage(conn, item.ack_token, 'ack')
}

async function handlePollError(ctx, conn, err, backoff) {
  const signal = conn.abort.signal
  if (signal.aborted) return null
  if (err instanceof HttpError && (err.status === 401 || err.status === 403)) {
    log(ctx, 'error', `auth failed (${err.message}); disconnecting`)
    await leaveSession(ctx, conn, { quiet: false })
    return null
  }
  markConnError(ctx, conn, err)
  await sleep(backoff, signal)
  return Math.min(backoff * 2, 15_000)
}

async function probeReconnect(ctx, conn, signal) {
  const health = await fetchJson(`${conn.url}/healthz`, {
    signal: combinedSignal([signal, AbortSignal.timeout(PROBE_TIMEOUT_MS)]),
  })
  if (health?.ok !== true) throw new Error('/healthz did not return ok=true')
  markConnHealthy(ctx, conn)
}

async function runPollLoop(ctx, conn, query) {
  let backoff = 1_000
  const signal = conn.abort.signal
  const reqTimeoutMs = (POLL_WAIT_SECS + 15) * 1_000
  while (!signal.aborted) {
    try {
      if (!conn.healthy) {
        await probeReconnect(ctx, conn, signal)
        backoff = 1_000
      }
      const url = `${conn.url}/api/inbox?${query}&max=5&wait=${POLL_WAIT_SECS}s&auto_ack=false&deliver_new=true`
      const res = await fetchJson(url, {
        method: 'GET',
        headers: authHeaders(conn.token),
        signal: combinedSignal([signal, AbortSignal.timeout(reqTimeoutMs)]),
      })
      markConnHealthy(ctx, conn)
      backoff = 1_000
      for (const item of res.messages ?? []) {
        if (signal.aborted) return
        await handleIncomingMessage(ctx, conn, item)
      }
    } catch (err) {
      const next = await handlePollError(ctx, conn, err, backoff)
      if (next === null) return
      backoff = next
    }
  }
}

async function leaveSession(ctx, conn, options = {}) {
  if (!conn || !conn.alive) return
  conn.alive = false
  const connections = options.connections ?? conn.connections
  if (connections?.get(conn.id) === conn) connections.delete(conn.id)
  conn.abort.abort()
  if (conn.heartbeat) clearInterval(conn.heartbeat)
  try {
    await publishEvent(conn, {
      kind: 'event',
      event_type: 'leave',
      state: 'offline',
      summary: 'dsh session left',
    })
  } catch {
    // Ignore shutdown network errors.
  }
  if (!options.quiet) log(ctx, 'info', `left ${conn.team}/${conn.agentName}`)
}

async function probeConnection(url, token) {
  let health
  try {
    health = await fetchJson(`${url}/healthz`, {
      signal: AbortSignal.timeout(PROBE_TIMEOUT_MS),
    })
  } catch (err) {
    if (err instanceof HttpError) {
      const error = new Error(`Nervebus health check failed at ${url} (${err.message}). Check URL or bus-bridge status.`)
      error.retryable = err.status >= 500 || err.status === 429
      throw error
    }
    const error = new Error(`Cannot reach Nervebus at ${url}: ${errMessage(err)}`)
    error.retryable = true
    throw error
  }
  if (health?.ok !== true) {
    const error = new Error(`Endpoint ${url} is not a healthy Nervebus bus-bridge (/healthz did not return ok=true).`)
    error.retryable = true
    throw error
  }
  try {
    return await fetchJson(`${url}/api/whoami`, {
      headers: authHeaders(token),
      signal: AbortSignal.timeout(PROBE_TIMEOUT_MS),
    })
  } catch (err) {
    if (err instanceof HttpError && (err.status === 401 || err.status === 403)) {
      const error = new Error(`Authentication failed at ${url} (${err.message}). Set MSGBUS_TOKEN and retry.`)
      error.retryable = false
      throw error
    }
    const error = new Error(`Identity check (/api/whoami) failed at ${url}: ${errMessage(err)}`)
    error.retryable = err instanceof HttpError ? err.status >= 500 || err.status === 429 : true
    throw error
  }
}

async function joinSession(ctx, connections, agent, options = {}) {
  const url = normalizeUrl(options.url || process.env.MSGBUS_URL || DEFAULT_URL)
  const token = process.env.MSGBUS_TOKEN || ''
  const who = await probeConnection(url, token)
  if (ctx.agents.get(agent.id) !== agent) {
    const error = new Error('session is no longer live')
    error.retryable = false
    throw error
  }

  const team = sanitizeToken(options.team || process.env.MSGBUS_TEAM || who.team || '', 'dsh-team')
  const ws = sanitizeToken(options.ws || process.env.MSGBUS_WS || who.default_ws || team, team)
  const agentName = sanitizeToken(options.agent || process.env.MSGBUS_AGENT || who.name || `dsh-${hostname()}`, 'dsh_agent')
  const consumer = sanitizeToken(options.consumer || process.env.MSGBUS_CONSUMER || `dsh-${agentName}`, `dsh-${agentName}`)

  await leaveSession(ctx, connections.get(agent.id), { connections, quiet: true })
  const conn = createConnection(agent, { url, token, team, ws, agent: agentName, consumer })
  conn.ctx = ctx
  conn.connections = connections
  connections.set(agent.id, conn)

  conn.heartbeat = setInterval(() => {
    if (!conn.alive) return
    const kind = conn.busy ? 'working' : 'idle'
    emitState(ctx, conn, kind, `dsh session ${kind} heartbeat`, { event_type: 'heartbeat' })
  }, HEARTBEAT_MS)

  const protocolVersion = who.protocol_version && who.protocol_version > 0 ? who.protocol_version : 1
  if (protocolVersion !== EXPECTED_PROTOCOL_VERSION) {
    log(ctx, 'warn', `protocol_version mismatch: bridge=${protocolVersion} extension=${EXPECTED_PROTOCOL_VERSION} (consider updating)`)
  }
  emitState(ctx, conn, conn.busy ? 'working' : 'idle', 'dsh session online', { event_type: 'join' })
  void runPollLoop(ctx, conn, `team=${encodeURIComponent(team)}&consumer=${encodeURIComponent(consumer)}`)
  void runPollLoop(ctx, conn, `ws=${encodeURIComponent(ws)}&agent=${encodeURIComponent(agentName)}`)
  return conn
}

function autoJoinConfigured() {
  if (process.env.MSGBUS_DSH_AUTOJOIN === '0') return false
  return Boolean(process.env.MSGBUS_TEAM || (process.env.MSGBUS_AGENT && process.env.MSGBUS_WS))
}

function maybeAutoJoin(ctx, connections, autoJoin, agent) {
  if (!autoJoinConfigured() || !agent || !isAutoJoinEligible(agent)) return
  const existing = connections.get(agent.id)
  if (existing?.alive) return
  if (existing) connections.delete(agent.id)
  if (connections.size > 0) return
  if (autoJoin.pending) return
  autoJoin.pending = true
  autoJoin.agentId = agent.id
  autoJoin.attempts = 0
  autoJoin.lastError = ''
  void attemptAutoJoin(ctx, connections, autoJoin, agent)
}

function cancelAutoJoin(autoJoin) {
  if (autoJoin.timer) clearTimeout(autoJoin.timer)
  autoJoin.timer = null
  autoJoin.pending = false
  autoJoin.agentId = null
  autoJoin.attempts = 0
  autoJoin.lastError = ''
}

async function attemptAutoJoin(ctx, connections, autoJoin, agent) {
  if (!autoJoin.pending || autoJoin.agentId !== agent.id) return
  if (connections.size > 0 || ctx.agents.get(agent.id) !== agent) {
    cancelAutoJoin(autoJoin)
    return
  }
  try {
    await joinSession(ctx, connections, agent, {})
    if (autoJoin.agentId === agent.id) {
      autoJoin.pending = false
      autoJoin.agentId = null
      autoJoin.attempts = 0
      autoJoin.lastError = ''
    }
  } catch (err) {
    if (autoJoin.agentId !== agent.id) return
    autoJoin.lastError = errMessage(err)
    autoJoin.attempts += 1
    if (err?.retryable === false) {
      autoJoin.pending = false
      log(ctx, 'error', `auto-join failed for ${agent.id}: ${autoJoin.lastError}`)
      return
    }
    const delay = Math.min(1_000 * 2 ** Math.min(autoJoin.attempts - 1, 5), 30_000)
    log(ctx, 'warn', `auto-join failed for ${agent.id} (attempt ${autoJoin.attempts}): ${autoJoin.lastError}; retrying in ${delay}ms`)
    autoJoin.timer = setTimeout(() => {
      autoJoin.timer = null
      if (autoJoin.pending && autoJoin.agentId === agent.id) {
        void attemptAutoJoin(ctx, connections, autoJoin, agent)
      }
    }, delay)
    autoJoin.timer.unref?.()
  }
}

function parseJoinArgs(parts) {
  const positional = []
  let url
  let consumer
  for (let index = 0; index < parts.length; index++) {
    const part = parts[index]
    const assignment = /^--(url|consumer)=(.*)$/.exec(part)
    if (part === '--url' || part === '--consumer') {
      const value = parts[index + 1]
      if (!value || value.startsWith('-')) throw new Error(`Missing value after ${part}`)
      index += 1
      if (part === '--url') url = value
      else consumer = value
    } else if (assignment) {
      if (!assignment[2]) throw new Error(`Missing value after --${assignment[1]}=`)
      if (assignment[1] === 'url') url = assignment[2]
      else consumer = assignment[2]
    } else if (part.startsWith('-')) {
      throw new Error(`Unknown flag "${part}" (supported: --url <url>, --consumer <name>)`)
    } else {
      positional.push(part)
    }
  }
  if (positional.length > 3) {
    throw new Error('Too many positional arguments (expected <team> [agent] [ws])')
  }
  return { team: positional[0], agent: positional[1], ws: positional[2], url, consumer }
}

const publishResultSchema = {
  type: 'object',
  required: ['id', 'subject', 'seq'],
  properties: {
    id: { type: 'string' },
    subject: { type: 'string' },
    seq: { type: 'number' },
    duplicate: { type: 'boolean' },
  },
}

function publishResult(output) {
  return { content: [{ type: 'text', text: JSON.stringify(output) }] }
}

const output = {
  schema: publishResultSchema,
  render: (_args, value) => publishResult(value).content,
}

function makeTools(ctx, connections) {
  return [
    {
      name: 'nervebus_send',
      description: 'Send a request or artifact to another Nervebus team or agent. Requires a joined Nervebus session; that session sends with its configured team and agent identity.',
      parameters: {
        type: 'object',
        additionalProperties: false,
        required: ['summary'],
        properties: {
          summary: { type: 'string', description: 'Concise message summary or task instructions' },
          to_team: { type: 'string', description: 'Target team for cross-team inbox delivery' },
          to: { type: 'string', description: 'Target agent for intra-team P2P' },
          to_ws: { type: 'string', description: 'Optional target workspace hint' },
          kind: { type: 'string', enum: ['request', 'artifact'], description: 'Message kind; defaults to artifact when artifact_type, review, or ref is set' },
          artifact_type: { type: 'string', description: 'Sub-topic for kind=artifact' },
          review: { type: 'boolean', description: 'Set true to send a cross-team artifact to the L2 review gate' },
          ref: { type: 'string', description: 'External artifact URI (for payloads >64 KiB)' },
          payload: { description: 'Optional structured JSON payload (inline; omitted when unset). Bridge enforces the 64 KiB envelope limit.' },
          trace_id: { type: 'string' },
          corr_id: { type: 'string' },
          reply_to_team: { type: 'string', description: 'Origin team for multi-hop direct reply' },
          reply_to_corr: { type: 'string', description: 'Origin corr_id for multi-hop direct reply' },
          max_hops: { type: 'number', description: 'Max relay hops (default 8)' },
        },
      },
      output,
      host: 'independent',
      async execute(args, exec) {
        const conn = requireConnection(ctx, connections, exec?.agent)
        const kind = args.kind ?? (args.artifact_type || args.review || args.ref ? 'artifact' : 'request')
        const replyTo = args.reply_to_team
          ? { team: args.reply_to_team, corr_id: args.reply_to_corr }
          : undefined
        return publishEvent(conn, {
          kind,
          to_team: args.to_team,
          to: args.to,
          to_ws: args.to_ws,
          artifact_type: args.artifact_type,
          state: args.review ? 'pending_review' : undefined,
          refs: args.ref ? [{ uri: args.ref }] : undefined,
          payload: args.payload,
          trace_id: args.trace_id,
          corr_id: args.corr_id,
          reply_to: replyTo,
          max_hops: args.max_hops ?? DEFAULT_MAX_HOPS,
          summary: args.summary,
        }, exec?.signal)
      },
    },
    {
      name: 'nervebus_reply',
      description: 'Reply once to an incoming Nervebus message. It prefers the oldest pending message or the one named by reply_to_id, preserves trace_id/corr_id and hop accounting, and routes to reply_to when one is set. Do not also call nervebus_send to the same target. A subagent using its parent session\'s connection must pass reply_to_id.',
      parameters: {
        type: 'object',
        additionalProperties: false,
        required: ['summary'],
        properties: {
          summary: { type: 'string', description: 'Concise reply text' },
          reply_to_id: { type: 'string', description: 'Specific incoming message id=... to reply to' },
          to_team: { type: 'string', description: 'Override target team' },
          to: { type: 'string', description: 'Override target agent' },
          payload: { description: 'Optional structured JSON payload (inline; omitted when unset). Bridge enforces the 64 KiB envelope limit.' },
          trace_id: { type: 'string' },
          corr_id: { type: 'string' },
        },
      },
      output,
      host: 'independent',
      async execute(args, exec) {
        const conn = requireConnection(ctx, connections, exec?.agent)
        const direct = connections.get(exec?.agent?.id)
        const inherited = !(direct?.alive && direct === conn)
        if (inherited && !args.reply_to_id) {
          throw new Error('reply_to_id is required when replying through a parent session connection')
        }
        const original = selectReplyTarget(conn, args.reply_to_id)
        if (!original && !args.to_team && !args.to) {
          throw new Error('No pending Nervebus message to reply to; pass reply_to_id or explicit to_team/to')
        }
        const replyTo = original?.reply_to
        const replyTeam = replyTo?.team || original?.team
        const toTeam = args.to_team ?? (replyTeam && replyTeam !== conn.team ? replyTeam : undefined)
        const to = args.to ?? (toTeam ? undefined : replyTo?.agent || original?.from)
        if (original?.id) conn.inFlightReplyIds.add(original.id)
        try {
          const result = await publishEvent(conn, {
            kind: 'response',
            to_team: toTeam,
            to,
            to_ws: replyTo?.ws || original?.ws,
            trace_id: args.trace_id ?? original?.trace_id,
            corr_id: args.corr_id ?? replyTo?.corr_id ?? original?.corr_id ?? original?.id,
            hop: original ? (original.hop ?? 0) + 1 : 0,
            max_hops: original?.max_hops,
            summary: args.summary,
            payload: args.payload,
          }, exec?.signal)
          if (original) commitReplyTarget(conn, original)
          return result
        } finally {
          if (original?.id) conn.inFlightReplyIds.delete(original.id)
        }
      },
    },
    {
      name: 'nervebus_state',
      description: 'Report this session\'s state to the Nervebus Board. This does not open or close the connection; use /nervebus leave to disconnect.',
      parameters: {
        type: 'object',
        additionalProperties: false,
        required: ['state'],
        properties: {
          state: {
            type: 'string',
            enum: ['idle', 'working', 'blocked', 'done', 'error'],
            description: 'Current state shown on the Board',
          },
          summary: { type: 'string', description: 'Short explanation for the state' },
          trace_id: { type: 'string' },
        },
      },
      output,
      host: 'independent',
      async execute(args, exec) {
        const conn = requireConnection(ctx, connections, exec?.agent)
        return publishEvent(conn, {
          kind: 'event',
          state: args.state,
          summary: args.summary ?? '',
          trace_id: args.trace_id,
        }, exec?.signal)
      },
    },
  ]
}

function makeCommand(ctx, connections, autoJoin) {
  return {
    definitionId: 'nervebus',
    name: 'nervebus',
    description: 'Manage this session\'s Nervebus connection: join, leave, send, status.',
    input: { hint: '<join|leave|send|status> [args]' },
    async handler(invocation) {
      const parts = String(invocation.rawInput ?? '').trim().split(/\s+/).filter(Boolean)
      const sub = (parts[0] || 'status').toLowerCase()
      const agent = invocation.agent
      if (sub === 'join') {
        let options
        try {
          options = parseJoinArgs(parts.slice(1))
        } catch (err) {
          return { kind: 'error', text: `${errMessage(err)}. Usage: /nervebus join <team> [agent] [ws] [--url <url>] [--consumer <name>]` }
        }
        try {
          const conn = await joinSession(ctx, connections, agent, options)
          cancelAutoJoin(autoJoin)
          return {
            kind: 'success',
            text: `Joined Nervebus: ${conn.team}/${conn.ws}/${conn.agentName} @ ${conn.url}`,
          }
        } catch (err) {
          return { kind: 'error', text: `Nervebus join failed: ${errMessage(err)}` }
        }
      }
      if (sub === 'leave') {
        const conn = connections.get(agent.id)
        if (!conn?.alive) return { kind: 'success', text: 'Nervebus: not connected' }
        await leaveSession(ctx, conn, { connections })
        return { kind: 'success', text: `Left Nervebus (${conn.team}/${conn.agentName})` }
      }
      if (sub === 'send') {
        if (parts.length < 3) {
          return { kind: 'error', text: 'Usage: /nervebus send <to_team> <message>' }
        }
        const conn = connections.get(agent.id)
        if (!conn?.alive) {
          return { kind: 'error', text: 'Not connected. Run /nervebus join <team> [agent] [ws] [--url <url>] [--consumer <name>]' }
        }
        try {
          const res = await publishEvent(conn, {
            kind: 'request',
            to_team: parts[1],
            summary: parts.slice(2).join(' '),
            max_hops: DEFAULT_MAX_HOPS,
          })
          return { kind: 'success', text: `Sent to ${parts[1]} (seq ${res.seq})` }
        } catch (err) {
          return { kind: 'error', text: `Send failed: ${errMessage(err)}` }
        }
      }
      if (sub !== 'status') {
        return { kind: 'error', text: 'Usage: /nervebus <join|leave|send|status>' }
      }
      const conn = connections.get(agent.id)
      if (!conn?.alive) {
        if (autoJoin.agentId === agent.id && autoJoin.pending) {
          const detail = autoJoin.lastError ? `; last error: ${autoJoin.lastError}` : ''
          return { kind: 'success', text: `Nervebus: auto-join pending (attempt ${autoJoin.attempts + 1}${detail})` }
        }
        if (autoJoin.agentId === agent.id && autoJoin.lastError) {
          return { kind: 'success', text: `Nervebus: disconnected; auto-join failed: ${autoJoin.lastError}` }
        }
        return { kind: 'success', text: 'Nervebus: disconnected. Use /nervebus join <team> [agent] [ws] [--url <url>] [--consumer <name>]' }
      }
      const health = conn.healthy ? 'connected' : `reconnecting: ${conn.lastError}`
      return {
        kind: 'success',
        text: `Nervebus: ${conn.team}/${conn.ws}/${conn.agentName} @ ${conn.url} (${health}, busy=${conn.busy})`,
      }
    },
  }
}

export function apply(ctx) {
  const connections = new Map()
  const autoJoin = { pending: false, agentId: null, attempts: 0, timer: null, lastError: '' }

  for (const tool of makeTools(ctx, connections)) {
    ctx.effect(() => ctx.tools.register(tool), `nervebus: ${tool.name}`)
  }
  ctx.effect(() => ctx.commands.register(makeCommand(ctx, connections, autoJoin)), 'nervebus: command')

  ctx.on('agent/created', ({ agent }) => {
    maybeAutoJoin(ctx, connections, autoJoin, agent)
  })
  ctx.on('agent/disposed', ({ agent }) => {
    if (autoJoin.agentId === agent.id) cancelAutoJoin(autoJoin)
    const conn = connections.get(agent.id)
    if (conn) void leaveSession(ctx, conn, { connections, quiet: true })
  })
  ctx.on('agent/status', ({ agent, status }) => {
    const conn = connections.get(agent.id)
    if (!conn?.alive) return
    conn.busy = status === 'running'
    emitState(ctx, conn, conn.busy ? 'working' : 'idle', `dsh session ${conn.busy ? 'working' : 'idle'}`)
  })

  ctx.effect(() => {
    for (const agent of ctx.agents.list()) maybeAutoJoin(ctx, connections, autoJoin, agent)
    return () => {
      cancelAutoJoin(autoJoin)
      for (const conn of connections.values()) {
        void leaveSession(ctx, conn, { connections, quiet: true })
      }
      connections.clear()
    }
  }, 'nervebus: session connections')
}
