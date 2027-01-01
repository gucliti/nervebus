/**
 * Nervebus integration for DeepSeek Harness.
 *
 * Host-only bundle: registers the Nervebus tools and `/nervebus` command for
 * every live session, holds one persistent hub stream, and
 * wakes idle sessions with `agent.followup()` when work arrives.
 *
 * `MSGBUS_*` environment variables mirror the Pi integration:
 *   MSGBUS_URL (default http://127.0.0.1:8081), MSGBUS_TOKEN,
 *   MSGBUS_TEAM, MSGBUS_WS, MSGBUS_AGENT
 *   MSGBUS_DEDUP_FILE (explicit durable dedup path), MSGBUS_DEDUP_DIR (test/override dir)
 *
 * Durable dedup files are single-owner per bridge URL + identity; do not share one file
 * between two live processes. This bundle talks to the bridge hub only: /hub/join, the
 * persistent /hub/agent stream, batched /hub/ack and /hub/leave. A bridge without hub_v2 is rejected.
 *
 * Set `MSGBUS_DSH_AUTOJOIN=0` to disable automatic joining from those
 * variables. Without an invitation, join explicitly:
 *   /nervebus join <team> [agent] [ws] [--url <url>]
 */

import { randomUUID } from 'node:crypto'
import { closeSync, existsSync, fsyncSync, mkdirSync, openSync, readFileSync, renameSync, unlinkSync, writeSync } from 'node:fs'
import { hostname, tmpdir } from 'node:os'
import { dirname, join as pathJoin } from 'node:path'

const DEFAULT_URL = 'http://127.0.0.1:8081'
const PROBE_TIMEOUT_MS = 3_000
const PUBLISH_TIMEOUT_MS = 10_000
const PUBLISH_MAX_RETRIES = 2
const SEEN_ID_LIMIT = 2_048
const PENDING_REPLY_LIMIT = 64
const DEDUP_FLUSH_MS = 1_000
const DEDUP_BATCH_SIZE = 256
const HUB_ACK_FLUSH_MS = 100
const HUB_ACK_BATCH_SIZE = 64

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

// DurableDedup mirrors the runner's store: loaded IDs are the in-memory fast path,
// MarkDone appends to a pending batch, and a background flush writes the batch with one
// fsync. A crash can lose an unflushed batch and re-execute those IDs (at-least-once).
class DurableDedup {
  constructor(file, onError) {
    this.file = file
    this.onError = onError
    this.order = []
    this.set = new Set()
    this.pending = []
    this.compactNeeded = false
    this.timer = undefined
    const loaded = this.load()
    this.loaded = loaded
    this.order = [...loaded]
    this.set = new Set(loaded)
    this.timer = setInterval(() => this.flush(), DEDUP_FLUSH_MS)
    this.timer.unref?.()
  }

  report(message) {
    if (this.onError) this.onError(message)
  }

  load() {
    let raw
    try {
      if (!existsSync(this.file)) return []
      raw = readFileSync(this.file, 'utf8')
    } catch (err) {
      this.report(`load ${this.file} failed: ${errMessage(err)}`)
      return []
    }
    const seen = new Set()
    const order = []
    for (const line of raw.split('\n')) {
      if (!line.trim()) continue
      try {
        const parsed = JSON.parse(line)
        if (!parsed.id || seen.has(parsed.id)) continue
        seen.add(parsed.id)
        order.push(parsed.id)
      } catch {
        // Ignore a partial or corrupt tail line.
      }
    }
    if (order.length > SEEN_ID_LIMIT) {
      this.compactNeeded = true
      return order.slice(-SEEN_ID_LIMIT)
    }
    return order
  }

  writeIDs(file, ids, flags) {
    const dir = dirname(file)
    if (dir) mkdirSync(dir, { recursive: true })
    const fd = openSync(file, flags, 0o600)
    try {
      const ts = new Date().toISOString()
      // Prefix every record with a newline, matching the runner: a crash-truncated
      // tail then cannot swallow the next batch when it is appended.
      writeSync(fd, ids.map((id) => '\n' + JSON.stringify({ id, ts }) + '\n').join(''))
      fsyncSync(fd)
    } finally {
      closeSync(fd)
    }
  }

  append(ids) {
    if (ids.length === 0) return
    this.writeIDs(this.file, ids, 'a')
  }

  compact() {
    const tmp = `${this.file}.${process.pid}.tmp`
    try {
      this.writeIDs(tmp, this.order, 'w')
      renameSync(tmp, this.file)
    } catch (err) {
      try {
        unlinkSync(tmp)
      } catch {
        // Ignore cleanup failure.
      }
      throw err
    }
  }

  mark(id) {
    if (!id || this.set.has(id)) return
    this.set.add(id)
    this.order.push(id)
    this.pending.push(id)
    while (this.order.length > SEEN_ID_LIMIT) {
      const oldest = this.order.shift()
      if (oldest) this.set.delete(oldest)
      this.compactNeeded = true
    }
    if (this.pending.length >= DEDUP_BATCH_SIZE) this.flush()
  }

  flush() {
    if (this.pending.length === 0 && !this.compactNeeded) return
    const pending = this.pending
    this.pending = []
    const compact = this.compactNeeded
    this.compactNeeded = false
    try {
      if (compact) this.compact()
      else this.append(pending)
    } catch (err) {
      this.pending = pending.concat(this.pending)
      if (compact) this.compactNeeded = true
      this.report(`flush ${this.file} failed: ${errMessage(err)}`)
    }
  }

  close() {
    if (this.timer) clearInterval(this.timer)
    this.timer = undefined
    this.flush()
  }
}

// The default dedup file is single-owner per (bridge URL, team, workspace, agent).
// Two live processes using the same identity against the same bridge must not share it;
// give each a distinct MSGBUS_DEDUP_FILE (or identity). No cross-process lock is taken.
function dedupFilePath(url, team, ws, agent) {
  const explicit = process.env.MSGBUS_DEDUP_FILE
  if (explicit) return explicit
  const urlKey = sanitizeToken(new URL(url).host, 'bridge')
  const base = `${urlKey}-${sanitizeToken(team, 'team')}-${sanitizeToken(ws, 'ws')}-${sanitizeToken(agent, 'agent')}`
  const dir = process.env.MSGBUS_DEDUP_DIR
  return dir ? pathJoin(dir, `nervebus-dedup-${base}.jsonl`) : pathJoin(tmpdir(), `nervebus-dedup-${base}.jsonl`)
}

// decodeErrorBody shows a bridge error body {"error":"text"} (the only key) as its text, so the
// \u003e escapes and the JSON wrapper do not reach the model; any other body is kept as received.
function decodeErrorBody(body) {
  try {
    const parsed = JSON.parse(body)
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
      const keys = Object.keys(parsed)
      const text = parsed.error
      if (keys.length === 1 && keys[0] === 'error' && typeof text === 'string' && text.trim()) return text.trim()
    }
  } catch {
    // not JSON, or cut at the display limit: keep the raw text
  }
  return body
}

class HttpError extends Error {
  constructor(status, body) {
    const shown = decodeErrorBody(body.trim()).slice(0, 200).replace(/\s+/g, ' ').trim()
    super(`HTTP ${status}${shown ? `: ${shown}` : ''}`)
    this.status = status
  }
}

async function fetchJson(url, init) {
  const res = await fetch(url, init)
  const text = await res.text()
  if (!res.ok) {
    throw new HttpError(res.status, text)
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

// formatReplyTo renders reply_to as team[/ws][/agent][#corr_id], skipping empty segments.
function formatReplyTo(rt) {
  if (!rt?.team) return ''
  const path = [rt.team, rt.ws, rt.agent].filter(Boolean).join('/')
  return rt.corr_id ? `${path}#${rt.corr_id}` : path
}

// Incoming payload is data the sender attached, not text to repeat: it gets its own labeled
// block so a reply does not paste it into the summary.
function formatPayloadBlock(payload) {
  return ['[received envelope.payload (structured data; do NOT paste it into your summary)]', JSON.stringify(payload), '[end envelope.payload]']
}

// normalizePayload pins the wire contract for the `payload` argument to a JSON value that is
// not a string. Models sometimes pass a JSON-encoded string ("{\"a\":1}") instead of the object
// {a:1}; the bridge accepts both, so the stored payload would be inconsistent. A string that
// parses to a plain object ({...}) is parsed to that object before publish. A string that is
// not a JSON object (a number, a bare string, an array, or invalid JSON) is left as-is: it is
// a legitimate JSON value, not a mis-encoded object. Mirrors the Pi plugin.
function normalizePayload(payload) {
  if (typeof payload !== 'string') return payload
  const trimmed = payload.trim()
  if (!trimmed.startsWith('{')) return payload
  try {
    const parsed = JSON.parse(trimmed)
    if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) return parsed
  } catch {
    // Not valid JSON: keep the string as a literal JSON value.
  }
  return payload
}

const REPLY_GUIDANCE =
  "Reply ONCE via the nervebus_reply tool (auto-routes reply_to). Pass reply_to_id=<the id= value above, evt_...> when several messages are pending. Put structured JSON in the tool's payload argument, never inside summary. If the body says no reply is needed (or is a pure receipt, Rule 8), do NOT reply (the body wins over this footer). If forwarding/delegating a relay via nervebus_send, pass parent_id=<this id> with inherit_reply_to=true (keeps the original reply_to) and do NOT also call nervebus_reply — let the final agent reply."

const FORWARD_NOTE =
  'reply_to is not the sender: nervebus_reply (reply_to_id=<id>) answers reply_to directly; to forward the work instead, call nervebus_send with parent_id=<id> and inherit_reply_to=true, and send no reply.'

// formatHop shows the hop budget once a relay has started (hop > 0) or when it is not the default.
function formatHop(env) {
  const hop = env.hop ?? 0
  if (hop === 0 && (env.max_hops === undefined || env.max_hops === DEFAULT_MAX_HOPS)) return ''
  return `hop=${hop}/${env.max_hops ?? DEFAULT_MAX_HOPS}`
}

// replyToElsewhere reports a reply_to that targets someone other than the sender (a relayed request).
function replyToElsewhere(env) {
  const rt = env.reply_to
  if (!rt) return false
  return rt.team !== env.team || (!!rt.ws && rt.ws !== env.ws) || (!!rt.agent && rt.agent !== env.from)
}

// hopBudgetExhausted reports a message that can be neither answered nor forwarded: a reply or
// a relay is hop+1, and the bridge refuses hop >= max_hops.
function hopBudgetExhausted(env) {
  return (env.hop ?? 0) + 1 >= (env.max_hops && env.max_hops > 0 ? env.max_hops : DEFAULT_MAX_HOPS)
}

function formatHeader(src, self, meta) {
  return self ? `[Nervebus] from ${src} -> you (${self}) (${meta})` : `[Nervebus] ${src} (${meta})`
}

function formatIncoming(env, self) {
  const src = [env.team, env.ws, env.from].filter(Boolean).join('/')
  const meta = [
    env.id ? `id=${env.id}` : '',
    `kind=${env.kind}`,
    env.trace_id ? `trace=${env.trace_id}` : '',
    env.corr_id ? `corr=${env.corr_id}` : '',
    env.delivery ? `delivery=${env.delivery}` : '',
    formatHop(env),
    formatReplyTo(env.reply_to) ? `reply_to=${formatReplyTo(env.reply_to)}` : '',
    env.no_reply ? 'no_reply' : '',
  ].filter(Boolean).join(' ')
  const lines = [
    formatHeader(src, self, meta),
    env.summary || '(no summary)',
  ]
  if (env.refs?.length) lines.push(`refs: ${env.refs.map((ref) => ref.uri).join(', ')}`)
  if (env.payload !== undefined) lines.push(...formatPayloadBlock(env.payload))
  const formatBody = '`STATUS: <TOKEN> - <headline>` (TOKEN: APPROVE|REQUEST_CHANGES|PASS|FAIL|DONE|BLOCKED|INFO); <=12 logical lines; <=1200 chars; details in flat payload (<=64 KiB).'
  if (env.no_reply) {
    lines.push('No reply expected (no_reply): do not call nervebus_reply for this message.')
  } else if (env.kind === 'response' || env.kind === 'event') {
    lines.push('Receipt/event — do not reply unless the body asks a question or requests work/a reply (Rule 8).')
    lines.push(`Format (if replying): ${formatBody}`)
  } else {
    if (hopBudgetExhausted(env)) {
      lines.push(`Hop budget reached (hop=${env.hop ?? 0}/${env.max_hops && env.max_hops > 0 ? env.max_hops : DEFAULT_MAX_HOPS}): do not call nervebus_reply or forward with parent_id=<id>; any further hop would exceed max_hops.`)
    } else {
      // The relay note comes first: reply_to is elsewhere, so "Reply ONCE" must not read as
      // an order to answer the sender.
      if (replyToElsewhere(env)) lines.push(FORWARD_NOTE)
      lines.push(REPLY_GUIDANCE)
      lines.push(`Format: ${formatBody}`)
    }
  }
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
    hubAckPending: [],
    hubAckTimer: undefined,
    dedup: undefined,
    abort: new AbortController(),
    busy: agent.status === 'running',
    healthy: true,
    lastError: '',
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
  // Fire-and-forget: callers may chain on the returned promise, but an unobserved failure
  // must never become an unhandled rejection.
  const p = publishEvent(conn, { kind: 'event', state, summary, ...extra })
  void p.then(
    () => {
      if (!conn.abort.signal.aborted) markConnHealthy(ctx, conn)
    },
    (err) => {
      if (!conn.abort.signal.aborted) markConnError(ctx, conn, err)
    },
  )
  return p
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
  const duplicate = rememberBoundedId(conn.seenIds, conn.seenOrder, id)
  if (!duplicate) conn.dedup?.mark(id)
  return duplicate
}

function recordNoReplyId(conn, id) {
  rememberBoundedId(conn.noReplyIds, conn.noReplyOrder, id)
}

function recordRepliedId(conn, id) {
  rememberBoundedId(conn.repliedIds, conn.repliedOrder, id)
}

// enqueueIncoming queues env for reply. Past PENDING_REPLY_LIMIT the oldest entry that is not
// mid-reply is evicted (an in-flight reply stays retryable if its publish fails); evicted entries
// are returned so the caller can warn. The rollback restores the queue and lastIncoming.
function enqueueIncoming(conn, env) {
  const previousLastIncoming = conn.lastIncoming
  const previousQueue = conn.pendingReplies.slice()
  const evicted = []
  conn.lastIncoming = env
  conn.pendingReplies.push(env)
  while (conn.pendingReplies.length > PENDING_REPLY_LIMIT) {
    const index = conn.pendingReplies.findIndex((entry) => entry !== env && (!entry.id || !conn.inFlightReplyIds.has(entry.id)))
    if (index < 0) break
    evicted.push(...conn.pendingReplies.splice(index, 1))
  }
  const rollback = () => {
    conn.pendingReplies.splice(0, conn.pendingReplies.length, ...previousQueue)
    conn.lastIncoming = previousLastIncoming
  }
  return { rollback, evicted }
}

// queueForReply makes env replyable. A no_reply message and a message with no hop budget left
// never enter the pending-reply queue, so a default nervebus_reply cannot pick them or be blocked
// by them; their ids are remembered to give a precise refusal.
function queueForReply(conn, env) {
  if (env.no_reply) {
    recordNoReplyId(conn, env.id)
    return { rollback: () => {}, evicted: [] }
  }
  if (hopBudgetExhausted(env)) {
    rememberBoundedId(conn.hopExhaustedIds, conn.hopExhaustedOrder, env.id)
    return { rollback: () => {}, evicted: [] }
  }
  return enqueueIncoming(conn, env)
}

function selectReplyTarget(conn, replyToId) {
  if (replyToId) {
    if (conn.noReplyIds.has(replyToId)) {
      throw new Error(`Nervebus message ${replyToId} is marked no_reply; do not reply to it`)
    }
    if (conn.hopExhaustedIds.has(replyToId)) {
      throw new Error(`Hop budget exhausted for Nervebus message ${replyToId} (hop+1 >= max_hops): do not reply to it or forward it`)
    }
    if (conn.inFlightReplyIds.has(replyToId)) {
      throw new Error(`Reply already in progress for Nervebus message ${replyToId}`)
    }
    if (conn.repliedIds.has(replyToId)) {
      throw new Error(`Already replied to Nervebus message ${replyToId}`)
    }
    if (conn.forwardedIds.has(replyToId)) {
      throw new Error(`Already forwarded Nervebus message ${replyToId}; let the final recipient reply`)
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
  removePending(conn, original)
}

// consumeForwarded takes a relay parent that was forwarded with inherit_reply_to out of the
// pending replies: the final recipient answers it, so a later nervebus_reply must neither pick
// it by default nor answer it by id.
function consumeForwarded(conn, parent) {
  rememberBoundedId(conn.forwardedIds, conn.forwardedOrder, parent.id)
  removePending(conn, parent)
}

function removePending(conn, original) {
  const index = conn.pendingReplies.findIndex(
    (entry) => entry === original || (Boolean(original.id) && entry.id === original.id),
  )
  if (index >= 0) conn.pendingReplies.splice(index, 1)
  if (conn.lastIncoming === original || (Boolean(original.id) && conn.lastIncoming?.id === original.id)) {
    conn.lastIncoming = conn.pendingReplies.length > 0 ? conn.pendingReplies[conn.pendingReplies.length - 1] : null
  }
}

// ReplyCarry is the reply state a rejoin of the same url+identity keeps: a message already
// shown to the model stays repliable by id, and an answered or forwarded one stays refused.
// An explicit leave drops it. Carries live per connections map and per session id.
const replyCarryByConnections = new WeakMap()

function replyCarryFor(connections) {
  let carry = replyCarryByConnections.get(connections)
  if (!carry) {
    carry = new Map()
    replyCarryByConnections.set(connections, carry)
  }
  return carry
}

function carryKey(url, team, ws, agent) {
  return [url, team, ws, agent].join('\u0000')
}

function captureReplyCarry(conn, connections) {
  if (!conn || !connections) return
  replyCarryFor(connections).set(conn.id, {
    key: carryKey(conn.url, conn.team, conn.ws, conn.agentName),
    lastIncoming: conn.lastIncoming,
    pendingReplies: conn.pendingReplies.slice(),
    repliedIds: conn.repliedOrder.slice(),
    noReplyIds: conn.noReplyOrder.slice(),
    forwardedIds: conn.forwardedOrder.slice(),
    hopExhaustedIds: conn.hopExhaustedOrder.slice(),
  })
}

// restoreReplyCarry seeds a fresh connection with the carried reply state when it is the same
// identity, and always consumes the carry.
function restoreReplyCarry(conn, connections) {
  const carries = replyCarryFor(connections)
  const carry = carries.get(conn.id)
  carries.delete(conn.id)
  if (!carry || carry.key !== carryKey(conn.url, conn.team, conn.ws, conn.agentName)) return
  conn.lastIncoming = carry.lastIncoming
  conn.pendingReplies = carry.pendingReplies.slice()
  for (const id of carry.repliedIds) rememberBoundedId(conn.repliedIds, conn.repliedOrder, id)
  for (const id of carry.noReplyIds) rememberBoundedId(conn.noReplyIds, conn.noReplyOrder, id)
  for (const id of carry.forwardedIds) rememberBoundedId(conn.forwardedIds, conn.forwardedOrder, id)
  for (const id of carry.hopExhaustedIds) rememberBoundedId(conn.hopExhaustedIds, conn.hopExhaustedOrder, id)
}

function clearReplyCarry(connections, agentId) {
  if (connections && agentId) replyCarryFor(connections).delete(agentId)
}

function eventSignals(conn, externalSignal, timeoutMs) {
  const signals = [conn.abort.signal]
  if (externalSignal) signals.push(externalSignal)
  signals.push(AbortSignal.timeout(timeoutMs))
  return combinedSignal(signals)
}

async function publishEvent(conn, env, externalSignal) {
  const body = {
    id: env.id || generateEventId(),
    team: conn.team,
    ws: conn.ws,
    from: conn.agentName,
    ...env,
  }
  let lastErr
  for (let attempt = 0; attempt <= PUBLISH_MAX_RETRIES; attempt++) {
    if (conn.abort.signal.aborted) throw new Error('Nervebus session closed')
    if (externalSignal?.aborted) throw new Error('Nervebus operation aborted')
    try {
      return await fetchJson(`${conn.url}/api/events`, {
        method: 'POST',
        headers: authHeaders(conn.token, true),
        body: JSON.stringify(body),
        signal: eventSignals(conn, externalSignal, PUBLISH_TIMEOUT_MS),
      })
    } catch (err) {
      lastErr = err
      if (err instanceof HttpError && err.status >= 400 && err.status < 500) throw err
      if (attempt < PUBLISH_MAX_RETRIES) {
        const retrySignal = combinedSignal([conn.abort.signal, externalSignal])
        await sleep(250 * 2 ** attempt, retrySignal)
      }
    }
  }
  throw lastErr
}

async function ackMessage(conn, token, action) {
  if (!token) return
  // The hub redelivers an unacked message, so a nak is simply "do not ack".
  if (action === 'ack') queueHubAck(conn, token)
}

function isExpiredEnvelope(env, nowMs = Date.now()) {
  if (!env?.expires_at || typeof env.expires_at !== 'string') return false
  const ts = Date.parse(env.expires_at)
  return Number.isFinite(ts) && ts <= nowMs
}

function queueHubAck(conn, id) {
  if (!id) return
  conn.hubAckPending.push(id)
  if (conn.hubAckPending.length >= HUB_ACK_BATCH_SIZE) void flushHubAcks(conn)
}

async function flushHubAcks(conn) {
  if (conn.hubAckPending.length === 0) return
  const ids = conn.hubAckPending
  conn.hubAckPending = []
  try {
    await fetchJson(`${conn.url}/hub/ack`, {
      method: 'POST',
      headers: authHeaders(conn.token, true),
      body: JSON.stringify(ids),
      signal: AbortSignal.timeout(5_000),
    })
  } catch (err) {
    conn.hubAckPending = ids.concat(conn.hubAckPending)
    if (!conn.abort.signal.aborted) {
      log(conn.ctx, 'warn', `hub ack failed: ${errMessage(err)}`)
    }
  }
}

async function hubJoin(conn) {
  try {
    await fetchJson(`${conn.url}/hub/join`, {
      method: 'POST',
      headers: authHeaders(conn.token, true),
      body: '{}',
      signal: combinedSignal([conn.abort.signal, AbortSignal.timeout(PROBE_TIMEOUT_MS)]),
    })
  } catch (err) {
    if (err instanceof HttpError && (err.status === 401 || err.status === 403)) {
      const error = new Error(`Authentication failed at ${conn.url} (${err.message}). Set MSGBUS_TOKEN and retry.`)
      error.retryable = false
      throw error
    }
    throw err
  }
}

async function consumeHubStream(res, onFrame) {
  if (!res.body) throw new Error('hub stream has no body')
  const reader = res.body.getReader()
  const decoder = new TextDecoder()
  let buffer = ''
  for (;;) {
    const { value, done } = await reader.read()
    if (done) break
    buffer += decoder.decode(value, { stream: true })
    for (;;) {
      const nl = buffer.indexOf('\n')
      if (nl < 0) break
      const line = buffer.slice(0, nl).trim()
      buffer = buffer.slice(nl + 1)
      if (line) await onFrame(JSON.parse(line))
    }
  }
  buffer += decoder.decode()
  const tail = buffer.trim()
  if (tail) await onFrame(JSON.parse(tail))
}

async function runHubLoop(ctx, conn) {
  let backoff = 1_000
  let needJoin = false // connect already opened the initial lease
  const signal = conn.abort.signal
  while (!signal.aborted) {
    try {
      if (needJoin) await hubJoin(conn)
      needJoin = true
      const res = await fetch(`${conn.url}/hub/agent`, {
        method: 'GET',
        headers: authHeaders(conn.token),
        signal,
      })
      if (!res.ok) {
        const text = await res.text()
        throw new HttpError(res.status, text)
      }
      markConnHealthy(ctx, conn)
      backoff = 1_000
      await consumeHubStream(res, async (frame) => {
        if (signal.aborted) return
        await handleIncomingMessage(ctx, conn, {
          seq: frame.seq,
          subject: frame.kind,
          num_delivered: frame.num_delivered ?? 1,
          ack_token: frame.id,
          envelope: frame.env,
        })
      })
      throw new Error('hub stream ended')
    } catch (err) {
      const next = await handlePollError(ctx, conn, err, backoff)
      if (next === null) return
      backoff = next
    }
  }
}

// isOwnMail reports a broadcast or direct message this session itself sent. An agent's
// identity is team+ws+name and the bridge forces from to the token name, so a match is always us.
function isOwnMail(conn, env) {
  return (env.delivery === 'broadcast' || env.delivery === 'direct') && env.from === conn.agentName && env.ws === conn.ws && (env.team ?? conn.team) === conn.team
}

async function handleIncomingMessage(ctx, conn, item) {
  const env = item.envelope
  if (env.id && conn.seenIds.has(env.id)) {
    await ackMessage(conn, item.ack_token, 'ack')
    return
  }
  if (isExpiredEnvelope(env)) {
    if (env.id) recordSeenId(conn, env.id)
    await ackMessage(conn, item.ack_token, 'ack')
    log(ctx, 'warn', `skipped expired message ${env.id || 'unnamed'} (expires_at=${env.expires_at})`)
    return
  }
  if (isOwnMail(conn, env)) {
    // A broadcast reaches its sender too, and a direct message can only name its own sender
    // by mistake; the sender needs no copy of its own message. Queue work is never dropped here.
    if (env.id) recordSeenId(conn, env.id)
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
    content: [{ type: 'text', text: formatIncoming(env, [conn.team, conn.ws, conn.agentName].filter(Boolean).join('/')) }],
    source: { kind: 'nervebus' },
  }
  const { rollback, evicted } = queueForReply(conn, env)
  try {
    if (!conn.alive || !conn.target) throw new Error('session is no longer live')
    conn.target.followup(message)
  } catch (err) {
    rollback()
    log(ctx, 'warn', `wake failed for ${env.id || 'unnamed event'}: ${errMessage(err)}; leaving it unacked for redelivery`)
    return
  }
  for (const dropped of evicted) {
    log(ctx, 'warn', `pending-reply queue full (${PENDING_REPLY_LIMIT}): ${dropped.id || 'unnamed event'} can no longer be replied to by id`)
  }
  if (env.id) recordSeenId(conn, env.id)
  await ackMessage(conn, item.ack_token, 'ack')
}

async function handlePollError(ctx, conn, err, backoff) {
  const signal = conn.abort.signal
  if (signal.aborted) return null
  if (err?.retryable === false) {
    log(ctx, 'error', `hub authentication failed (${errMessage(err)}); disconnecting`)
    await leaveSession(ctx, conn, { quiet: false })
    return null
  }
  if (err instanceof HttpError && (err.status === 401 || err.status === 403)) {
    log(ctx, 'error', `auth failed (${err.message}); disconnecting`)
    await leaveSession(ctx, conn, { quiet: false })
    return null
  }
  markConnError(ctx, conn, err)
  await sleep(backoff, signal)
  return Math.min(backoff * 2, 15_000)
}

async function leaveSession(ctx, conn, options = {}) {
  if (!conn || !conn.alive) return
  const connections = options.connections ?? conn.connections
  if (options.captureReplyCarry) captureReplyCarry(conn, connections)
  else clearReplyCarry(connections, conn.id)
  conn.alive = false
  if (connections?.get(conn.id) === conn) connections.delete(conn.id)
  conn.abort.abort()
  if (conn.hubAckTimer) clearInterval(conn.hubAckTimer)
  await flushHubAcks(conn)
  conn.dedup?.close()
  try {
    await fetchJson(`${conn.url}/hub/leave`, {
      method: 'POST',
      headers: authHeaders(conn.token, true),
      body: '{}',
      signal: AbortSignal.timeout(2_000),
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

// Join generation: only the newest join/leave/autoJoin attempt may install a connection.
// A stale attempt aborts after each await without touching `connections`.
function beginJoin(autoJoin) {
  const gen = ++autoJoin.gen
  return { isCurrent: () => autoJoin.gen === gen }
}

function assertCurrentJoin(options) {
  if (options.isCurrent && !options.isCurrent()) {
    throw Object.assign(new Error('join superseded by a newer join or leave'), { stale: true, retryable: false })
  }
}

async function joinSession(ctx, connections, agent, options = {}) {
  const url = normalizeUrl(options.url || process.env.MSGBUS_URL || DEFAULT_URL)
  const token = process.env.MSGBUS_TOKEN || ''
  const who = await probeConnection(url, token)
  assertCurrentJoin(options)
  if (!Array.isArray(who.capabilities) || !who.capabilities.includes('hub_v2')) {
    if (who.auth_enabled === false) {
      throw Object.assign(
        new Error(`Bridge at ${url} runs without token authentication; hub v2 requires auth. Restart bus-bridge with -auth-file and set MSGBUS_TOKEN.`),
        { retryable: false },
      )
    }
    throw Object.assign(new Error(`Bridge at ${url} does not advertise hub_v2; upgrade bus-bridge.`), { retryable: false })
  }
  if (ctx.agents.get(agent.id) !== agent) {
    const error = new Error('session is no longer live')
    error.retryable = false
    throw error
  }
  // The hub binds the stream to the token identity, so whoami wins over options.
  const team = sanitizeToken(who.team || options.team || process.env.MSGBUS_TEAM || '', 'dsh-team')
  const ws = sanitizeToken(who.default_ws || options.ws || process.env.MSGBUS_WS || team, team)
  const agentName = sanitizeToken(who.name || options.agent || process.env.MSGBUS_AGENT || `dsh-${hostname()}`, 'dsh_agent')

  await leaveSession(ctx, connections.get(agent.id), { connections, quiet: true, captureReplyCarry: true })
  assertCurrentJoin(options)
  const conn = createConnection(agent, { url, token, team, ws, agent: agentName })
  conn.ctx = ctx
  conn.connections = connections
  const dedup = new DurableDedup(dedupFilePath(url, team, ws, agentName), (message) => log(ctx, 'warn', message))
  for (const id of dedup.loaded) rememberBoundedId(conn.seenIds, conn.seenOrder, id)
  conn.dedup = dedup
  restoreReplyCarry(conn, connections)

  try {
    await hubJoin(conn)
    assertCurrentJoin(options)
  } catch (err) {
    conn.alive = false
    conn.abort.abort()
    dedup.close()
    throw err
  }
  connections.set(agent.id, conn)

  const protocolVersion = who.protocol_version && who.protocol_version > 0 ? who.protocol_version : 1
  if (protocolVersion !== EXPECTED_PROTOCOL_VERSION) {
    log(ctx, 'warn', `protocol_version mismatch: bridge=${protocolVersion} extension=${EXPECTED_PROTOCOL_VERSION} (consider updating)`)
  }
  conn.hubAckTimer = setInterval(() => {
    void flushHubAcks(conn)
  }, HUB_ACK_FLUSH_MS)
  conn.hubAckTimer.unref?.()
  void runHubLoop(ctx, conn)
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
  const { isCurrent } = beginJoin(autoJoin)
  const myGen = autoJoin.gen
  autoJoin.lastGen = myGen
  try {
    await joinSession(ctx, connections, agent, { isCurrent })
    if (autoJoin.agentId === agent.id) {
      autoJoin.pending = false
      autoJoin.agentId = null
      autoJoin.attempts = 0
      autoJoin.lastError = ''
    }
  } catch (err) {
    handleAutoJoinFailure(ctx, connections, autoJoin, agent, err, myGen)
  }
}

function handleAutoJoinFailure(ctx, connections, autoJoin, agent, err, myGen) {
  if (err?.stale) {
    // Superseded: release the pending slot unless a newer auto-join attempt owns it.
    if (autoJoin.agentId === agent.id && autoJoin.lastGen === myGen) cancelAutoJoin(autoJoin)
    return
  }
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

function parseJoinArgs(parts) {
  const positional = []
  let url
  for (let index = 0; index < parts.length; index++) {
    const part = parts[index]
    const assignment = /^--(url)=(.*)$/.exec(part)
    if (part === '--url') {
      const value = parts[index + 1]
      if (!value || value.startsWith('-')) throw new Error(`Missing value after ${part}`)
      index += 1
      url = value
    } else if (assignment) {
      if (!assignment[2]) throw new Error(`Missing value after --${assignment[1]}=`)
      url = assignment[2]
    } else if (part.startsWith('-')) {
      throw new Error(`Unknown flag "${part}" (supported: --url <url>)`)
    } else {
      positional.push(part)
    }
  }
  if (positional.length > 3) {
    throw new Error('Too many positional arguments (expected <team> [agent] [ws])')
  }
  return { team: positional[0], agent: positional[1], ws: positional[2], url }
}

const publishResultSchema = {
  type: 'object',
  required: ['id', 'subject', 'seq'],
  properties: {
    id: { type: 'string' },
    subject: { type: 'string' },
    seq: { type: 'number' },
    duplicate: { type: 'boolean' },
    // The metadata nervebus_send / nervebus_reply actually published; each key appears only
    // when it has a value (no_reply only when true).
    kind: { type: 'string' },
    delivery: { type: 'string' },
    to_team: { type: 'string' },
    to_ws: { type: 'string' },
    to: { type: 'string' },
    trace_id: { type: 'string' },
    corr_id: { type: 'string' },
    parent_id: { type: 'string' },
    hop: { type: 'number' },
    max_hops: { type: 'number' },
    reply_to: { type: 'object' },
    no_reply: { type: 'boolean' },
  },
}

const ECHOED_KEYS = ['kind', 'delivery', 'to_team', 'to_ws', 'to', 'trace_id', 'corr_id', 'parent_id', 'hop', 'max_hops', 'reply_to']

// echoPublished adds the metadata that was actually published to the publish result, so the
// caller sees the effective routing and thread without a second lookup. Undefined values are
// left out, and no_reply only when set.
function echoPublished(result, sent) {
  const echo = {}
  for (const key of ECHOED_KEYS) {
    if (sent[key] !== undefined) echo[key] = sent[key]
  }
  if (sent.no_reply) echo.no_reply = true
  return { ...result, ...echo }
}

function publishResult(output) {
  return { content: [{ type: 'text', text: JSON.stringify(output) }] }
}

// statusResultSchema is the nervebus_status result. Every key is optional because a
// disconnected session answers {connected:false} only.
const statusResultSchema = {
  type: 'object',
  required: ['connected'],
  properties: {
    connected: { type: 'boolean' },
    team: { type: 'string' },
    ws: { type: 'string' },
    agent: { type: 'string' },
    url: { type: 'string' },
    healthy: { type: 'boolean' },
    busy: { type: 'boolean' },
    last_error: { type: 'string' },
  },
}

// statusOf renders the non-secret view of a connection. A missing connection answers
// {connected:false}; nothing here can leak a token, an env value or a file path (url is the
// normalized bridge origin, dedup paths and reply state stay internal).
function statusOf(conn) {
  if (!conn?.alive) return { connected: false }
  const status = {
    connected: true,
    team: conn.team,
    ws: conn.ws,
    agent: conn.agentName,
    url: conn.url,
    healthy: conn.healthy,
    busy: conn.busy,
  }
  if (conn.lastError) status.last_error = conn.lastError
  return status
}

const output = {
  schema: publishResultSchema,
  render: (_args, value) => publishResult(value).content,
}

function findPendingById(conn, id) {
  const found = conn.pendingReplies.find((e) => e.id === id)
  if (found) return found
  return conn.lastIncoming?.id === id ? conn.lastIncoming : null
}

// assertHopBudget refuses to publish an over-budget message (hop >= max_hops) locally; the
// bridge applies the same gate on ingest and answers 400 before persistence.
function assertHopBudget(hop, maxHops) {
  const max = maxHops > 0 ? maxHops : DEFAULT_MAX_HOPS
  if (hop >= max) {
    throw new Error(`Hop budget exhausted (hop ${hop} >= max_hops ${max}); the bridge would reject this relay with 400`)
  }
}

// Hops advance only on an explicit relay (parent_id) or nervebus_reply; a matching trace_id
// or corr_id never inherits hop, max_hops or parent_id.
function resolveSendHops(conn, args) {
  if (args.parent_id && conn.hopExhaustedIds.has(args.parent_id)) {
    throw new Error(`Hop budget exhausted for Nervebus message ${args.parent_id}: it cannot be forwarded`)
  }
  if (args.hop !== undefined && (!Number.isInteger(args.hop) || args.hop < 0)) {
    throw new Error(`Invalid hop ${args.hop}: must be a non-negative integer`)
  }
  const relay = args.parent_id ? findPendingById(conn, args.parent_id) : null
  const hop = args.hop ?? (relay ? (relay.hop ?? 0) + 1 : 0)
  const relayMax = relay?.max_hops && relay.max_hops > 0 ? relay.max_hops : undefined
  let maxHops = args.max_hops ?? relayMax ?? (args.parent_id ? undefined : DEFAULT_MAX_HOPS)
  if (relayMax !== undefined && maxHops !== undefined && maxHops > relayMax) maxHops = relayMax
  assertHopBudget(hop, maxHops)
  return { hop, max_hops: maxHops, parent_id: args.parent_id }
}

// inheritRelay resolves inherit_reply_to for a forwarded relay. It fails closed before
// publishing: parent_id must name a pending incoming message and no explicit reply_to_* field
// may be set. The reply_to is the request's own, or the one that routes back to its sender.
function inheritRelay(conn, args) {
  if (!args.parent_id) throw new Error('inherit_reply_to requires parent_id')
  if (args.reply_to_team || args.reply_to_ws || args.reply_to_agent || args.reply_to_corr || args.reply_to_mode) {
    throw new Error('inherit_reply_to cannot be combined with explicit reply_to_* fields')
  }
  const noReply = 'inherit_reply_to cannot forward a no_reply message (no answer is expected)'
  if (conn.noReplyIds.has(args.parent_id)) throw new Error(noReply)
  const original = findPendingById(conn, args.parent_id)
  if (!original) throw new Error(parentGoneReason(conn, args.parent_id))
  if (original.no_reply) throw new Error(noReply)
  let replyTo
  if (original.reply_to) {
    replyTo = { ...original.reply_to }
  } else {
    const route = originRoute(original)
    if (!route.to_team) throw new Error('inherit_reply_to: the pending message has no sender team to route back to')
    const direct = route.delivery === 'direct'
    replyTo = { mode: direct ? 'direct' : 'queue', team: route.to_team }
    if (direct) Object.assign(replyTo, { ws: route.to_ws, agent: route.to })
    replyTo.corr_id = original.corr_id ?? original.id
  }
  return { parent: original, reply_to: replyTo, trace_id: args.trace_id ?? original.trace_id, corr_id: args.corr_id ?? original.corr_id }
}

// parentGoneReason says why parent_id is not a pending message, so the agent can tell an
// answered or forwarded one from one it never received.
function parentGoneReason(conn, id) {
  if (conn.repliedIds.has(id)) return `inherit_reply_to: Nervebus message ${id} was already replied to, so it is no longer pending`
  if (conn.forwardedIds.has(id)) return `inherit_reply_to: Nervebus message ${id} was already forwarded, so it is no longer pending`
  if (conn.hopExhaustedIds.has(id)) return `inherit_reply_to: Nervebus message ${id} has no hop budget left (hop+1 >= max_hops) and cannot be forwarded`
  return 'inherit_reply_to requires parent_id matching a pending incoming message'
}

// originRoute answers a request that carries no reply_to: direct and broadcast requests are
// answered direct to the sender, a queue request to the sender's team queue. A broadcast is
// never echoed back (it fans out N*M); without a sender ws or agent it falls back to the queue.
function originRoute(original) {
  if (original.delivery === 'broadcast') {
    return original.ws && original.from
      ? { delivery: 'direct', to_team: original.team, to_ws: original.ws, to: original.from }
      : { delivery: 'queue', to_team: original.team }
  }
  return original.delivery === 'direct'
    ? { delivery: 'direct', to_team: original.team, to_ws: original.ws, to: original.from }
    : { delivery: original.delivery, to_team: original.team }
}

// assertNotSelfTarget rejects a direct reply addressed to this session: the hub would hand it
// straight back and the answer would loop until the hop budget ran out.
function assertNotSelfTarget(conn, route) {
  if (route.delivery === 'direct' && route.to === conn.agentName && route.to_ws === conn.ws && (route.to_team ?? conn.team) === conn.team) {
    throw new Error('Refusing to reply to myself: the reply would be delivered back to this session')
  }
}

// replyRoute picks the reply route: reply_to.mode when the request carries reply_to, else
// originRoute. Explicit args override it; only delivery=direct keeps agent addressing, and a
// direct route that is overridden at all must be fully explicit (to_team, to_ws and to), so a
// partial override never splices the original sender's address into another route.
function replyRoute(original, args) {
  const rt = original?.reply_to
  let route = {}
  if (rt?.mode) {
    route = rt.mode === 'direct' ? { delivery: 'direct', to_team: rt.team, to_ws: rt.ws, to: rt.agent } : { delivery: 'queue', to_team: rt.team }
  } else if (original) {
    route = originRoute(original)
  }
  const overridden = args.delivery !== undefined || args.to_team !== undefined || args.to_ws !== undefined || args.to !== undefined
  route = {
    delivery: args.delivery ?? route.delivery,
    to_team: args.to_team ?? route.to_team,
    to_ws: args.to_ws ?? route.to_ws,
    to: args.to ?? route.to,
  }
  if (route.delivery === 'direct' && overridden && !(args.to_team && args.to_ws && args.to)) {
    throw new Error("A direct reply override needs to_team, to_ws and to together (the request's sender address is never mixed in); omit delivery, to_team, to_ws and to to answer the sender")
  }
  if (route.delivery !== 'direct') route = { delivery: route.delivery, to_team: route.to_team }
  return route
}

// buildSendEnvelope validates a nervebus_send call and builds the envelope to publish. Every
// refusal (conflicting flags, bad reply_to, hop budget, inherit_reply_to) happens here, before
// anything is sent.
function buildSendEnvelope(conn, args) {
  const kind = args.kind ?? (args.artifact_type || args.review ? 'artifact' : 'request')
  if (args.no_reply && args.reply_required) {
    throw new Error('no_reply and reply_required are mutually exclusive')
  }
  // inherit_reply_to is checked first, as in the Pi plugin: combined with any reply_to_* field
  // it must report the conflict, not a missing reply_to_mode.
  const inherited = args.inherit_reply_to ? inheritRelay(conn, args) : undefined
  if (args.reply_to_team && !args.reply_to_mode) {
    throw new Error('reply_to_mode is required with reply_to_team (queue|direct)')
  }
  const replyTo = inherited?.reply_to ?? (args.reply_to_team
    ? { team: args.reply_to_team, ws: args.reply_to_ws, agent: args.reply_to_agent, corr_id: args.reply_to_corr, mode: args.reply_to_mode }
    : undefined)
  const { hop, max_hops, parent_id } = resolveSendHops(conn, args)
  const direct = args.delivery === 'direct'
  const sent = {
    kind,
    delivery: args.delivery,
    to_team: args.to_team,
    to: direct ? args.to : undefined,
    to_ws: direct ? args.to_ws : undefined,
    artifact_type: args.artifact_type,
    state: args.review ? 'pending_review' : undefined,
    refs: args.ref ? [{ uri: args.ref }] : undefined,
    payload: normalizePayload(args.payload),
    trace_id: args.trace_id ?? inherited?.trace_id,
    corr_id: args.corr_id ?? inherited?.corr_id,
    parent_id,
    reply_to: replyTo,
    hop,
    max_hops,
    summary: args.summary,
    no_reply: args.no_reply || undefined,
    reply_required: args.reply_required || undefined,
  }
  return { sent, inherited }
}

function makeTools(ctx, connections) {
  return [
    {
      name: 'nervebus_send',
      description: 'Send a request or artifact to another Nervebus team or agent. Requires a joined Nervebus session; that session sends with its configured team and agent identity.',
      parameters: {
        type: 'object',
        additionalProperties: false,
        required: ['summary', 'delivery', 'to_team'],
        properties: {
          summary: { type: 'string', description: 'Concise message summary or task instructions' },
          delivery: {
            type: 'string',
            enum: ['queue', 'broadcast', 'direct'],
            description: 'queue: one agent of to_team handles it; broadcast: every agent of to_team; direct: exactly to_team/to_ws/to',
          },
          to_team: { type: 'string', description: 'Target team (your own team for intra-team messages)' },
          to: { type: 'string', description: 'Target agent (delivery=direct only)' },
          to_ws: { type: 'string', description: 'Target workspace (delivery=direct only)' },
          kind: { type: 'string', enum: ['request', 'artifact'], description: 'Message kind; defaults to artifact when artifact_type or review is set, else request (ref alone stays request). request: any request, report, status update or discussion (even with a ref). artifact: only cross-team deliverables held in the L2 review gate (with review); an agent\'s cross-team artifact without it is refused 403' },
          artifact_type: { type: 'string', description: 'Sub-topic for kind=artifact' },
          review: { type: 'boolean', description: 'Set true to send a cross-team artifact to the L2 review gate' },
          ref: { type: 'string', description: 'External artifact URI (for payloads >64 KiB)' },
          payload: { description: 'Optional JSON payload: pass a JSON object (or other JSON value), NOT a JSON-encoded string. A string that parses to a plain object is auto-parsed before publish. Bridge enforces the 64 KiB envelope limit.' },
          trace_id: { type: 'string' },
          corr_id: { type: 'string' },
          reply_to_team: { type: 'string', description: 'Where the final reply goes: team' },
          reply_to_ws: { type: 'string', description: 'Where the final reply goes: workspace (reply_to_mode=direct)' },
          reply_to_agent: { type: 'string', description: 'Where the final reply goes: agent (reply_to_mode=direct)' },
          reply_to_corr: { type: 'string', description: 'Origin corr_id for the final reply' },
          reply_to_mode: { type: 'string', enum: ['queue', 'direct'], description: 'Required with reply_to_team: queue (any agent of that team) or direct (team/ws/agent)' },
          inherit_reply_to: { type: 'boolean', description: 'Relay forwarding: take reply_to (and trace_id/corr_id when omitted) from the pending message named by parent_id, so the final answer still reaches the original requester. Requires parent_id; cannot be combined with reply_to_*; refuses a no_reply parent. After it publishes, the parent leaves the pending replies: nervebus_reply to it is refused (the final recipient answers)' },
          parent_id: { type: 'string', description: 'Triggering event id for an explicit relay (hop = parent hop+1, max_hops clamped to the parent\'s). Omit for a fresh thread at hop 0; trace_id/corr_id never imply a parent' },
          hop: { type: 'number', description: 'Relay hop (default: parent hop+1 when parent_id is a pending message, else 0)' },
          max_hops: { type: 'number', description: 'Max relay hops (default 8; clamped to the parent\'s budget when parent_id is set)' },
          no_reply: { type: 'boolean', description: 'Mark the message as needing no reply: receivers omit the reply instruction and nervebus_reply to it is rejected. Excludes reply_required' },
          reply_required: { type: 'boolean', description: 'Ask a receiving nervebus run to answer (it sends a terminal response if its child writes none). Excludes no_reply' },
        },
      },
      output,
      host: 'independent',
      async execute(args, exec) {
        const conn = requireConnection(ctx, connections, exec?.agent)
        const { sent, inherited } = buildSendEnvelope(conn, args)
        const res = echoPublished(await publishEvent(conn, sent, exec?.signal), sent)
        if (inherited) consumeForwarded(conn, inherited.parent)
        return res
      },
    },
    {
      name: 'nervebus_reply',
      description: 'Reply once to an incoming Nervebus message. It prefers the oldest pending message or the one named by reply_to_id, preserves trace_id/corr_id and hop accounting, and routes to reply_to when one is set. OMIT delivery, to_team, to_ws and to: the reply then mirrors the request (direct request -> direct reply; a broadcast request is also answered direct to its sender). Pass them only to override the route on purpose, for example to forward an APPROVE to a third party: delivery=direct with to_team, to_ws and to all set (a partial direct override is rejected; replying to yourself is refused). The reply stays kind=response and keeps parent_id, hop and the no_reply guard. Do not also call nervebus_send to the same target. A subagent using its parent session\'s connection must pass reply_to_id.',
      parameters: {
        type: 'object',
        additionalProperties: false,
        required: ['summary'],
        properties: {
          summary: { type: 'string', description: 'Concise reply text' },
          reply_to_id: { type: 'string', description: 'Specific incoming message id=... to reply to' },
          delivery: { type: 'string', enum: ['queue', 'broadcast', 'direct'], description: 'OMIT to mirror the request (reply_to.mode when set, else the request\'s delivery: direct -> direct, broadcast -> direct to the sender). Pass only to override the route on purpose; direct needs to_team, to_ws and to together.' },
          to_team: { type: 'string', description: 'Override target team' },
          to_ws: { type: 'string', description: 'Override target workspace (delivery=direct, with to_team and to)' },
          to: { type: 'string', description: 'Override target agent (delivery=direct, with to_team and to_ws)' },
          payload: { description: 'Optional JSON payload: pass a JSON object (or other JSON value), NOT a JSON-encoded string. A string that parses to a plain object is auto-parsed before publish. Bridge enforces the 64 KiB envelope limit.' },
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
        if (!original && !(args.delivery && args.to_team)) {
          throw new Error('No pending Nervebus message to reply to; pass reply_to_id or explicit delivery + to_team')
        }
        const replyTo = original?.reply_to
        if (original?.id) conn.inFlightReplyIds.add(original.id)
        try {
          const replyHop = original ? (original.hop ?? 0) + 1 : 0
          assertHopBudget(replyHop, original?.max_hops)
          const route = replyRoute(original, args)
          assertNotSelfTarget(conn, route)
          const sent = {
            kind: 'response',
            ...route,
            trace_id: args.trace_id ?? original?.trace_id,
            corr_id: args.corr_id ?? replyTo?.corr_id ?? original?.corr_id ?? original?.id,
            parent_id: original?.id,
            hop: replyHop,
            max_hops: original?.max_hops,
            summary: args.summary,
            payload: normalizePayload(args.payload),
          }
          const result = echoPublished(await publishEvent(conn, sent, exec?.signal), sent)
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
    {
      // Read-only self-status: the agent's own identity and connection health, so it never has
      // to read auth.json or env files to learn who it is. Only non-secret fields are returned
      // (never a token, env value or file path).
      name: 'nervebus_status',
      description: 'Read-only self-status: this session\'s Nervebus identity (team/ws/agent), bridge URL, connection health and busy flag. Use it to confirm you are joined and who you are; it never returns tokens, env values or file paths. A subagent reports the session connection it inherits from its parent.',
      parameters: { type: 'object', additionalProperties: false, properties: {} },
      output: {
        schema: statusResultSchema,
        render: (_args, value) => publishResult(value).content,
      },
      host: 'independent',
      async execute(_args, exec) {
        return statusOf(connectionForAgent(ctx, connections, exec?.agent))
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
          return { kind: 'error', text: `${errMessage(err)}. Usage: /nervebus join <team> [agent] [ws] [--url <url>]` }
        }
        try {
          cancelAutoJoin(autoJoin)
          const conn = await joinSession(ctx, connections, agent, { ...options, ...beginJoin(autoJoin) })
          return {
            kind: 'success',
            text: `Joined Nervebus: ${conn.team}/${conn.ws}/${conn.agentName} @ ${conn.url}`,
          }
        } catch (err) {
          if (err?.stale) return { kind: 'success', text: 'Nervebus: join superseded by a newer join or leave' }
          return { kind: 'error', text: `Nervebus join failed: ${errMessage(err)}` }
        }
      }
      if (sub === 'leave') {
        autoJoin.gen += 1
        cancelAutoJoin(autoJoin)
        const conn = connections.get(agent.id)
        clearReplyCarry(connections, agent.id)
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
          return { kind: 'error', text: 'Not connected. Run /nervebus join <team> [agent] [ws] [--url <url>]' }
        }
        try {
          const res = await publishEvent(conn, {
            kind: 'request',
            delivery: 'queue',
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
        return { kind: 'success', text: 'Nervebus: disconnected. Use /nervebus join <team> [agent] [ws] [--url <url>]' }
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
  const autoJoin = { gen: 0, lastGen: 0, pending: false, agentId: null, attempts: 0, timer: null, lastError: '' }

  for (const tool of makeTools(ctx, connections)) {
    ctx.effect(() => ctx.tools.register(tool), `nervebus: ${tool.name}`)
  }
  ctx.effect(() => ctx.commands.register(makeCommand(ctx, connections, autoJoin)), 'nervebus: command')

  ctx.on('agent/created', ({ agent }) => {
    maybeAutoJoin(ctx, connections, autoJoin, agent)
  })
  ctx.on('agent/disposed', ({ agent }) => {
    autoJoin.gen += 1
    if (autoJoin.agentId === agent.id) cancelAutoJoin(autoJoin)
    const conn = connections.get(agent.id)
    clearReplyCarry(connections, agent.id)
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
      autoJoin.gen += 1
      cancelAutoJoin(autoJoin)
      for (const conn of connections.values()) {
        void leaveSession(ctx, conn, { connections, quiet: true })
      }
      connections.clear()
    }
  }, 'nervebus: session connections')
}
