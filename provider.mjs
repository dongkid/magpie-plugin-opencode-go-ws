// OpenCode Go over the Responses WebSocket.
//
// Shape taken from magpie's @magpie-community/opencode-zen-free-auth (server /
// auth.loader / fetch); transport follows OpenCode's own client
// (route/transport/websocket.ts + protocols/open-responses-channel.ts):
//   * wss://<base>/responses, handshake carries OpenAI-Beta:
//     responses_websockets=2026-02-06 and the session headers
//   * first frame {"type":"response.create", ...body} (stream/stream_options/
//     background dropped)
//   * one socket per conversation, kept across turns; a later turn sends only
//     what it adds plus previous_response_id
//   * a handshake that fails falls back to HTTP (gzip up, as OpenCode does)
//
// The model list is read, never tried: GET <base>/models names what the channel
// serves, and models.dev describes each one (limits, modalities, price, the API
// it is asked on). No prompt is sent to a model to find out what it is.
import { readFileSync } from "node:fs"
import { homedir } from "node:os"
import { join } from "node:path"
import net from "node:net"
import tls from "node:tls"
import crypto from "node:crypto"
import zlib from "node:zlib"

const PROVIDER = "opencode-go-ws"
// what the agent's model picker shows beside each model ("… · OPG WS"): short,
// because the model's own name already fills the line
const DISPLAY_NAME = "OPG WS"
const DEFAULT_BASE = "https://opencode.ai/inference/go/openai/v1"
const CATALOG_URL = "https://models.opencode.ai/api.json"
const WS_BETA = "responses_websockets=2026-02-06"
const OPENCODE_VERSION = "2.2.5"

const MAX_SOCKETS = 32
const SOCKET_IDLE_MS = 10 * 60 * 1000
const HANDSHAKE_TIMEOUT_MS = 20 * 1000
const FIRST_EVENT_TIMEOUT_MS = 90 * 1000
const MAX_BUFFER = 16 * 1024 * 1024
const LIST_TTL_MS = 30 * 60 * 1000
const CATALOG_TTL_MS = 30 * 60 * 1000

// Offered before the channel's list is first read (and if it never can be):
// the two models this plugin has served. The live list replaces them.
const BOOTSTRAP_MODELS = {
  "deepseek-v4.1-flash": {
    id: "deepseek-v4.1-flash",
    name: "DeepSeek V4.1 Flash",
    provider: { npm: "@ai-sdk/openai", api: DEFAULT_BASE },
    limit: { context: 1000000, input: 1000000, output: 384000 },
    reasoning: true, tool_call: true, attachment: true,
    modalities: { input: ["text", "image"], output: ["text"] },
    cost: { input: 0, output: 0 },
  },
  "deepseek-v4.1-flash-free": {
    id: "deepseek-v4.1-flash-free",
    name: "DeepSeek V4.1 Flash Free",
    provider: { npm: "@ai-sdk/openai", api: DEFAULT_BASE },
    limit: { context: 200000, input: 200000, output: 32000 },
    reasoning: true, tool_call: true, attachment: true,
    modalities: { input: ["text", "image"], output: ["text"] },
    cost: { input: 0, output: 0 },
  },
}

const userAgent = (v = OPENCODE_VERSION) => "opencode/latest/" + v + "/cli"
const hex = (n) => crypto.randomBytes(n).toString("hex")
const traceHeaders = () => {
  const trace = hex(16)
  const span = hex(8)
  return { b3: trace + "-" + span + "-1-" + hex(8), traceparent: "00-" + trace + "-" + span + "-01" }
}

// Never sent upstream: connection-level headers, the credentials we set
// ourselves, and magpie's own routing headers.
const SKIP_HEADERS = ["host", "connection", "upgrade", "content-length", "content-type",
  "accept", "accept-encoding", "authorization", "cookie", "sec-websocket-key",
  "sec-websocket-version", "sec-websocket-extensions", "openai-beta", "user-agent",
  "transfer-encoding", "x-opencode-project", "x-opencode-session", "x-opencode-session-id",
  "x-session-affinity", "x-session-id", "session-id", "x-magpie-session",
  "x-magpie-caller-agent", "x-magpie-caller-name", "x-magpie-conversation"]

// ---- the conversation id -----------------------------------------------------

// The id must not move between turns of one conversation: OpenCode's gateway
// routes a session by it (the backend holding its prompt cache) and chains
// previous_response_id inside it. magpie names it X-Magpie-Session, mapped from
// the agent's own session header (DSH's x-session-id, Codex's session_id, …);
// when nothing names one, pi-ai's prompt_cache_key and, last, how the
// conversation opens (magpie's own rule) keep it just as still.
const SESSION_HEADERS = ["x-magpie-session", "x-opencode-session", "x-session-id", "session-id",
  "session_id", "x-session-affinity", "x-conversation-id", "x-magpie-conversation",
  "x-deepseek-harness-session-id", "x-client-request-id"]

const digestId = (prefix, value) => prefix + crypto.createHash("sha256").update(String(value)).digest("hex").slice(0, 32)

function openingOf(body) {
  const list = Array.isArray(body && body.input) ? body.input : Array.isArray(body && body.messages) ? body.messages : null
  if (!list || !list.length) return ""
  for (const item of list) {
    if (item && typeof item === "object" && item.role === "user") return JSON.stringify(item)
  }
  return JSON.stringify(list[0])
}

function sessionOf(given, body) {
  for (const name of SESSION_HEADERS) {
    const value = given.get(name)
    if (value && value.trim()) return value.trim().slice(0, 128)
  }
  const cacheKey = body && typeof body.prompt_cache_key === "string" ? body.prompt_cache_key.trim() : ""
  if (cacheKey) return digestId("pc-", cacheKey)
  const opening = openingOf(body)
  if (opening) return digestId("cv-", opening)
  return "rand-" + crypto.randomUUID()
}

// ---- proxy ------------------------------------------------------------------

function wsTarget(url) {
  const u = new URL(url)
  const secure = u.protocol === "https:"
  return { secure, host: u.hostname, port: Number(u.port || (secure ? 443 : 80)), path: u.pathname + u.search }
}

function proxyURL() {
  const raw = process.env.HTTPS_PROXY || process.env.https_proxy || process.env.HTTP_PROXY || process.env.http_proxy
  if (!raw) return null
  try { const u = new URL(raw); return { host: u.hostname, port: Number(u.port || 8080) } } catch (e) { return null }
}

function proxyTunnel(host, port) {
  const p = proxyURL()
  if (!p) return Promise.resolve(null)
  return new Promise((resolve, reject) => {
    const s = net.connect(p.port, p.host)
    let settled = false
    let buf = ""
    const done = (err, value) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      s.removeListener("data", onData)
      s.removeListener("error", onError)
      if (err) { try { s.destroy() } catch (e) {} reject(err) } else resolve(value)
    }
    const timer = setTimeout(() => done(new Error("proxy connect timeout")), 15000)
    const onData = (d) => {
      buf += d.toString("latin1")
      if (!buf.includes("\r\n\r\n")) return
      if (!/^HTTP\/1\.[01] 2\d\d/.test(buf)) return done(new Error("proxy: " + buf.split("\r\n")[0]))
      done(null, s)
    }
    const onError = (e) => done(e)
    s.on("connect", () => s.write("CONNECT " + host + ":" + port + " HTTP/1.1\r\nHost: " + host + ":" + port + "\r\n\r\n"))
    s.on("data", onData)
    s.on("error", onError)
  })
}

// ---- WebSocket framing -------------------------------------------------------

function frameBytes(opcode, payload) {
  const data = Buffer.isBuffer(payload) ? payload : Buffer.from(String(payload || ""), "utf8")
  let head
  if (data.length < 126) {
    head = Buffer.alloc(2)
    head[0] = 0x80 | opcode
    head[1] = 0x80 | data.length
  } else if (data.length < 65536) {
    head = Buffer.alloc(4)
    head[0] = 0x80 | opcode
    head[1] = 0x80 | 126
    head.writeUInt16BE(data.length, 2)
  } else {
    head = Buffer.alloc(10)
    head[0] = 0x80 | opcode
    head[1] = 0x80 | 127
    head.writeUInt32BE(Math.floor(data.length / 0x100000000), 2)
    head.writeUInt32BE(data.length >>> 0, 6)
  }
  const mask = crypto.randomBytes(4)
  const body = Buffer.alloc(data.length)
  for (let i = 0; i < data.length; i += 1) body[i] = data[i] ^ mask[i & 3]
  return Buffer.concat([head, mask, body])
}

// parse every complete frame in state.buf; a partial one stays for the next chunk
function parseFrames(state, chunk) {
  state.buf = state.buf && state.buf.length ? Buffer.concat([state.buf, chunk]) : chunk
  const out = []
  for (;;) {
    const b = state.buf
    if (b.length < 2) break
    const fin = (b[0] & 0x80) !== 0
    const opcode = b[0] & 0x0f
    const masked = (b[1] & 0x80) !== 0
    let len = b[1] & 0x7f
    let off = 2
    if (len === 126) { if (b.length < 4) break; len = b.readUInt16BE(2); off = 4 }
    else if (len === 127) { if (b.length < 10) break; len = Number(b.readBigUInt64BE(2)); off = 10 }
    const maskAt = off
    if (masked) off += 4
    if (b.length < off + len) break
    let payload = b.subarray(off, off + len)
    if (masked) {
      const mask = b.subarray(maskAt, maskAt + 4)
      const plain = Buffer.alloc(len)
      for (let i = 0; i < len; i += 1) plain[i] = payload[i] ^ mask[i & 3]
      payload = plain
    }
    state.buf = b.subarray(off + len)
    out.push({ fin, opcode, payload })
  }
  return out
}

// ---- connections -------------------------------------------------------------

function readUpgrade(socket) {
  return new Promise((resolve, reject) => {
    const chunks = []
    let settled = false
    const done = (err, value) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      socket.removeListener("data", onData)
      socket.removeListener("error", onError)
      if (err) reject(err)
      else resolve(value)
    }
    const timer = setTimeout(() => done(new Error("ws handshake timeout")), HANDSHAKE_TIMEOUT_MS)
    const onData = (d) => {
      chunks.push(d)
      const all = Buffer.concat(chunks)
      const at = all.indexOf("\r\n\r\n")
      if (at < 0) return
      done(null, { head: all.subarray(0, at).toString("latin1"), rest: all.subarray(at + 4) })
    }
    const onError = (e) => done(e)
    socket.on("data", onData)
    socket.on("error", onError)
  })
}

class Connection {
  constructor(socket, rest, url) {
    this.socket = socket
    this.url = url
    this.state = { buf: rest && rest.length ? rest : Buffer.alloc(0) }
    this.alive = true
    this.busy = false
    this.private = false
    this.session = ""
    this.lastUsed = Date.now()
    this.replyId = ""
    this.knownJson = ""
    this.knownCount = 0
    this.outCount = 0
    try { socket.setNoDelay(true) } catch (e) {}
    // a peer that vanished without a FIN is found by keepalive probes rather
    // than leaving the next turn waiting for an answer that cannot come
    try { socket.setKeepAlive(true, 30000) } catch (e) {}
    socket.on("close", () => { this.alive = false })
    socket.on("error", () => { this.alive = false })
  }
  send(text) { this.socket.write(frameBytes(0x1, Buffer.from(text, "utf8"))) }
  sendJson(value) { this.send(JSON.stringify(value)) }
  pong(payload) { try { this.socket.write(frameBytes(0xa, payload)) } catch (e) {} }
  cancel() {
    if (this.replyId) { try { this.sendJson({ type: "response.cancel", response_id: this.replyId }) } catch (e) {} }
  }
  destroy() { this.alive = false; try { this.socket.destroy() } catch (e) {} }
}

async function dial(url, headers, signal) {
  const t = wsTarget(url)
  if (signal && signal.aborted) throw new Error("aborted")
  const tunnel = await proxyTunnel(t.host, t.port)
  if (signal && signal.aborted) { if (tunnel) tunnel.destroy(); throw new Error("aborted") }
  const opts = { servername: t.host, ALPNProtocols: ["http/1.1"] }
  const socket = tunnel ? tls.connect({ socket: tunnel, ...opts }) : tls.connect({ host: t.host, port: t.port, ...opts })
  try {
    await new Promise((resolve, reject) => {
      const onSecure = () => { cleanup(); resolve() }
      const onError = (e) => { cleanup(); reject(e) }
      const cleanup = () => { socket.removeListener("secureConnect", onSecure); socket.removeListener("error", onError) }
      socket.once("secureConnect", onSecure)
      socket.once("error", onError)
    })
    const head = [
      "GET " + t.path + " HTTP/1.1",
      "Host: " + t.host,
      "Upgrade: websocket",
      "Connection: Upgrade",
      "Sec-WebSocket-Key: " + crypto.randomBytes(16).toString("base64"),
      "Sec-WebSocket-Version: 13",
      "OpenAI-Beta: " + WS_BETA,
    ].concat([...headers.entries()]
      .filter(([k]) => ["content-length", "content-type", "accept-encoding"].indexOf(k.toLowerCase()) < 0)
      .map(([k, v]) => k + ": " + v)).concat(["", ""])
    socket.write(head.join("\r\n"))
    const { head: answer, rest } = await readUpgrade(socket)
    const first = answer.split("\r\n")[0]
    if (!/ 101 /.test(first)) throw new Error("ws refused: " + first)
    return new Connection(socket, rest, url)
  } catch (error) {
    try { socket.destroy() } catch (e) {}
    throw error
  }
}

const SESSIONS = new Map()

function forget(conn) {
  if (conn && SESSIONS.get(conn.session) === conn) SESSIONS.delete(conn.session)
}

function evict() {
  if (SESSIONS.size <= MAX_SOCKETS) return
  let oldest = null
  for (const conn of SESSIONS.values()) {
    if (conn.busy) continue
    if (!oldest || conn.lastUsed < oldest.lastUsed) oldest = conn
  }
  if (oldest) { oldest.destroy(); forget(oldest) }
}

// The conversation's socket when it is free; a private one when it is busy, so
// a turn never kills the turn in flight.
async function acquire(session, url, headers, signal, fresh) {
  const held = SESSIONS.get(session)
  if (held && !fresh) {
    if (!held.alive) forget(held)
    else if (held.busy) {
      const conn = await dial(url, headers, signal)
      conn.session = session
      conn.private = true
      conn.busy = true
      return conn
    } else if (Date.now() - held.lastUsed > SOCKET_IDLE_MS) {
      held.destroy(); forget(held)
    } else {
      held.busy = true
      held.lastUsed = Date.now()
      return held
    }
  }
  if (held && fresh) { held.destroy(); forget(held) }
  const conn = await dial(url, headers, signal)
  conn.session = session
  conn.busy = true
  const previous = SESSIONS.get(session)
  if (previous && previous !== conn) {
    if (previous.busy) {
      // two first turns raced for the conversation: the loser serves this
      // turn on a socket of its own and goes when the turn is done
      conn.private = true
      return conn
    }
    previous.destroy()
    forget(previous)
  }
  SESSIONS.set(session, conn)
  evict()
  return conn
}

// ---- one turn over the socket ------------------------------------------------

function socketMessage(body) {
  const rest = { ...body }
  delete rest.stream
  delete rest.stream_options
  delete rest.background
  return JSON.stringify({ ...rest, type: "response.create" })
}

function planDelta(conn, body) {
  if (!conn || !conn.replyId || !conn.knownJson || !Array.isArray(body.input)) return null
  const input = body.input
  // what the server already holds is everything this conversation sent plus the
  // items the last reply produced; a turn adds exactly one item after them
  if (input.length !== conn.knownCount + conn.outCount + 1) return null
  if (JSON.stringify(input.slice(0, conn.knownCount)) !== conn.knownJson) return null
  return { previous: conn.replyId, tail: [input[input.length - 1]] }
}

const TERMINAL = new Set(["response.completed", "response.incomplete"])

// Handles a frame: answers pings, parses event JSON, and says whether the turn
// is over. cb(event, rawText) receives each server event.
function onFrameMessage(conn, msg, cb) {
  if (msg.opcode === 0x9) { conn.pong(msg.payload); return { done: false } }
  if (msg.opcode === 0x8) return { done: true, closed: true }
  if (msg.opcode !== 0x1) return { done: false }
  const raw = msg.payload.toString("utf8")
  let ev
  try { ev = JSON.parse(raw) } catch (e) { return { done: false } }
  if (!ev || typeof ev !== "object" || !ev.type) return { done: false }
  if (ev.type === "response.created" && ev.response && ev.response.id) conn.replyId = ev.response.id
  if (TERMINAL.has(ev.type)) {
    if (ev.response && ev.response.id) conn.replyId = ev.response.id
    conn.outCount = Array.isArray(ev.response && ev.response.output) ? ev.response.output.length : 0
  }
  if (ev.type === "response.failed" || ev.type === "error") {
    // an answer that failed teaches nothing about the conversation: a later
    // turn goes whole rather than by previous_response_id
    conn.replyId = ""
    conn.knownJson = ""
    conn.knownCount = 0
    conn.outCount = 0
  }
  cb(ev, raw)
  if (TERMINAL.has(ev.type) || ev.type === "response.failed" || ev.type === "error") return { done: true, event: ev }
  return { done: false }
}

function isStalePrevious(ev) {
  // "previous_response_not_found" (opencode/OpenAI), or any other wording that
  // names the chained id it could not find
  return /previous_response/i.test(JSON.stringify(ev || {}))
}

// Catch the first server event before answering magpie: a delta the server
// cannot chain is resent whole on a fresh socket instead of failing the turn.
function firstEvent(conn, signal) {
  return new Promise((resolve, reject) => {
    const events = []
    let settled = false
    let timer = null
    const finish = (err, value) => {
      if (settled) return
      settled = true
      clearTimeout(timer)
      conn.socket.removeListener("data", onData)
      conn.socket.removeListener("close", onClose)
      conn.socket.removeListener("error", onClose)
      signal && signal.removeEventListener("abort", onAbort)
      if (err) reject(err)
      else { try { conn.socket.pause() } catch (e) {}; resolve(value) }
    }
    const onData = (chunk) => {
      let messages
      try { messages = parseFrames(conn.state, chunk) } catch (e) { return finish(e) }
      for (const msg of messages) {
        const said = onFrameMessage(conn, msg, (ev, raw) => events.push({ event: ev, raw }))
        if (said.done) return finish(null, { events, closed: !!said.closed })
      }
      // an event is in hand: answer magpie now and stream the rest
      if (events.length) return finish(null, { events })
      if (conn.state.buf.length > MAX_BUFFER) finish(new Error("websocket frame buffer overflow"))
    }
    const onClose = () => finish(new Error("websocket closed before the reply began"))
    const onAbort = () => finish(new Error("aborted"))
    timer = setTimeout(() => finish(new Error("websocket produced no event in " + Math.round(FIRST_EVENT_TIMEOUT_MS / 1000) + "s")), FIRST_EVENT_TIMEOUT_MS)
    conn.socket.on("data", onData)
    conn.socket.once("close", onClose)
    conn.socket.once("error", onClose)
    try { conn.socket.resume() } catch (e) {}
    if (signal) {
      if (signal.aborted) return finish(new Error("aborted"))
      signal.addEventListener("abort", onAbort, { once: true })
    }
    // frames that came in the same packet as the upgrade answer
    if (conn.state.buf.length) onData(Buffer.alloc(0))
  })
}

function turnStream(conn, signal, pending, log) {
  const enc = new TextEncoder()
  let over = false
  return new ReadableStream({
    start(controller) {
      let done = false
      let detach = () => {}
      const finish = (why) => {
        if (done) return
        done = true
        over = true
        detach()
        conn.busy = false
        conn.lastUsed = Date.now()
        if (conn.private) { conn.destroy(); forget(conn) }
        else { try { conn.socket.pause() } catch (e) {} }
        if (why) console.error("[opencode-go-ws] " + log.model + ": " + why)
        try { controller.close() } catch (e) {}
      }
      const push = (ev, raw) => {
        if (done) return
        try { controller.enqueue(enc.encode("event: " + ev.type + "\ndata: " + raw + "\n\n")) } catch (e) {}
      }
      const handle = (messages) => {
        for (const msg of messages) {
          if (done) return
          const said = onFrameMessage(conn, msg, push)
          if (said.done) return finish(said.closed ? "socket closed by upstream" : "")
        }
      }
      const onData = (chunk) => {
        if (done) return
        let messages
        try { messages = parseFrames(conn.state, chunk) } catch (e) { conn.destroy(); return finish("bad websocket frame: " + e.message) }
        if (conn.state.buf.length > MAX_BUFFER) { conn.destroy(); return finish("websocket frame buffer overflow") }
        handle(messages)
      }
      const onClose = () => { if (!done) finish("socket closed by upstream mid-turn") }
      const onAbort = () => {
        if (done) return
        done = true
        over = true
        conn.cancel()
        conn.destroy()
        forget(conn)
        conn.busy = false
        detach()
        try { controller.close() } catch (e) {}
      }
      detach = () => {
        conn.socket.removeListener("data", onData)
        conn.socket.removeListener("close", onClose)
        conn.socket.removeListener("error", onClose)
        if (signal) signal.removeEventListener("abort", onAbort)
      }
      conn.socket.on("data", onData)
      conn.socket.once("close", onClose)
      conn.socket.once("error", onClose)
      try { conn.socket.resume() } catch (e) {}
      if (signal) {
        if (signal.aborted) return onAbort()
        signal.addEventListener("abort", onAbort, { once: true })
      }
      // events already read before the reply was answered
      for (const item of pending) {
        if (done) break
        push(item.event, item.raw)
        if (TERMINAL.has(item.event.type) || item.event.type === "response.failed" || item.event.type === "error") return finish("")
      }
    },
    cancel() {
      // the reader went away (magpie closed the caller's request): stop the
      // upstream response and let the socket go — never a socket that already
      // finished this turn and went back to the conversation
      if (over) return
      over = true
      conn.cancel()
      conn.destroy()
      forget(conn)
      conn.busy = false
    },
  })
}

// ---- models: read the list, never try a model --------------------------------

const withTimeout = (signal, ms) => {
  const t = AbortSignal.timeout(ms)
  if (!signal) return t
  try { return AbortSignal.any([signal, t]) } catch (e) { return signal }
}

// modelIds is what a /models answer names, in order, each once.
function modelIds(json) {
  const list = Array.isArray(json && json.data) ? json.data : Array.isArray(json) ? json : []
  const out = []
  for (const item of list) {
    const id = typeof item === "string" ? item : item && item.id
    if (typeof id === "string" && id && out.indexOf(id) < 0) out.push(id)
  }
  return out
}

const isRetired = (m) => !m ? false : m.deprecated === true || ["deprecated", "retired", "disabled"].indexOf(m.status ?? m.lifecycle) >= 0 || m.deprecated_at != null || m.retirement_date != null

const modalities = (values) => Object.fromEntries(["text", "image", "audio", "video", "pdf"].map((name) => [name, values.includes(name)]))

// hookModel is one model as OpenCode's provider list has it (the shape a
// provider.models hook gives), from the channel's id and models.dev's entry.
function hookModel(id, md) {
  const m = md || {}
  const apiURL = (m.provider && m.provider.api) || DEFAULT_BASE
  // the catalog's own package when it names one; else Responses on Go's
  // OpenAI gateway, the one this plugin speaks over the socket
  const npm = (m.provider && m.provider.npm) || (apiURL === DEFAULT_BASE ? "@ai-sdk/openai" : "@ai-sdk/openai-compatible")
  const input = (m.modalities && m.modalities.input) || ["text"]
  const output = (m.modalities && m.modalities.output) || ["text"]
  const efforts = ((m.reasoning_options || []).filter((o) => o && o.type === "effort")).flatMap((o) => o.values || [])
  const cost = m.cost || {}
  const free = (cost.input ?? 0) === 0 && (cost.output ?? 0) === 0
  const limit = m.limit || {}
  return {
    id,
    providerID: PROVIDER,
    name: m.name ?? id,
    api: { id, url: apiURL, npm },
    limit: { context: limit.context ?? 128000, ...(limit.input === undefined ? {} : { input: limit.input }), output: limit.output ?? 32000 },
    capabilities: {
      temperature: m.temperature ?? true,
      reasoning: m.reasoning ?? false,
      attachment: m.attachment ?? input.some((name) => name !== "text"),
      toolcall: m.tool_call ?? true,
      input: { ...modalities(input), text: true },
      output: modalities(output),
      interleaved: m.interleaved ?? false,
    },
    cost: { input: cost.input ?? 0, output: cost.output ?? 0, cache: { read: cost.cache_read ?? 0, write: cost.cache_write ?? 0 } },
    variants: Object.fromEntries(efforts.map((effort) => [effort, { reasoningEffort: effort }])),
    options: {},
    headers: {},
    status: m.status ?? "active",
    release_date: m.release_date ?? "",
    free,
  }
}

// configModel is a hook model in the config's own shape (cfg.provider.models).
function configModel(entry) {
  const caps = entry.capabilities
  return {
    id: entry.id,
    name: entry.name,
    provider: { npm: entry.api.npm, api: entry.api.url },
    limit: entry.limit,
    reasoning: caps.reasoning,
    tool_call: caps.toolcall,
    attachment: caps.attachment,
    modalities: { input: Object.keys(caps.input).filter((k) => caps.input[k]), output: Object.keys(caps.output).filter((k) => caps.output[k]) },
    cost: { input: entry.cost.input, output: entry.cost.output },
    variants: entry.variants,
    free: entry.free,
  }
}

// ---- headers ----------------------------------------------------------------

// magpie does not hand a plugin its provider's Headers (measured), so read them
// from providers.json once, reusing the answer for five seconds.
let cfgAt = 0
let cfgHeaders = []
function providerHeaders() {
  const now = Date.now()
  if (now - cfgAt < 5000) return cfgHeaders
  cfgAt = now
  cfgHeaders = []
  try {
    const base = process.env.XDG_CONFIG_HOME || join(homedir(), ".config")
    const raw = readFileSync(join(base, "magpie", "providers.json"), "utf8")
    const list = JSON.parse(raw).providers || []
    const me = list.filter((p) => p && p.id === PROVIDER)[0]
    if (me && Array.isArray(me.headers)) {
      cfgHeaders = me.headers.filter((pair) => Array.isArray(pair) && pair[0] && pair[1])
    }
  } catch (e) {}
  return cfgHeaders
}

function bodyHeaders(auth, session, project, given) {
  const trace = traceHeaders()
  const h = new Headers()
  h.set("authorization", "Bearer " + (auth && auth.key ? auth.key : ""))
  h.set("content-type", "application/json")
  h.set("user-agent", userAgent())
  h.set("b3", trace.b3)
  h.set("traceparent", trace.traceparent)
  h.set("x-opencode-client", "cli")
  h.set("x-opencode-project", given.get("x-opencode-project") || project || "magpie")
  h.set("x-opencode-session", session)
  h.set("x-opencode-session-id", session)
  h.set("x-session-affinity", session)
  h.set("x-session-id", session)
  h.set("session-id", session)
  if (given) {
    for (const [k, v] of given.entries()) {
      const key = k.toLowerCase()
      if (SKIP_HEADERS.indexOf(key) >= 0) continue
      if (!h.has(key)) h.set(key, v)
    }
  }
  for (const [k, v] of providerHeaders()) h.set(String(k), String(v))
  return h
}

// signFor puts the key where the endpoint's SDK looks for it: Anthropic's
// Messages reads x-api-key, Gemini's generateContent x-goog-api-key, the
// OpenAI gateway an Authorization bearer.
function signFor(url, headers, key) {
  const path = url.pathname
  if (path.indexOf("/anthropic/") >= 0 || path.endsWith("/messages")) {
    headers.delete("authorization")
    headers.set("x-api-key", key)
  } else if (path.indexOf("/google/") >= 0 || path.indexOf("/v1beta") >= 0) {
    headers.delete("authorization")
    headers.set("x-goog-api-key", key)
  } else {
    headers.set("authorization", "Bearer " + key)
  }
}

// forward sends one request over plain HTTP, as the endpoint expects it:
// opencode.ai gets gzip up (its client does), everything else the body as is.
async function forward(url, body, headers, signal) {
  const h = new Headers(headers)
  h.delete("content-length")
  h.delete("accept-encoding")
  h.set("accept", body && body.stream === false ? "application/json" : "text/event-stream")
  let payload = Buffer.from(JSON.stringify(body))
  if (/(^|\.)opencode\.ai$/.test(url.hostname)) {
    payload = zlib.gzipSync(payload)
    h.set("content-encoding", "gzip")
  }
  return fetch(url.toString(), { method: "POST", headers: h, body: payload, signal, redirect: "error" })
}

// ---- plugin -----------------------------------------------------------------

export const __test = { frameBytes, parseFrames, planDelta, socketMessage, isStalePrevious, sessionOf, openingOf, modelIds, hookModel, configModel }

export default {
  id: PROVIDER,
  async server(input, options = {}) {
    const baseURL = (options.baseURL || DEFAULT_BASE).replace(/\/+$/, "")
    const optionOn = (key, dflt) => {
      const read = input && input.magpie && typeof input.magpie.option === "function" ? input.magpie.option : null
      if (!read) return dflt
      try { return !!read(PROVIDER, key) } catch (e) { return dflt }
    }
    // the channel's list and models.dev's, kept for a while: two small GETs,
    // never a request to a model
    let listedAt = 0
    let listed = null
    let catalogAt = 0
    let catalog = null
    const readCatalog = async (signal) => {
      if (catalog && Date.now() - catalogAt < CATALOG_TTL_MS) return catalog
      try {
        const res = await fetch(CATALOG_URL, { headers: { accept: "application/json" }, signal: withTimeout(signal, 15000) })
        if (res.ok) {
          catalog = await res.json()
          catalogAt = Date.now()
        }
      } catch (e) {}
      return catalog
    }
    const discover = async (auth, given, signal) => {
      if (listed && Date.now() - listedAt < LIST_TTL_MS) return listed
      const h = new Headers()
      h.set("authorization", "Bearer " + auth.key)
      h.set("accept", "application/json")
      h.set("user-agent", userAgent())
      h.set("x-opencode-client", "cli")
      const res = await fetch(baseURL + "/models", { headers: h, signal: withTimeout(signal, 20000) })
      if (!res.ok) throw new Error("HTTP " + res.status)
      const ids = modelIds(await res.json())
      if (!ids.length) throw new Error("the list is empty")
      const md = await readCatalog(signal)
      const go = md && md["opencode-go"] ? md["opencode-go"] : null
      const out = {}
      for (const id of ids) {
        const entry = go && go.models ? go.models[id] : undefined
        if (isRetired(entry)) continue
        out[id] = hookModel(id, entry)
      }
      listed = out
      listedAt = Date.now()
      return out
    }
    return {
      async config(cfg) {
        cfg.provider = cfg.provider || {}
        if (!cfg.provider[PROVIDER]) {
          cfg.provider[PROVIDER] = { name: DISPLAY_NAME, npm: "@ai-sdk/openai", api: baseURL, models: BOOTSTRAP_MODELS }
        }
      },
      auth: {
        provider: PROVIDER,
        single: false,
        icon: "https://opencode.ai/favicon-v3.ico",
        maxConcurrency: 4,
        methods: [{ type: "api", label: "OpenCode Go API Key (oc_sk_...)", placeholder: "oc_sk_..." }],
        options: [
          { key: "websocket", label: "Responses over WebSocket", description: "Send Responses turns over the Responses WebSocket, as OpenCode's own client does; off sends them over HTTP alone.", default: true, placement: "top", labels: { zh: "用 WebSocket 发 Responses 请求" }, descriptions: { zh: "打开时按 OpenCode 官方客户端的方式走 Responses WebSocket；关掉就只走普通 HTTP。" } },
          { key: "delta", label: "Send only new turns (previous_response_id)", description: "Keep the socket across turns and send only what a turn adds, as OpenCode's client does. Falls back to the whole conversation whenever the shapes don't line up.", default: true, labels: { zh: "只发新增内容（previous_response_id）" }, descriptions: { zh: "同一会话复用一条长连接，每轮只发新增部分；形状对不上时自动整段重发。" } },
          { key: "fallback", label: "Fall back to HTTP", description: "When the socket cannot be opened, the turn goes over HTTP instead of failing.", default: true, labels: { zh: "握手失败时回落 HTTP" }, descriptions: { zh: "WebSocket 握手失败时，这一轮改用普通 HTTP 发，而不是直接失败。" } },
        ],
        async loader(getAuth) {
          return {
            async fetch(requestInput, init) {
              const auth = await getAuth()
              if (!auth || !auth.key) throw new Error("OpenCode Go needs an API key")
              const request = new Request(requestInput, init)
              if (request.method !== "POST") throw new Error("Unsupported OpenCode Go method")
              const url = new URL(request.url)
              const body = await request.json()
              if (!body || typeof body !== "object" || Array.isArray(body)) throw new Error("Expected a JSON request object")
              const given = request.headers
              const session = sessionOf(given, body)
              const project = input && input.project ? input.project.id : undefined
              const headers = bodyHeaders(auth, session, project, given)
              signFor(url, headers, auth.key)
              const log = { model: body.model }
              const httpOnly = (why) => {
                if (why) console.error("[opencode-go-ws] " + body.model + ": " + why + " -> HTTP")
                return forward(url, body, headers, request.signal)
              }
              if (!url.pathname.endsWith("/responses")) return httpOnly(body.model + ": " + url.pathname + " over HTTP")
              if (!optionOn("websocket", true)) return httpOnly("websocket option off")

              const useDelta = optionOn("delta", true)
              let conn = null
              try {
                conn = await acquire(session, request.url, headers, request.signal, false)
              } catch (error) {
                if (request.signal.aborted) throw error
                if (!optionOn("fallback", true)) throw error
                return httpOnly("websocket failed (" + (error && error.message) + ")")
              }

              const delta = useDelta ? planDelta(conn, body) : null
              const sendBody = delta ? { ...body, input: delta.tail, previous_response_id: delta.previous } : body
              // what this conversation has now told the server, whether the
              // turn went whole or as its one new item
              conn.knownJson = Array.isArray(body.input) ? JSON.stringify(body.input) : ""
              conn.knownCount = Array.isArray(body.input) ? body.input.length : 0
              conn.outCount = 0
              conn.replyId = ""
              try {
                conn.send(socketMessage(sendBody))
              } catch (error) {
                conn.destroy(); forget(conn)
                if (!optionOn("fallback", true)) throw error
                return httpOnly("socket write failed (" + (error && error.message) + ")")
              }
              console.error("[opencode-go-ws] " + body.model + ": WEBSOCKET 101 " + wsTarget(request.url).host + (delta ? " delta(" + delta.tail.length + " new)" : " full") + " session=" + session.slice(0, 8) + "…")

              let first
              try {
                first = await firstEvent(conn, request.signal)
              } catch (error) {
                conn.destroy(); forget(conn)
                // a caller that has gone asks for nothing else
                if (request.signal.aborted) throw error
                if (!optionOn("fallback", true)) throw error
                return httpOnly("websocket lost before the reply began (" + (error && error.message) + ")")
              }

              if (delta) {
                const rejected = first.events.find((x) => (x.event.type === "error" || x.event.type === "response.failed") && isStalePrevious(x.event))
                if (rejected) {
                  console.error("[opencode-go-ws] " + body.model + ": delta rejected (" + (rejected.event.code || (rejected.event.error && rejected.event.error.code) || rejected.event.type) + ") -> resend full")
                  conn.destroy(); forget(conn)
                  try {
                    conn = await acquire(session, request.url, headers, request.signal, true)
                    const full = { ...body }
                    delete full.previous_response_id
                    conn.knownJson = Array.isArray(full.input) ? JSON.stringify(full.input) : ""
                    conn.knownCount = Array.isArray(full.input) ? full.input.length : 0
                    conn.outCount = 0
                    conn.replyId = ""
                    conn.send(socketMessage(full))
                    first = await firstEvent(conn, request.signal)
                  } catch (error) {
                    conn.destroy(); forget(conn)
                    if (request.signal.aborted) throw error
                    if (!optionOn("fallback", true)) throw error
                    return httpOnly("delta rejected and the full turn failed (" + (error && error.message) + ")")
                  }
                }
              }

              const pending = first.events
              if (first.closed) {
                conn.destroy(); forget(conn)
                return new Response(null, { status: 502 })
              }
              return new Response(turnStream(conn, request.signal, pending, log), {
                status: 200,
                headers: { "content-type": "text/event-stream", "cache-control": "no-cache" },
              })
            },
          }
        },
      },
      provider: {
        id: PROVIDER,
        async models(provider, opts = {}) {
          if (!opts.auth) return provider.models
          try {
            const found = await discover(opts.auth, opts.signal)
            return { ...provider.models, ...found }
          } catch (error) {
            console.error("[opencode-go-ws] model list failed: " + (error && error.message))
            const fallback = { ...provider.models }
            fallback[Symbol.for("magpie.fellBack")] = true
            fallback[Symbol.for("magpie.fellBackWhy")] = "opencode's model list: " + (error && error.message)
            return fallback
          }
        },
      },
    }
  },
}
