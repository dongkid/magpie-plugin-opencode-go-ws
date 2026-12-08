// Unit tests for the pieces that need no socket. Run: node test/unit.mjs
import assert from "node:assert/strict"
import { __test } from "../provider.mjs"

const { frameBytes, parseFrames, planDelta, socketMessage, isStalePrevious, sessionOf, openingOf, modelIds, hookModel, configModel } = __test
let passed = 0

function ok(name, fn) {
  try {
    fn()
    passed += 1
    console.log("ok   " + name)
  } catch (error) {
    console.error("FAIL " + name)
    console.error(error && error.stack || error)
    process.exitCode = 1
  }
}

ok("frames round-trip at every length class", () => {
  for (const size of [0, 1, 5, 125, 126, 127, 65535, 65536, 200000]) {
    const payload = Buffer.alloc(size)
    for (let i = 0; i < size; i += 1) payload[i] = i % 251
    const bytes = frameBytes(0x1, payload)
    const state = { buf: Buffer.alloc(0) }
    const frames = parseFrames(state, bytes)
    assert.equal(frames.length, 1, "size " + size)
    assert.equal(frames[0].opcode, 0x1)
    assert.equal(frames[0].fin, true)
    assert.deepEqual(frames[0].payload, payload, "payload " + size)
    assert.equal(state.buf.length, 0, "no leftover at " + size)
  }
})

ok("frames survive being split at every byte", () => {
  const bytes = frameBytes(0x1, Buffer.from("hello over the wire"))
  for (let cut = 1; cut < bytes.length; cut += 1) {
    const state = { buf: Buffer.alloc(0) }
    const first = parseFrames(state, bytes.subarray(0, cut))
    const rest = parseFrames(state, bytes.subarray(cut))
    assert.equal(first.length + rest.length, 1, "cut " + cut)
    assert.equal((first[0] || rest[0]).payload.toString(), "hello over the wire")
  }
})

ok("two frames in one chunk are told apart", () => {
  const state = { buf: Buffer.alloc(0) }
  const both = Buffer.concat([frameBytes(0x1, Buffer.from("a")), frameBytes(0x1, Buffer.from("b"))])
  const frames = parseFrames(state, both)
  assert.equal(frames.length, 2)
  assert.equal(frames[0].payload.toString(), "a")
  assert.equal(frames[1].payload.toString(), "b")
})

ok("ping, pong and close keep their opcode and payload", () => {
  for (const opcode of [0x9, 0xa, 0x8]) {
    const state = { buf: Buffer.alloc(0) }
    const frames = parseFrames(state, frameBytes(opcode, Buffer.from("xy")))
    assert.equal(frames.length, 1)
    assert.equal(frames[0].opcode, opcode)
    assert.equal(frames[0].payload.toString(), "xy")
  }
})

ok("a turn chains when the conversation grew by exactly one item", () => {
  const conn = { replyId: "resp_1", knownJson: JSON.stringify([{ role: "user" }]), knownCount: 1, outCount: 2 }
  const body = { input: [{ role: "user" }, { role: "assistant" }, { role: "assistant" }, { role: "user", note: "new" }] }
  const delta = planDelta(conn, body)
  assert.ok(delta)
  assert.equal(delta.previous, "resp_1")
  assert.equal(delta.tail.length, 1)
  assert.equal(delta.tail[0].note, "new")
})

ok("a turn chains again after a chained turn", () => {
  // turn 2 had sent the whole 4-item conversation and produced 2 items
  const conn = { replyId: "resp_2", knownJson: JSON.stringify([{ a: 1 }, { b: 2 }, { c: 3 }, { d: 4 }]), knownCount: 4, outCount: 2 }
  const body = { input: [{ a: 1 }, { b: 2 }, { c: 3 }, { d: 4 }, { e: 5 }, { f: 6 }, { g: 7 }] }
  const delta = planDelta(conn, body)
  assert.ok(delta)
  assert.deepEqual(delta.tail, [{ g: 7 }])
})

ok("a turn goes whole when anything does not line up", () => {
  const base = { replyId: "resp_1", knownJson: JSON.stringify([{ role: "user" }]), knownCount: 1, outCount: 2 }
  assert.equal(planDelta(base, { input: [{ role: "user" }, { role: "assistant" }, { role: "user" }] }), null, "too short")
  assert.equal(planDelta(base, { input: [{ role: "other" }, { x: 1 }, { x: 2 }, { x: 3 }] }), null, "prefix changed")
  assert.equal(planDelta({ ...base, replyId: "" }, { input: [{ role: "user" }, { x: 1 }, { x: 2 }, { x: 3 }] }), null, "no reply id")
  assert.equal(planDelta(base, { input: "hello" }), null, "input is not a list")
})

ok("the first frame drops the fields a socket must not carry", () => {
  const msg = JSON.parse(socketMessage({ model: "m", input: "hi", stream: true, stream_options: { include_usage: true }, background: true }))
  assert.equal(msg.type, "response.create")
  assert.equal(msg.model, "m")
  assert.equal(msg.input, "hi")
  assert.equal("stream" in msg, false)
  assert.equal("stream_options" in msg, false)
  assert.equal("background" in msg, false)
})

ok("only a missing previous response counts as a stale chain", () => {
  assert.equal(isStalePrevious({ type: "error", error: { code: "previous_response_not_found" } }), true)
  assert.equal(isStalePrevious({ type: "error", error: { code: "rate_limit_exceeded", message: "slow down" } }), false)
  assert.equal(isStalePrevious({ type: "response.failed", response: { error: { message: "boom" } } }), false)
})

const headers = (pairs) => new Headers(pairs)

ok("a named session is used as it came", () => {
  assert.equal(sessionOf(headers({ "x-magpie-session": "conversation-7" }), { input: "hi" }), "conversation-7")
  assert.equal(sessionOf(headers({ "x-session-id": "dsh-123" }), { input: "hi" }), "dsh-123")
  assert.equal(sessionOf(headers({ "x-magpie-session": "  spaced  " }), {}), "spaced")
})

ok("prompt_cache_key keeps the id still when no header names one", () => {
  const one = sessionOf(headers({}), { input: [{ role: "user", content: "a" }], prompt_cache_key: "sess-1" })
  const two = sessionOf(headers({}), { input: [{ role: "user", content: "a" }, { role: "assistant" }, { role: "user", content: "b" }], prompt_cache_key: "sess-1" })
  assert.equal(one, two)
  assert.match(one, /^pc-[0-9a-f]{32}$/)
  assert.notEqual(one, sessionOf(headers({}), { input: [], prompt_cache_key: "sess-2" }))
})

ok("with neither, the conversation opening keeps it still", () => {
  const first = { role: "user", content: [{ type: "input_text", text: "remember 4173" }] }
  const one = sessionOf(headers({}), { input: [first] })
  const two = sessionOf(headers({}), { input: [first, { role: "assistant", content: [] }, { role: "user", content: "what number" }] })
  assert.equal(one, two)
  assert.match(one, /^cv-[0-9a-f]{32}$/)
  const other = sessionOf(headers({}), { input: [{ role: "user", content: [{ type: "input_text", text: "another opening" }] }] })
  assert.notEqual(one, other)
})

ok("a chat body's first user turn opens it too", () => {
  assert.deepEqual(JSON.parse(openingOf({ messages: [{ role: "system", content: "s" }, { role: "user", content: "hello" }] })), { role: "user", content: "hello" })
  assert.equal(openingOf({}), "")
})

ok("a header wins over a cache key and a cache key over the opening", () => {
  const body = { input: [{ role: "user", content: "x" }], prompt_cache_key: "k" }
  assert.equal(sessionOf(headers({ "x-magpie-session": "named" }), body), "named")
  assert.match(sessionOf(headers({}), body), /^pc-/)
})

ok("a /models answer names each model once", () => {
  assert.deepEqual(modelIds({ data: [{ id: "a" }, { id: "b" }, { id: "a" }, { id: "" }, {}] }), ["a", "b"])
  assert.deepEqual(modelIds([{ id: "x" }]), ["x"])
  assert.deepEqual(modelIds(null), [])
})

ok("a catalog entry keeps its own API, package, price and variants", () => {
  const m = hookModel("claude-haiku-5-5", {
    name: "Claude Haiku 5.5",
    provider: { npm: "@ai-sdk/anthropic", api: "https://opencode.ai/inference/go/anthropic/v1" },
    limit: { context: 200000, output: 64000 },
    reasoning: true,
    reasoning_options: [{ type: "effort", values: ["low", "high"] }],
    modalities: { input: ["text", "image"], output: ["text"] },
    cost: { input: 1, output: 5, cache_read: 0.1 },
  })
  assert.equal(m.api.npm, "@ai-sdk/anthropic")
  assert.equal(m.api.url, "https://opencode.ai/inference/go/anthropic/v1")
  assert.equal(m.capabilities.reasoning, true)
  assert.deepEqual(Object.keys(m.variants), ["low", "high"])
  assert.equal(m.cost.input, 1)
  assert.equal(m.cost.cache.read, 0.1)
  assert.equal(m.free, false)
  assert.equal(m.capabilities.input.image, true)
  assert.equal(configModel(m).provider.npm, "@ai-sdk/anthropic")
})

ok("a model with no catalog entry still lists, on the OpenAI gateway", () => {
  const m = hookModel("some-new-model", undefined)
  assert.equal(m.api.url, "https://opencode.ai/inference/go/openai/v1")
  assert.equal(m.api.npm, "@ai-sdk/openai")
  assert.equal(m.limit.context, 128000)
  assert.equal(m.free, true)
})

ok("a zero-price model is marked free", () => {
  assert.equal(hookModel("f", { cost: { input: 0, output: 0 } }).free, true)
  assert.equal(hookModel("p", { cost: { input: 0.15, output: 0.6 } }).free, false)
})

console.log("\n" + passed + " checks passed")
