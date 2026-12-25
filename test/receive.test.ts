import { describe, expect, test } from "bun:test"
import { workflow } from "../src/index.ts"
import type { Invocation, JournalEntry } from "../src/protocol/index.ts"
import { execute } from "../src/runtime/execution.ts"
import { CheckpointFailed, InvocationSuperseded, httpLive } from "../src/runtime/live.ts"
import { FakeLive, entry, invocation, sid } from "./helpers.ts"

const v12 = (entries: JournalEntry[] = [], extra: Partial<Invocation> = {}) => invocation("w", entries, { protocolVersion: "1.2", ...extra })
const MSGS = [{ id: "0199a3d0-3333-7000-8000-000000000001", body: { stop: true }, sentAt: "2026-12-24T09:00:00.123Z" }]
const cancel = { requestedAt: "2026-12-24T09:00:00Z", graceUntil: "2099-01-01T00:00:00Z" }

const inbox = workflow("w", async ({ step }) => {
  await step.run("work", () => 1)
  return step.receive("message")
})

describe("step.receive", () => {
  test("pending commands are acknowledged first, and the messages need no command", async () => {
    const live = new FakeLive()
    live.inbox = [MSGS]
    const out = await execute(v12(), inbox, live)
    expect(live.checkpoints.map((c) => c.commands.map((x) => x.type))).toEqual([["stepStarted"], ["stepCompleted"]])
    expect(live.receives).toEqual([{ stepId: await sid("message"), name: "message", afterCheckpoints: 2 }])
    expect(out).toEqual([{ type: "runCompleted", output: MSGS }])
  })

  test("with nothing pending there is no checkpoint; each call is its own step", async () => {
    const wf = workflow("w", async ({ step }) => [await step.receive("message"), await step.receive("message")])
    const live = new FakeLive()
    live.inbox = [MSGS]
    expect(await execute(v12(), wf, live)).toEqual([{ type: "runCompleted", output: [MSGS, []] }])
    expect(live.receives).toEqual([{ stepId: await sid("message", 0), name: "message", afterCheckpoints: 0 }, { stepId: await sid("message", 1), name: "message", afterCheckpoints: 0 }])
  })

  test("a recorded receive is replayed without a call", async () => {
    const live = new FakeLive()
    const out = await execute(v12([await entry("work", 0, 1, { output: 1 }), await entry("message", 0, 2, { kind: "value", output: MSGS })]), inbox, live)
    expect([live.receives, out]).toEqual([[], [{ type: "runCompleted", output: MSGS }]])
  })

  test("a step invocation leaves it pending; while cancelling it's refused", async () => {
    const live = new FakeLive()
    expect(await execute(v12([await entry("work", 0, 1, { output: 1 })], { kind: "step", targetStepId: await sid("other") }), inbox, live)).toEqual([])
    const wf = workflow("w", async ({ step }) => { try { await step.sleep("wait", "1h") } finally { await step.receive("message") } })
    expect(await execute(v12([], { cancel }), wf, live)).toMatchObject([{ type: "runFailed", error: { code: "workflows.cancelled" } }])
    expect(live.receives).toEqual([])
  })

  test("a bad name is an argument error", async () => {
    for (const name of ["", "a b", "a:b", "x".repeat(65), undefined as never]) {
      const out = await execute(v12(), workflow("w", async ({ step }) => step.receive(name)), new FakeLive())
      expect([name, out]).toMatchObject([name, [{ type: "runFailed", error: { code: "user", name: "TypeError" } }]])
    }
  })

  test("httpLive: the token, a resend with the same body after a 5xx or a lost answer, and a checkpoint's errors", async () => {
    const calls: { url: string; init: RequestInit }[] = []
    const answers = [() => new Response(null, { status: 503 }), () => { throw new TypeError("reset") }, () => Response.json({ messages: MSGS })]
    const io = httpLive("https://l", "tok", async (url, init) => { calls.push({ url, init: init! }); return answers.shift()!() }, { retryDelayMs: 0 })
    expect(await io.receive("s1", "message")).toEqual(MSGS)
    expect(calls.map((c) => [c.url, c.init.method, (c.init.headers as Record<string, string>).Authorization, JSON.parse(String(c.init.body))]))
      .toEqual(Array(3).fill(["https://l/v1/invocations/receive", "POST", "Bearer tok", { stepId: "s1", name: "message" }]))
    const answering = (status: number) => httpLive("https://l", "t", async () => new Response(null, { status }), { retryDelayMs: 0 }).receive("s1", "message")
    await expect(answering(409)).rejects.toBeInstanceOf(InvocationSuperseded)
    await expect(answering(400)).rejects.toBeInstanceOf(CheckpointFailed)
  })

  test("httpLive: a cut-off answer is resent; one without messages fails the invocation at once", async () => {
    const receiving = async (...bodies: string[]) => {
      let calls = 0
      const io = httpLive("https://l", "t", async () => new Response(bodies[Math.min(calls++, bodies.length - 1)]), { retryDelayMs: 0 })
      const got = await io.receive("s1", "message").catch((e) => e)
      return [got instanceof CheckpointFailed ? got.code : got, calls]
    }
    const good = JSON.stringify({ messages: MSGS })
    expect(await receiving(good.slice(0, 20), good)).toEqual([MSGS, 2])
    expect(await receiving("<html>")).toEqual(["checkpoint_failed", 4])
    for (const body of ["{}", '{"messages":null}', "null"]) expect([body, await receiving(body)]).toEqual([body, ["checkpoint_failed", 1]])
  })
})
