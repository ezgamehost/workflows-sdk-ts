import { describe, expect, test } from "bun:test"
import { workflow } from "../src/index.ts"
import type { Command, Invocation, JournalEntry } from "../src/protocol/index.ts"
import { execute } from "../src/runtime/execution.ts"
import { FakeLive, entry, invocation, sid } from "./helpers.ts"

const v12 = (entries: JournalEntry[] = [], extra: Partial<Invocation> = {}) => invocation("w", entries, { protocolVersion: "1.2", ...extra })
const cancel = { requestedAt: "2026-12-24T09:00:00Z", graceUntil: "2099-01-01T00:00:00Z" }
const recorded = (value: boolean): Command => ({ type: "valueRecorded", stepId: "patched:v2", name: "patched:v2", value })
const sent = (live: FakeLive, out: Command[]) => [...live.checkpoints.flatMap((c) => c.commands), ...out]
const names = (cs: Command[]) => cs.map((c) => ("name" in c ? `${c.type} ${c.name}` : c.type))

const patched = workflow("w", async ({ step }) => ((await step.patched("v2")) ? step.run("new", () => "new") : step.run("old", () => "old")))

describe("step.patched", () => {
  test("a run that never passed this point takes the new path, recorded once", async () => {
    for (const protocolVersion of ["1.0", "1.2"]) {
      const live = new FakeLive()
      const out = await execute(v12([], { protocolVersion }), patched, live)
      expect(names(sent(live, out))).toEqual(["valueRecorded patched:v2", "stepStarted new", "stepCompleted new", "runCompleted"])
      expect(live.commandsOf(0)[0]).toEqual(recorded(true))
    }
  })

  test("an unclaimed entry, whatever its status, means the old path", async () => {
    const live = new FakeLive()
    const out = await execute(v12([await entry("old", 0, 1, { status: "retrying" })]), patched, live)
    expect(names(sent(live, out))).toEqual(["valueRecorded patched:v2", "stepStarted old", "stepCompleted old", "runCompleted"])
    expect(live.commandsOf(0)[0]).toEqual(recorded(false))
    expect(await execute(v12([await entry("old", 0, 1, { output: "old" })]), patched, new FakeLive())).toEqual([recorded(false), { type: "runCompleted", output: "old" }])
  })

  test("a recorded answer is replayed, not decided again", async () => {
    const journal = [await entry("old", 0, 1, { output: "old" }), await entry("patched:v2", 0, 2, { stepId: "patched:v2", kind: "value", output: false })]
    expect(await execute(v12(journal), patched, new FakeLive())).toEqual([{ type: "runCompleted", output: "old" }])
  })

  test("entries claimed by other branches, pending ones too, don't mean the old path", async () => {
    const wf = workflow("w", async ({ step }) => {
      const work = step.run("work", () => 1)
      await step.run("first", () => 1)
      const on = await step.patched("v2")
      await work
      return on
    })
    const out = await execute(v12([await entry("work", 0, 1, { status: "running", attempt: 0 }), await entry("first", 0, 2, { output: 1 })]), wf, new FakeLive())
    expect(out).toEqual([recorded(true)])
  })

  test("the same id again, in sequence or at once, is the same answer and one record", async () => {
    const wf = workflow("w", async ({ step }) => [...(await Promise.all([step.patched("v2"), step.patched("v2")])), await step.patched("v2")])
    expect(await execute(v12(), wf, new FakeLive())).toEqual([recorded(true), { type: "runCompleted", output: [true, true, true] }])
  })

  test("cancelling: cleanup can call it, also when the code before it had", async () => {
    const wf = workflow("w", async ({ step }) => {
      try { if (await step.patched("v2")) await step.sleep("wait", "1h") } finally { if (await step.patched("v2")) await step.run("cleanup", () => "cleaned") }
    })
    const live = new FakeLive()
    const out = await execute(v12([], { cancel }), wf, live)
    expect(names(sent(live, out))).toEqual(["valueRecorded patched:v2", "stepStarted cleanup", "stepCompleted cleanup", "runFailed"])
    expect(out.at(-1)).toMatchObject({ error: { code: "workflows.cancelled" } })
    const only = workflow("w", async ({ step }) => { try { await step.sleep("wait", "1h") } finally { if (await step.patched("v2")) await step.run("cleanup", () => "cleaned") } })
    const waiting = new FakeLive()
    const res = await execute(v12([await entry("wait", 0, 1, { kind: "sleep", status: "sleeping" })], { cancel }), only, waiting)
    expect(names(sent(waiting, res))).toEqual(["valueRecorded patched:v2", "stepStarted cleanup", "stepCompleted cleanup", "runFailed"])
  })

  test("another patch's record, its call deleted since, doesn't mean the old path", async () => {
    const live = new FakeLive()
    await execute(v12([await entry("patched:v1", 0, 1, { stepId: "patched:v1", kind: "value", output: true })]), patched, live)
    expect(live.commandsOf(0)[0]).toEqual(recorded(true))
  })

  test("a step invocation answers it without recording it, and runs the target older code planned", async () => {
    const wf = workflow("w", async ({ step }) => {
      if (await step.patched("v2")) return step.run("new", () => "new")
      return Promise.all([step.run("p0", () => 0), step.run("p1", () => 1)])
    })
    const planned = { status: "running", attempt: 0 } as const
    const live = new FakeLive()
    const out = await execute(v12([await entry("p0", 0, 1, planned), await entry("p1", 0, 2, planned)], { kind: "step", targetStepId: await sid("p1") }), wf, live)
    expect(names(sent(live, out))).toEqual(["stepStarted p1", "stepCompleted p1"])
  })

  test("a step invocation whose target is already pending runs it first", async () => {
    const wf = workflow("w", async ({ step }) => Promise.race([step.run("work", () => 1), step.patched("v2")]))
    const live = new FakeLive()
    const out = await execute(v12([await entry("work", 0, 1, { status: "running", attempt: 0 })], { kind: "step", targetStepId: await sid("work") }), wf, live)
    expect(names(sent(live, out))).toEqual(["stepStarted work", "stepCompleted work"])
  })

  test("a bad id is an argument error", async () => {
    for (const id of ["", "a b", "a:b", "x".repeat(101), undefined as never]) {
      const out = await execute(v12(), workflow("w", async ({ step }) => step.patched(id)), new FakeLive())
      expect([id, out]).toMatchObject([id, [{ type: "runFailed", error: { code: "user", name: "TypeError" } }]])
    }
  })
})
