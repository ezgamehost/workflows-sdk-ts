import { expect, test } from "bun:test"
import { acknowledgeLake, decideLake, LakeApiError, LakeClient, lakeManifestDigest, lakeMatchesRun, parseLakeInput, transformLake, workflow } from "../src/index.ts"
import type { FetchLike, LakePart, LakeSealed, Run } from "../src/index.ts"
import { execute } from "../src/runtime/execution.ts"
import { FakeLive, invocation, entry, sid } from "./helpers.ts"
import example from "./lake.json"

const { transform, gate, afterPublish } = example
const [empty, multi] = [example.manifests[0]!, example.manifests[1]!]
const transformId = "cc18dd82-7a9a-8102-825b-e2d8c2b8b1eb"
const base = "https://lake.ezghcloud.com/v1/organizations/0199a3c2-5b1e-7d40-9f3a-2c8e6b1d4f70/projects/0199a3c2-5b1e-7d40-9f3a-2c8e6b1d4f71/pipelines/lpl_7t478fy5s012/runs/lpr_987654321xyz/steps/transform/assignments/assign_1"
const apiKey = "test-bot-credential"
const arrow = "application/vnd.apache.arrow.stream"
const data = (s: string) => new TextEncoder().encode(s)
const receipt: LakeSealed = { artifactId: "art_1", digest: multi.manifestDigest }
function response(bytes: string, part: LakePart) {
  return new Response(data(bytes), { headers: { "Content-Type": arrow, "Content-Length": part.bytes, "X-Lake-Digest": part.digest } })
}
const start = (id = transformId) => invocation("orders", [], { run: { id, input: transform, attempt: 1, workflow: "orders", startedAt: "2026-10-09T12:00:00Z" } })
const options = (fetch: FetchLike) => ({ apiKey, fetch })
const page = (parts: LakePart[] = [], sealed: LakeSealed | null = null, nextCursor: string | null = null) => Response.json({ parts, sealed, nextCursor })
const inputPage = (parts = multi.parts, nextCursor: string | null = null, schema = multi.schema) => Response.json({ schema, parts, nextCursor })

test("Lake application inputs bind decisions, deliveries and canonical manifests", async () => {
  for (const decision of ["approve", "reject"] as const)
    expect(decideLake(gate, decision)).toEqual({ ...gate.review, decision })
  expect(() => decideLake(gate, "approved" as "approve")).toThrow()
  expect(() => decideLake(transform, "approve")).toThrow()
  expect(() => acknowledgeLake(gate)).toThrow()
  expect(acknowledgeLake(afterPublish)).toEqual({ deliveryId: afterPublish.delivery.deliveryId })
  expect(await lakeMatchesRun(gate, "92c10767-130c-83bf-a869-56b7f5af3f65")).toBe(true)
  expect(await lakeMatchesRun(transform, transformId)).toBe(true)
  expect(await lakeMatchesRun(afterPublish, "8fa17755-8ecb-815f-9424-db226ca89fd1")).toBe(true)
  expect(await lakeMatchesRun(gate, transformId)).toBe(false)
  const links: Pick<Run, "pipelineId" | "pipelineRunId"> = { pipelineId: transform.pipelineId, pipelineRunId: transform.runId }
  expect(links.pipelineRunId).toBe("lpr_987654321xyz")
  for (const v of example.manifests) {
    expect(await lakeManifestDigest(v.schema, v.parts)).toBe(v.manifestDigest)
  }
  const a = transform.assignment
  for (const patch of [
    { nodeId: "../input" }, { epoch: Number.MAX_SAFE_INTEGER + 1 }, { deadline: "2026-02-29T00:00:00.000Z" },
    { dispatchId: transformId.toUpperCase() }, { url: "https://attacker" }, { assignment: { ...a, inputs: ["clean", "clean"] } },
    { assignment: { ...a, schema: [{ ...a.schema[0], type: "decimal(1,3)" }] } },
    { assignment: { ...a, schema: a.schema.map(c => ({ ...c, fieldId: 1 })) } },
    { assignment: { ...a, schema: [{ fieldId: 0, name: "id", type: "int" }] } },
    { assignment: { ...a, maxBytes: "0" } }, { assignment: { ...a, assignmentId: "?alias" } },
  ]) expect(() => parseLakeInput({ ...transform, ...patch })).toThrow()
})

test("the durable step verifies each page, resumes writes, then replays only the sealed receipt", async () => {
  const seen: string[] = []
  let puts = 0, seals = 0
  const fetch: FetchLike = async (url, init) => {
    expect(url.startsWith(base + "/")).toBe(true)
    const path = url.slice(base.length).split("?")[0]
    const cursor = new URL(url).searchParams.get("cursor")
    const headers = new Headers(init?.headers)
    expect(headers.get("authorization")).toBe("Bearer " + apiKey)
    expect(init?.redirect).toBe("manual")
    expect(init?.credentials).toBe("omit")
    expect(init?.signal).toBeInstanceOf(AbortSignal)
    const op = init?.method + " " + path
    seen.push(op)
    switch (op) {
      case "GET /output": return seals ? page(multi.parts, receipt) : page(multi.parts.slice(0, 1))
      case "GET /inputs/clean/parts":
        if (!cursor) return inputPage(multi.parts.slice(0, 1), "signed +/=")
        expect(cursor).toBe("signed +/=")
        return inputPage(multi.parts.slice(1))
      case "GET /inputs/clean/parts/0": return response("abc", multi.parts[0]!)
      case "GET /inputs/clean/parts/1": return response("defg", multi.parts[1]!)
      case "PUT /output/parts/1":
        puts++
        expect(await new Response(init?.body).text()).toBe("defg")
        expect(headers.get("content-type")).toBe(arrow)
        expect(headers.get("content-length")).toBe("4")
        expect(headers.get("x-lake-rows")).toBe("2")
        expect(headers.get("x-lake-digest")).toBe(multi.parts[1]!.digest)
        return Response.json(multi.parts[1], { status: 201 })
      case "POST /output/seal":
        seals++
        expect(headers.get("idempotency-key")).toBe(multi.sealKey)
        expect(await new Response(init?.body).json()).toEqual({ partCount: 2, rows: "3", schema: multi.schema, manifestDigest: multi.manifestDigest })
        return Response.json(receipt)
      default: throw new Error("unexpected route")
    }
  }
  const wf = workflow("orders", async ctx => transformLake(ctx, "copy", options(fetch), async (lake, out) => {
    const reader = await lake.openInput("clean")
    expect(reader.schema).toEqual(multi.schema)
    for await (const { part, data } of reader) await out.writePart(data, part.rows)
  }))
  for (let n = 0; n < 2; n++) {
    expect(await execute(start(), wf, new FakeLive())).toEqual([
      { type: "stepCompleted", name: "copy", stepId: await sid("copy"), output: receipt },
      { type: "runCompleted", output: receipt },
    ])
  }
  expect([puts, seals]).toEqual([1, 1])
  const count = seen.length
  const replay = start()
  replay.journal!.entries = [await entry("copy", 0, 1, { output: receipt })]
  expect(await execute(replay, wf, new FakeLive())).toEqual([{ type: "runCompleted", output: receipt }])
  const refused = await execute(start("0199a3d0-2b3c-7d4e-9f50-6b7c8d9e0f1a"), wf, new FakeLive())
  expect(refused[0]?.type).toBe("stepFailed")
  expect(seen).toHaveLength(count)
})

test("an empty seal uses the assigned schema and zero rows", async () => {
  const client = new LakeClient(transform, options(async (_url, init) => {
    if (init?.method === "GET") return page()
    expect(new Headers(init?.headers).get("idempotency-key")).toBe(empty.sealKey)
    expect(await new Response(init?.body).json()).toEqual({ partCount: 0, rows: "0", schema: empty.schema, manifestDigest: empty.manifestDigest })
    return Response.json({ artifactId: "empty", digest: empty.manifestDigest })
  }))
  const out = await client.resumeOutput()
  expect(await out.seal()).toEqual({ artifactId: "empty", digest: empty.manifestDigest })
})

test("unconfirmed writes need a new writer and mismatches never seal", async () => {
  let writes = 0, seals = 0
  const c = new LakeClient(transform, options(async (url, init) => {
    if (init?.method === "GET") return new URL(url).search ? page(multi.parts.slice(1)) : page(multi.parts.slice(0, 1), null, writes ? "next" : null)
    if (init?.method === "PUT") { writes++; throw new Error(apiKey) }
    seals++
    return Response.json(receipt)
  }))
  let out = await c.resumeOutput()
  await out.writePart(data("abc"), 1)
  await expect(out.writePart(data("defg"), 2n)).rejects.toBeInstanceOf(LakeApiError)
  await expect(out.seal()).rejects.toThrow()
  out = await c.resumeOutput()
  await expect(out.writePart(data("bad"), 1)).rejects.toThrow()
  await expect(out.seal()).rejects.toThrow()
  out = await c.resumeOutput()
  await expect(out.seal()).rejects.toThrow()
  await out.writePart(data("abc"), "1")
  await out.writePart(data("defg"), 2)
  expect(await out.seal()).toEqual(receipt)
  expect([writes, seals]).toEqual([1, 1])
  for (const bad of [() => page(multi.parts.slice(1)), () => page(multi.parts, { ...receipt, digest: empty.manifestDigest }), () => page([], null, "next"), () => page([{ ...multi.parts[0]!, rows: "9223372036854775808" }])])
    await expect(new LakeClient(transform, options(async () => bad())).resumeOutput()).rejects.toThrow()
})

test("parts stay scoped and unverified data never reaches the iterator", async () => {
  for (const baseUrl of ["http://lake.example.com", "https://host/path", "https://user@host", "file:///tmp", "https://h?a=1", "https://h#fragment"])
    expect(() => new LakeClient(transform, { apiKey, baseUrl })).toThrow()
  expect(() => new LakeClient(transform, { apiKey: "" })).toThrow()
  let sent = 0
  const c = new LakeClient(transform, options(async () => { sent++; return page() }))
  expect(JSON.stringify(c)).not.toContain(apiKey)
  await expect(c.openInput("another")).rejects.toThrow()
  expect(sent).toBe(0)
  for (const mode of ["digest", "header", "length", "missing", "type", "duplicate", "schema", "cursor", "redirect", "budget"]) {
    const client = new LakeClient(transform, options(async url => {
      if (mode === "redirect") return new Response(apiKey, { status: 307, headers: { location: "https://attacker.test/" } })
      if (mode === "duplicate") return new Response(`{"schema":null,"schema":${JSON.stringify(multi.schema)},"parts":[],"nextCursor":null}`, { headers: { "Content-Type": "application/json" } })
      if (mode === "budget") return inputPage([{ ...multi.parts[0]!, bytes: "8388609" }])
      if (url.endsWith("/parts")) return inputPage(multi.parts.slice(0, 1), mode === "schema" || mode === "cursor" ? "c" : null)
      if (url.includes("cursor=")) return inputPage(multi.parts.slice(1), mode === "cursor" ? "c" : null, mode === "schema" ? multi.schema.slice(1) : multi.schema)
      const r = response(mode === "digest" ? "bad" : "abc", multi.parts[0]!)
      if (mode === "header") r.headers.set("X-Lake-Digest", multi.parts[1]!.digest)
      if (mode === "length") r.headers.set("Content-Length", "4")
      if (mode === "missing") r.headers.delete("Content-Length")
      if (mode === "type") r.headers.set("Content-Type", "application/json")
      return r
    }))
    let released = 0
    const read = async () => { for await (const _part of await client.openInput("clean")) released++ }
    await expect(read()).rejects.toThrow()
    expect(released).toBe(mode === "schema" || mode === "cursor" ? 1 : 0)
  }
})

test("fails closed on invalid output and preserves retry timing without returning server text", async () => {
  const small = { ...transform, assignment: { ...transform.assignment, maxBytes: "3" } }
  for (const [bytes, count] of [[data("long"), 1], [data(""), 1], [data("abc"), -1], [data("abc"), 2 ** 53], [data("abc"), "9223372036854775808"], [data("abc"), 1]] as const) {
    const c = new LakeClient(small, options(async (_url, init) => init?.method === "GET" ? page() : Response.json(multi.parts[1])))
    const out = await c.resumeOutput()
    await expect(out.writePart(bytes, count)).rejects.toThrow()
    await expect(out.seal()).rejects.toThrow()
  }
  const retry = new LakeClient(transform, options(async () => new Response(apiKey, { status: 429, headers: { "Retry-After": "90" } })))
  await expect(retry.resumeOutput()).rejects.toMatchObject({ status: 429, retryAfterSeconds: 90 })
  for (const code of [200, 403, 503]) {
    const wf = workflow("orders", async ctx => transformLake(ctx, "copy", options(async () => code === 200 ? page() : new Response(apiKey, { status: code, headers: { "Retry-After": "17" } })), async () => { throw new Error(apiKey) }))
    const commands = await execute(start(), wf, new FakeLive())
    expect(JSON.stringify(commands)).not.toContain(apiKey)
    expect(commands[0]?.type).toBe("stepFailed")
    if (code === 403) expect(commands[0]).toMatchObject({ retryable: false })
    if (code === 503) expect(commands[0]).toMatchObject({ retryAfterMs: 17000 })
  }
})

test("real Fetch transport sends raw parts and refuses same-origin redirects and aborted requests", async () => {
  let writes = 0, unexpected = 0, redirected = false
  const fake = Bun.serve({
    hostname: "127.0.0.1", port: 0,
    async fetch(req) {
      const path = new URL(req.url).pathname.slice(new URL(base).pathname.length)
      if (path === "/output") return redirected ? new Response(null, { status: 307, headers: { location: "/forbidden" } }) : page()
      if (path === "/output/parts/0" && req.method === "PUT" && req.headers.get("authorization") === "Bearer " + apiKey &&
        req.headers.get("content-type") === arrow && req.headers.get("content-length") === "3" && await req.text() === "abc") {
        writes++
        return Response.json(multi.parts[0], { status: 201 })
      }
      unexpected++
      return new Response(null, { status: 401 })
    },
  })
  try {
    const baseUrl = "http://127.0.0.1:" + fake.port
    const controller = new AbortController()
    const client = new LakeClient(transform, { baseUrl, apiKey, signal: controller.signal })
    const out = await client.resumeOutput()
    await out.writePart(data("abc"), 1)
    redirected = true
    await expect(client.resumeOutput()).rejects.toMatchObject({ status: 307 })
    controller.abort()
    await expect(client.resumeOutput()).rejects.toMatchObject({ status: 0 })
    expect([writes, unexpected]).toEqual([1, 0])
  } finally { fake.stop(true) }
})

test("the writer refuses an inconsistent seal or a changed acknowledged prefix", async () => {
  let requests = 0
  const wrong = new LakeClient(transform, options(async (_, init) => init?.method === "GET" ? page() : Response.json(receipt)))
  await expect((await wrong.resumeOutput()).seal()).rejects.toThrow()
  const changed = new LakeClient(transform, options(async () => {
    requests++
    return requests === 1 ? page(multi.parts.slice(0, 1), receipt, "next") : page(multi.parts.slice(1))
  }))
  await expect(changed.resumeOutput()).rejects.toThrow()
  const over = new LakeClient(transform, options(async () => page()))
  await expect((await over.resumeOutput()).writePart(new Uint8Array((8 << 20) + 1), 1)).rejects.toThrow()
})

test("an empty output has no parts and part rows cannot exceed eight times its byte length", async () => {
  for (const rows of ["0", "25"])
    await expect(lakeManifestDigest(multi.schema, [{ ...multi.parts[0]!, rows }])).rejects.toThrow()
})
