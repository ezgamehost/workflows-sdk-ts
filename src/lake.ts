import { toHex, utf8 } from "./protocol/bytes.ts"
import type { StepRunContext, StepRunOptions, WorkflowContext } from "./runtime/context.ts"
import { NonRetriableError, RetryAfterError } from "./runtime/errors.ts"
import type { FetchLike } from "./runtime/live.ts"

// Lake's workflow envelope contains identifiers and schema only. Each request
// to Lake needs the separate, assigned workload bot's own bearer.
export interface LakeColumn { name: string; type: string; required: boolean; fieldId: number }
export interface LakePart { ordinal: number; bytes: string; rows: string; digest: string }
export interface LakeReview { reviewId: string; digest: string }
export interface LakeAssignment { assignmentId: string; workloadBotId: string; inputs: string[]; schema: LakeColumn[]; maxBytes: string }
export interface LakeDelivery { deliveryId: string; snapshots: { tableId: string; snapshotId: string }[] }
export interface LakeSealed { artifactId: string; digest: string }
export interface LakeDecision extends LakeReview { decision: "approve" | "reject" }
export interface LakeAcknowledgement { deliveryId: string }
export type LakeInput = {
  organizationId: string; projectId: string; pipelineId: string; runId: string
  nodeId: string; dispatchId: string; epoch: number; deadline: string
} & (
  | { mode: "gate"; review: LakeReview; assignment: null; delivery: null }
  | { mode: "transform"; review: null; assignment: LakeAssignment; delivery: null }
  | { mode: "afterPublish"; review: null; assignment: null; delivery: LakeDelivery }
)

const maxBytes = 8 << 20, maxParts = 8192, maxMetadata = 2 << 20, maxRows = 9223372036854775807n
const arrow = "application/vnd.apache.arrow.stream"
const uuid = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/
const name = /^[a-z][a-z0-9_]{0,62}$/, opaque = /^[A-Za-z0-9_-]{1,128}$/, digest = /^[0-9a-f]{64}$/
class InvalidLakeData extends Error { constructor() { super("Invalid Lake scope, part or receipt") } }
function requireLake(ok: unknown): asserts ok { if (!ok) throw new InvalidLakeData() }
function object(v: unknown, keys: string): Record<string, unknown> {
  const fields = keys.split(" ")
  requireLake(v !== null && typeof v === "object" && !Array.isArray(v) && Object.keys(v).length === fields.length && fields.every(k => Object.hasOwn(v, k)))
  return v as Record<string, unknown>
}
function text(v: unknown, pattern: RegExp): string {
  requireLake(typeof v === "string" && pattern.exec(v)?.[0] === v)
  return v
}
function number(v: unknown, min: number, max: number): number {
  requireLake(typeof v === "number" && Number.isSafeInteger(v) && v >= min && v <= max)
  return v
}
function count(v: unknown): string {
  const s = text(v, /^(0|[1-9][0-9]{0,18})$/)
  requireLake(BigInt(s) <= maxRows)
  return s
}
function columns(v: unknown): LakeColumn[] {
  requireLake(Array.isArray(v) && v.length >= 1 && v.length <= 128)
  const names = new Set<string>(), fields = new Set<number>()
  return Array.from(v, item => {
    const c = object(item, "fieldId name required type")
    const fieldId = number(c.fieldId, 0, 2147483647)
    const col = text(c.name, name)
    const type = text(c.type, /^(string|boolean|int|long|double|date|timestamptz|decimal\([1-9][0-9]?,(0|[1-9][0-9]?)\))$/)
    const decimal = /^decimal\((\d+),(\d+)\)$/.exec(type)
    requireLake(!decimal || Number(decimal[1]) <= 38 && Number(decimal[2]) <= Number(decimal[1]))
    requireLake(!names.has(col) && (fieldId === 0 || !fields.has(fieldId)) && typeof c.required === "boolean")
    fields.add(fieldId)
    names.add(col)
    // Canonical key order. Every string is ASCII and fieldId is always present.
    return { fieldId, name: col, required: c.required, type }
  })
}

/** Validate the exact workflow envelope and copy it into plain application data. */
export function parseLakeInput(input: unknown): LakeInput {
  const v = object(input, "mode organizationId projectId pipelineId runId nodeId dispatchId epoch deadline review assignment delivery")
  const deadline = text(v.deadline, /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$/)
  requireLake(Number.isFinite(Date.parse(deadline)) && new Date(deadline).toISOString() === deadline)
  const common = {
    deadline, organizationId: text(v.organizationId, uuid), projectId: text(v.projectId, uuid),
    pipelineId: text(v.pipelineId, /^lpl_[a-z0-9]{12}$/), runId: text(v.runId, /^lpr_[a-z0-9]{12}$/),
    dispatchId: text(v.dispatchId, uuid), epoch: number(v.epoch, 1, Number.MAX_SAFE_INTEGER), nodeId: text(v.nodeId, name),
  }
  switch (v.mode) {
    case "gate": {
      requireLake(v.assignment === null && v.delivery === null)
      const r = object(v.review, "reviewId digest")
      return { ...common, mode: v.mode, review: { reviewId: text(r.reviewId, opaque), digest: text(r.digest, digest) }, assignment: null, delivery: null }
    }
    case "transform": {
      requireLake(v.review === null && v.delivery === null)
      const a = object(v.assignment, "assignmentId workloadBotId inputs schema maxBytes")
      requireLake(Array.isArray(a.inputs) && a.inputs.length >= 1 && a.inputs.length <= 32)
      const inputs = Array.from(a.inputs, value => text(value, name))
      requireLake(new Set(inputs).size === inputs.length)
      const assignment = { assignmentId: text(a.assignmentId, opaque), workloadBotId: text(a.workloadBotId, /^bot_[a-z0-9]{12}$/),
        inputs, schema: columns(a.schema), maxBytes: text(a.maxBytes, /^[1-9][0-9]{0,10}$/) }
      return { ...common, mode: v.mode, review: null, assignment, delivery: null }
    }
    case "afterPublish": {
      requireLake(v.review === null && v.assignment === null)
      const d = object(v.delivery, "deliveryId snapshots")
      requireLake(Array.isArray(d.snapshots) && d.snapshots.length >= 1 && d.snapshots.length <= 4)
      const snapshots = Array.from(d.snapshots, value => {
        const s = object(value, "tableId snapshotId")
        requireLake(s.snapshotId !== "0")
        return { tableId: text(s.tableId, /^ltb_[a-z0-9]{12}$/), snapshotId: count(s.snapshotId) }
      })
      requireLake(new Set(snapshots.map(s => s.tableId)).size === snapshots.length)
      return { ...common, mode: v.mode, review: null, assignment: null, delivery: { deliveryId: text(d.deliveryId, opaque), snapshots } }
    }
    default: throw new InvalidLakeData()
  }
}

async function sha(bytes: Uint8Array<ArrayBuffer>) {
  return toHex(new Uint8Array(await crypto.subtle.digest("SHA-256", bytes)))
}

/** Check the derived workflow run before a gate or delivery uses application privileges. */
export async function lakeMatchesRun(input: unknown, runId: string): Promise<boolean> {
  const v = parseLakeInput(input)
  const data = utf8(`workflows.lake.pipeline.v1\0${v.projectId}\0${v.dispatchId}`)
  const b = new Uint8Array(await crypto.subtle.digest("SHA-256", data))
  b[6] = 0x80 | (b[16]! & 3)
  b[7] = b[17]!
  b[8] = 0x80 | (b[8]! & 63)
  const h = toHex(b)
  return runId === `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20, 32)}`
}

/** Apply the application's approval policy first. */
export function decideLake(input: unknown, decision: "approve" | "reject"): LakeDecision {
  const v = parseLakeInput(input)
  requireLake(v.mode === "gate" && (decision === "approve" || decision === "reject"))
  return { decision, ...v.review }
}

/** Deduplicate external effects by deliveryId before acknowledging publication. */
export function acknowledgeLake(input: unknown): LakeAcknowledgement {
  const v = parseLakeInput(input)
  requireLake(v.mode === "afterPublish")
  return { deliveryId: v.delivery.deliveryId }
}

function partAt(input: unknown, ordinal: number): LakePart {
  const p = object(input, "bytes digest ordinal rows")
  const bytes = count(p.bytes)
  requireLake(p.ordinal === ordinal && ordinal >= 0 && ordinal < maxParts && Number(bytes) > 0 && Number(bytes) <= maxBytes)
  const rows = count(p.rows)
  requireLake(BigInt(rows) > 0n && BigInt(rows) <= BigInt(bytes) * 8n)
  return { bytes, digest: text(p.digest, digest), ordinal, rows }
}

/** Compute the canonical digest over the whole ordered output, including an empty part list. */
export async function lakeManifestDigest(schema: readonly LakeColumn[], parts: readonly LakePart[]): Promise<string> {
  requireLake(Array.isArray(parts) && parts.length <= maxParts)
  const all = Array.from(parts, partAt)
  requireLake(all.reduce((sum, p) => sum + BigInt(p.rows), 0n) <= maxRows)
  return sha(utf8(JSON.stringify({ parts: all, schema: columns(schema) })))
}

export interface LakeClientOptions {
  /** Explicit bearer of the assigned workload bot. */
  apiKey: string
  baseUrl?: string
  fetch?: FetchLike
  timeoutMs?: number
  signal?: AbortSignal
}
export interface LakeReader extends AsyncIterable<{ part: LakePart; data: Uint8Array }> {
  readonly schema: readonly LakeColumn[]
}
export interface LakeWriter {
  /** Reproduce all parts from zero on retry, including acknowledged parts. */
  writePart(data: Uint8Array, rows: bigint | number | string): Promise<void>
  /** Explicitly seals zero rows with the assigned schema when no parts were written. */
  seal(): Promise<LakeSealed>
}

export class LakeApiError extends Error {
  override name = "LakeApiError"
  constructor(readonly status: number, readonly retryAfterSeconds?: number) {
    super(status ? `Lake request failed (HTTP ${status})` : "Lake request failed in transit")
  }
}

function origin(value: string): string {
  text(value, /^https?:\/\/[^/?#@\\\s]+\/?$/)
  let url: URL
  try { url = new URL(value) } catch { throw new InvalidLakeData() }
  requireLake(url.protocol === "https:" || ["localhost", "127.0.0.1", "[::1]"].includes(url.hostname))
  return url.origin
}

// Count object separators in the original text. JSON.parse otherwise silently
// keeps only the last value for a repeated key, including escaped aliases.
function metadata(bytes: Uint8Array): unknown {
  try {
    const raw = new TextDecoder("utf-8", { fatal: true }).decode(bytes)
    let quoted = false, keys = 0
    for (let i = 0; i < raw.length; i++) {
      if (quoted && raw[i] === "\\") i++
      else if (raw[i] === '"') quoted = !quoted
      else if (!quoted && raw[i] === ":") keys++
    }
    const result: unknown = JSON.parse(raw, (_, value: unknown) => {
      if (value && typeof value === "object" && !Array.isArray(value)) keys -= Object.keys(value).length
      return value
    })
    requireLake(keys === 0)
    return result
  } catch { throw new InvalidLakeData() }
}

// Stop reading at the bound, including when the peer omitted Content-Length.
async function bounded(response: Response, limit: number): Promise<Uint8Array<ArrayBuffer>> {
  const reader = response.body?.getReader()
  requireLake(reader)
  let length = 0
  let bytes = new Uint8Array(Math.min(limit, 16 * 1024))
  try {
    for (;;) {
      const chunk = await reader.read()
      if (chunk.done) return bytes.subarray(0, length)
      const next = length + chunk.value.byteLength
      requireLake(next <= limit)
      if (next > bytes.length) {
        const more = new Uint8Array(Math.min(limit, Math.max(bytes.length * 2, next)))
        more.set(bytes)
        bytes = more
      }
      bytes.set(chunk.value, length)
      length = next
    }
  } finally {
    reader.releaseLock()
  }
}

interface RequestOptions {
  expected?: LakePart
  upload?: LakePart
  body?: Uint8Array<ArrayBuffer>
  key?: string
}

async function readPage(data: Record<string, unknown>, ordinal: number, seen: Set<string>) {
  const { parts, nextCursor } = data
  requireLake(Array.isArray(parts) && ordinal + parts.length <= maxParts)
  if (nextCursor !== null) {
    requireLake(typeof nextCursor === "string" && nextCursor.length > 0 && nextCursor.length <= 8192)
    requireLake(parts.length > 0 && ordinal + parts.length < maxParts)
    const hash = await sha(utf8(nextCursor))
    requireLake(!seen.has(hash))
    seen.add(hash)
  }
  return { parts: Array.from(parts, (p, i) => partAt(p, ordinal + i)), nextCursor }
}
function cursor(value: string | null) { return value === null ? "" : "?cursor=" + encodeURIComponent(value) }
function sealed(value: unknown): LakeSealed {
  const r = object(value, "artifactId digest")
  return { artifactId: text(r.artifactId, opaque), digest: text(r.digest, digest) }
}
function sameSeal(a: LakeSealed | null, b: LakeSealed | null) {
  return a?.artifactId === b?.artifactId && a?.digest === b?.digest
}
function matches(a: LakePart, b: LakePart) {
  return a.ordinal === b.ordinal && a.rows === b.rows && a.bytes === b.bytes && a.digest === b.digest
}

/** A single assignment. No ambient credentials, redirects or caller-supplied part paths. */
export class LakeClient {
  readonly #base: string
  readonly #key: string
  readonly #assignment: LakeAssignment
  readonly #dispatch: string
  readonly #fetch: FetchLike
  readonly #timeout: number
  readonly #signal?: AbortSignal
  constructor(input: unknown, opts: LakeClientOptions) {
    const v = parseLakeInput(input)
    requireLake(v.mode === "transform")
    const base = origin(opts.baseUrl ?? "https://lake.ezghcloud.com")
    this.#base = `${base}/v1/organizations/${v.organizationId}/projects/${v.projectId}/pipelines/${v.pipelineId}/runs/${v.runId}/steps/${v.nodeId}/assignments/${v.assignment.assignmentId}`
    this.#key = text(opts.apiKey, /^[!-~]+$/)
    this.#assignment = v.assignment
    this.#dispatch = v.dispatchId
    this.#fetch = opts.fetch ?? ((url, init) => fetch(url, init))
    this.#timeout = number(opts.timeoutMs ?? 70000, 1, 2147483647)
    this.#signal = opts.signal
  }

  async #request(path: string, opts: RequestOptions = {}): Promise<unknown> {
    const { expected, body, upload, key } = opts
    const headers = new Headers({ Authorization: "Bearer " + this.#key, Accept: expected ? arrow : "application/json", "Accept-Encoding": "identity" })
    if (upload) {
      headers.set("Content-Type", arrow)
      headers.set("Content-Length", upload.bytes)
      headers.set("X-Lake-Rows", upload.rows)
      headers.set("X-Lake-Digest", upload.digest)
    }
    if (key) {
      headers.set("Content-Type", "application/json")
      headers.set("Idempotency-Key", key)
    }
    const controller = new AbortController()
    const abort = () => controller.abort()
    this.#signal?.addEventListener("abort", abort, { once: true })
    const timeout = setTimeout(abort, this.#timeout)
    let res: Response | undefined
    try {
      if (this.#signal?.aborted) throw new LakeApiError(0)
      res = await this.#fetch(this.#base + path, {
        method: upload ? "PUT" : key ? "POST" : "GET", body, headers, cache: "no-store",
        credentials: "omit", redirect: "manual", signal: controller.signal,
      })
      if (res.status !== 200 && !(upload && res.status === 201)) {
        const hint = res.headers.get("retry-after")
        const seconds = hint && /^[0-9]+$/.test(hint) ? Math.min(Number(hint), 86400) : undefined
        throw new LakeApiError(res.status, seconds)
      }
      requireLake(!res.redirected && (res.headers.get("content-encoding") ?? "identity").toLowerCase() === "identity")
      const type = res.headers.get("content-type")?.split(";")[0]?.trim().toLowerCase()
      const length = res.headers.get("content-length")
      if (expected) {
        requireLake(type === arrow && length === expected.bytes && res.headers.get("x-lake-digest") === expected.digest)
        const bytes = await bounded(res, Number(expected.bytes))
        requireLake(bytes.length === Number(expected.bytes) && await sha(bytes) === expected.digest)
        return bytes
      }
      requireLake(type === "application/json" && (length === null || Number(count(length)) <= maxMetadata))
      const bytes = await bounded(res, maxMetadata)
      requireLake(length === null || bytes.length === Number(length))
      return metadata(bytes)
    } catch (err) {
      if (err instanceof InvalidLakeData || err instanceof LakeApiError) throw err
      throw new LakeApiError(0)
    } finally {
      clearTimeout(timeout)
      this.#signal?.removeEventListener("abort", abort)
      if (res?.body && !res.body.locked) void res.body.cancel().catch(() => {})
    }
  }

  /** A one-pass reader. Even an empty input has a schema. */
  async openInput(input: string): Promise<LakeReader> {
    requireLake(this.#assignment.inputs.includes(input))
    const path = "/inputs/" + input + "/parts"
    const seen = new Set<string>()
    const load = async (next: string | null, ordinal: number) => {
      const v = object(await this.#request(path + cursor(next)), "schema parts nextCursor")
      return { schema: columns(v.schema), ...await readPage(v, ordinal, seen) }
    }
    const first = await load(null, 0)
    const read = async (part: LakePart) => await this.#request(path + "/" + part.ordinal, { expected: part }) as Uint8Array
    async function* parts() {
      let page = first, ordinal = 0
      for (;;) {
        for (const part of page.parts) {
          const data = await read(part)
          ordinal++
          yield { part, data }
        }
        if (page.nextCursor === null) return
        page = await load(page.nextCursor, ordinal)
        requireLake(JSON.stringify(first.schema) === JSON.stringify(page.schema))
      }
    }
    const iterator = parts()
    return { schema: first.schema.map(c => ({ ...c })), [Symbol.asyncIterator]: () => iterator }
  }

  /** Recover an uncertain write or seal. The writer compares every regenerated part. */
  async resumeOutput(): Promise<LakeWriter> {
    const a = this.#assignment
    const parts: LakePart[] = [], seen = new Set<string>()
    let next: string | null = null, prior: LakeSealed | null = null, bytes = 0
    do {
      const v = object(await this.#request("/output" + cursor(next)), "parts sealed nextCursor")
      const page = await readPage(v, parts.length, seen)
      const current = v.sealed === null ? null : sealed(v.sealed)
      requireLake(next === null || sameSeal(current, prior))
      prior = current
      for (const p of page.parts) {
        bytes += Number(p.bytes)
        requireLake(bytes <= Number(a.maxBytes))
        parts.push(p)
      }
      next = page.nextCursor
    } while (next !== null)
    const manifest = await lakeManifestDigest(a.schema, parts)
    requireLake(!prior || prior.digest === manifest)

    // Never permit a failed or overlapping write to seal a truncated output.
    let index = 0, rows = 0n, failed = false, busy = false
    const writePart = async (data: Uint8Array, value: bigint | number | string) => {
      requireLake(!failed && !busy)
      busy = true
      try {
        requireLake(data instanceof Uint8Array && data.byteLength > 0 && data.byteLength <= maxBytes && index < maxParts)
        if (typeof value === "number") number(value, 0, Number.MAX_SAFE_INTEGER)
        requireLake(typeof value === "bigint" || typeof value === "number" || typeof value === "string")
        const n = count(String(value))
        requireLake(BigInt(n) > 0n && BigInt(n) <= BigInt(data.byteLength) * 8n && rows + BigInt(n) <= maxRows)
        const body = new Uint8Array(data)
        const part = { ordinal: index, rows: n, bytes: String(body.byteLength), digest: await sha(body) }
        if (index < parts.length) requireLake(matches(part, parts[index]!))
        else {
          requireLake(!prior && bytes + body.byteLength <= Number(a.maxBytes))
          const ack = await this.#request("/output/parts/" + index, { upload: part, body })
          requireLake(matches(part, partAt(ack, index)))
          parts.push(part)
          bytes += body.byteLength
        }
        index++
        rows += BigInt(n)
      } catch (err) { failed = true; throw err }
      finally { busy = false }
    }
    const seal = async (): Promise<LakeSealed> => {
      requireLake(!failed && !busy && index === parts.length)
      if (prior) return { ...prior }
      busy = true
      try {
        const manifestDigest = await lakeManifestDigest(a.schema, parts)
        const key = "lake-seal-" + await sha(utf8(`${this.#dispatch}\n${a.assignmentId}\n${manifestDigest}`))
        const body = utf8(JSON.stringify({ partCount: index, rows: String(rows), schema: a.schema, manifestDigest }))
        const receipt = sealed(await this.#request("/output/seal", { key, body }))
        requireLake(receipt.digest === manifestDigest)
        prior = receipt
        return { ...receipt }
      } catch (err) { failed = true; throw err }
      finally { busy = false }
    }
    return { writePart, seal }
  }
}

/** A single durable step. Its journal contains the sealed receipt or a safe,
 * bounded failure. Reproduce the same output in ordinal order on every retry. */
export function transformLake(
  ctx: Pick<WorkflowContext<unknown>, "run" | "step" | "input">, name: string, options: Omit<LakeClientOptions, "signal">,
  fn: (client: LakeClient, writer: LakeWriter, step: StepRunContext) => void | Promise<void>, opts?: StepRunOptions,
): Promise<LakeSealed> {
  return ctx.step.run(name, async sc => {
    try {
      const input = parseLakeInput(ctx.input)
      requireLake(await lakeMatchesRun(input, ctx.run.id))
      const client = new LakeClient(input, { ...options, signal: sc.signal })
      const writer = await client.resumeOutput()
      await fn(client, writer, sc)
      return await writer.seal()
    } catch (err) {
      const message = "Lake transform failed"
      if (err instanceof InvalidLakeData || err instanceof NonRetriableError) throw new NonRetriableError(message)
      if (err instanceof LakeApiError) {
        if (err.status >= 300 && err.status < 500 && err.status !== 408 && err.status !== 429 && !(err.status === 409 && err.retryAfterSeconds))
          throw new NonRetriableError(message)
        if (err.retryAfterSeconds) throw new RetryAfterError(message, err.retryAfterSeconds * 1000)
      }
      throw new Error(message)
    }
  }, opts)
}
