// What a request to a Worker that appends takes: WebAssembly's memory, which never shrinks, and operations on the
// bucket. Neither depends on the machine, so a run is compared with a checked-in baseline (footprint.json), and no
// baseline may be over what a Worker has.
//
//   cargo build -p timelake-cli                           # at the repo root: the CLI creates the tables
//   bun run --cwd packages/timelake-client footprint      # compares; with --update, it writes the baseline
//
// Each request runs in a process of its own, as in a new isolate, but for the case that says otherwise. The bucket is a
// folder.
import { spawnSync } from "node:child_process"
import {
  closeSync,
  mkdirSync,
  mkdtempSync,
  openSync,
  readFileSync,
  readSync,
  rmSync,
  statSync,
  writeFileSync,
} from "node:fs"
import { tmpdir } from "node:os"
import path from "node:path"

import { TableWriter, r2Store, wasmMemoryBytes, type R2BucketLike } from "../src/index"

/** Appends to a new table of doubles, by 100 devices, all in one day. */
interface Case {
  /** Rows of an append. */
  rows: number
  floats: number
  /** How many different values a column has; without it all are different, which takes the most memory. */
  values?: number
  appends: number
  /** Appends don't merge; one `maintain()` does at the end. */
  later?: boolean
  /** All requests run in one process, as in an isolate that stays. */
  together?: boolean
}

/**
 * Eight files of appends are merged into one, and eight of those again: at the 8th append, and at the 65th.
 */
export const CASES: Record<string, Case> = {
  "100 rows of 3 floats": { rows: 100, floats: 3, appends: 66 },
  "1,000 rows of 50 floats": { rows: 1_000, floats: 50, appends: 66 },
  "1,000 rows of 50 floats, one isolate": { rows: 1_000, floats: 50, appends: 66, together: true },
  "10,000 rows of 100 floats": { rows: 10_000, floats: 100, appends: 9 },
  "20,000 rows of 7 floats with 1,000 values": { rows: 20_000, floats: 7, values: 1_000, appends: 9 },
  "48,000 rows of 7 floats, merged later": { rows: 48_000, floats: 7, appends: 24, later: true },
}

/** What a request took: MiB of WebAssembly's memory, and operations on the bucket, which Cloudflare limits, too. */
export interface Footprint {
  memory: number
  reads: number
  writes: number
}

/** The most that a request of a case took: one that only appends, and one that merges files. */
export type Footprints = Record<"append" | "merge", Footprint>

/**
 * What a request may take, whatever the baseline says. A Worker has 128 MB for WebAssembly and JavaScript together, and
 * 1,000 operations on R2 on the Free plan (10,000 by default on the paid one).
 * https://developers.cloudflare.com/workers/platform/limits/
 */
const LIMIT = { memory: 100, operations: 1_000 }

/**
 * How far WebAssembly's memory may be from the baseline: 1 MiB, or 5%. It grows in steps, and the order in which a
 * large merge's reads and uploads end isn't the same in each run. The operations are.
 */
const slack = (memory: number) => Math.max(1, memory * 0.05)

const BASELINE = path.join(import.meta.dir, "footprint.json")
const CLI = process.env.TIMELAKE_CLI ?? path.resolve(import.meta.dir, "../../../target/debug/timelake")
const WAREHOUSE = "http://bucket.invalid/lake"
const TABLE = "iot.readings"

/** What `f` returns, or null if it throws. */
function attempt<T>(f: () => T): T | null {
  try {
    return f()
  } catch {
    return null
  }
}

/** An R2 bucket in a folder that counts its operations. */
class FolderBucket implements R2BucketLike {
  reads = 0
  writes = 0

  constructor(readonly root: string) {}

  async get(key: string, options?: { range?: { offset: number; length: number } }) {
    this.reads++
    const bytes = attempt(() => this.#read(key, options?.range))
    return bytes && { arrayBuffer: async () => bytes.buffer }
  }

  async head(key: string) {
    this.reads++
    return attempt(() => statSync(this.#file(key)))
  }

  async put(key: string, value: Uint8Array, options?: { onlyIf?: Headers }) {
    this.writes++
    return attempt(() => this.#write(key, value, options?.onlyIf ? "wx" : "w"))
  }

  async list({ prefix }: { prefix: string }) {
    this.reads++
    const keys = [...new Bun.Glob("**").scanSync({ cwd: this.root })].filter((k) => k.startsWith(prefix)).sort()
    return { objects: keys.map((key) => ({ key, size: statSync(this.#file(key)).size })), truncated: false }
  }

  async delete(keys: string[]) {
    this.writes++
    for (const key of keys) rmSync(this.#file(key), { force: true })
  }

  async createMultipartUpload(key: string) {
    this.writes++
    const parts: Uint8Array[] = []
    return {
      uploadPart: async (partNumber: number, value: Uint8Array) => {
        this.writes++
        parts[partNumber - 1] = value.slice()
        return { partNumber, etag: "" }
      },
      complete: async () => {
        this.writes++
        return this.#write(key, Buffer.concat(parts), "w")
      },
      abort: async () => {
        this.writes++
      },
    }
  }

  #file(key: string): string {
    return path.join(this.root, key)
  }

  #read(key: string, range?: { offset: number; length: number }): Uint8Array<ArrayBuffer> {
    if (!range) return new Uint8Array(readFileSync(this.#file(key)))
    const file = openSync(this.#file(key), "r")
    const bytes = new Uint8Array(range.length)
    const got = readSync(file, bytes, 0, range.length, range.offset)
    closeSync(file)
    return bytes.slice(0, got)
  }

  #write(key: string, value: Uint8Array, flag: string): object {
    mkdirSync(path.dirname(this.#file(key)), { recursive: true })
    writeFileSync(this.#file(key), value, { flag })
    return {}
  }
}

/** The rows of a case's append: the same ones in each run. */
function rowsOf({ rows, floats, values }: Case, append: number): Record<string, unknown>[] {
  const start = Date.UTC(2026, 0, 1) + append * 600_000
  let seed = append * 7919 + 1
  const random = () => (seed = (seed * 48_271) % 2_147_483_647) / 2_147_483_647
  return Array.from({ length: rows }, (_, i) => {
    const row: Record<string, unknown> = { time: start + Math.floor(i / 100) * 1000, device: i % 100 }
    for (let c = 0; c < floats; c++) row[`f${c}`] = values ? Math.floor(random() * values) / 10 : random()
    return row
  })
}

/** One request, in this process: an append, or after the last one `maintain()`. */
async function request(root: string, c: Case, n: number): Promise<Footprint & { merged: boolean }> {
  const bucket = new FolderBucket(root)
  const writer = new TableWriter(r2Store(bucket), WAREHOUSE, TABLE)
  let files: number | undefined
  if (n < c.appends) {
    const report = await writer.append(rowsOf(c, n), c.later ? { maintain: false } : {})
    if (report.maintenanceError) throw new Error(report.maintenanceError)
    files = report.maintenance?.filesRewritten
  } else files = (await writer.maintain()).filesRewritten
  const memory = Math.round((wasmMemoryBytes() / 2 ** 20) * 10) / 10
  return { memory, reads: bucket.reads, writes: bucket.writes, merged: Boolean(files) }
}

/** The requests `from` to `to` of a case, in a new process. */
async function requests(root: string, name: string, from: number, to: number) {
  const child = Bun.spawn([process.execPath, import.meta.path, "requests", root, name, String(from), String(to)], {
    stderr: "pipe",
  })
  const [out, err] = await Promise.all([new Response(child.stdout).text(), new Response(child.stderr).text()])
  if (await child.exited) throw new Error(`${name}, request ${from + 1}: ${err}`)
  return out
    .trim()
    .split("\n")
    .map((line) => JSON.parse(line) as Footprint & { merged: boolean })
}

/** Runs a case on a new table. */
async function measure(name: string, c: Case): Promise<Footprints> {
  const root = mkdtempSync(path.join(tmpdir(), "timelake-footprint-"))
  try {
    const floats = Array.from({ length: c.floats }, (_, i) => `f${i}:double`)
    const args = ["create", TABLE, "--schema", ["time:timestamptz", "device:int", ...floats].join(",")]
    const columns = ["--time-column", "time", "--series-key", "device"]
    const options = ["-w", WAREHOUSE, "-o", `timelake_local_root=${root}`]
    const created = spawnSync(CLI, [...options, ...args, ...columns], { encoding: "utf8" })
    if (created.status !== 0) throw new Error(`${CLI}: ${created.stderr || created.error}`)
    const most = { append: { memory: 0, reads: 0, writes: 0 }, merge: { memory: 0, reads: 0, writes: 0 } }
    const last = c.appends - (c.later ? 0 : 1)
    const step = c.together ? last + 1 : 1
    for (let n = 0; n <= last; n += step) {
      for (const { merged, ...f } of await requests(root, name, n, n + step - 1)) {
        const m = most[merged ? "merge" : "append"]
        for (const k of ["memory", "reads", "writes"] as const) m[k] = Math.max(m[k], f[k])
      }
    }
    return most
  } finally {
    rmSync(root, { recursive: true, force: true })
  }
}

/** What is over a Worker's limits, one line each. */
export function overLimit(got: Record<string, Footprints>): string[] {
  return Object.entries(got).flatMap(([name, most]) =>
    Object.entries(most).flatMap(([kind, f]) => [
      ...(f.memory > LIMIT.memory ? [`${name}, ${kind}: ${f.memory} MiB of memory, at most ${LIMIT.memory}`] : []),
      ...(f.reads + f.writes > LIMIT.operations
        ? [`${name}, ${kind}: ${f.reads + f.writes} operations, at most ${LIMIT.operations}`]
        : []),
    ]),
  )
}

/** What differs from the baseline, in either direction, one line each: an improvement is a new baseline. */
export function differences(baseline: Record<string, Footprints>, got: Record<string, Footprints>): string[] {
  const names = new Set([...Object.keys(baseline), ...Object.keys(got)])
  return [...names].flatMap((name) => {
    const [old, now] = [baseline[name], got[name]]
    if (!old || !now) return [`${name}: ${old ? "not measured" : "not in the baseline"}`]
    return (["append", "merge"] as const).flatMap((kind) =>
      (["memory", "reads", "writes"] as const)
        .filter((k) => Math.abs(now[kind][k] - old[kind][k]) > (k === "memory" ? slack(old[kind].memory) : 0))
        .map((k) => `${name}, ${kind}: ${k} ${old[kind][k]} → ${now[kind][k]}`),
    )
  })
}

async function main(update: boolean): Promise<void> {
  const measured = await Promise.all(Object.entries(CASES).map(async ([name, c]) => [name, await measure(name, c)]))
  const got = Object.fromEntries(measured) as Record<string, Footprints>
  for (const [name, most] of Object.entries(got)) {
    for (const [kind, f] of Object.entries(most)) {
      console.log(`${name.padEnd(42)} ${kind.padEnd(6)} ${f.memory.toFixed(1).padStart(6)} MiB`, f.reads, f.writes)
    }
  }
  const over = overLimit(got)
  if (over.length) throw new Error(`more than a Worker has:\n  ${over.join("\n  ")}`)
  if (update) {
    writeFileSync(BASELINE, `${JSON.stringify(got, null, 2)}\n`)
    return
  }
  const changed = differences(JSON.parse(readFileSync(BASELINE, "utf8")) as Record<string, Footprints>, got)
  if (changed.length)
    throw new Error(`differs from footprint.json (--update if that is meant):\n  ${changed.join("\n  ")}`)
}

if (import.meta.main) {
  const [mode, root = "", name = "", from, to] = process.argv.slice(2)
  if (mode === "requests") {
    const c = CASES[name]
    if (!c) throw new Error(`no case ${name}`)
    for (let n = Number(from); n <= Number(to); n++) console.log(JSON.stringify(await request(root, c, n)))
  } else await main(mode === "--update")
}
