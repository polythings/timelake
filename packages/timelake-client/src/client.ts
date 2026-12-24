/**
 * @timelake/client: read Timelake tables over HTTPS from the browser, Node, or serverless
 * functions. A WebAssembly build of Timelake's reader parses Iceberg metadata, prunes files and
 * row groups, and decodes Parquet; this package fetches only the byte ranges it asks for.
 *
 * ```ts
 * import { z } from "zod"
 * import { Lake } from "@timelake/client"
 *
 * const Reading = z.object({ time: z.coerce.date(), tags_id: z.number().int(), velocity: z.number().nullable() })
 * const lake = new Lake("https://<store>.public.blob.vercel-storage.com/demo")
 * const readings = lake.table("tsbs.readings", Reading)
 * await readings.latest({ series: [1, 2, 3] })                  // newest row per truck
 * await readings.range({ series: 7, from: "2026-01-03T12:00:00Z", to: "2026-01-03T13:00:00Z" })
 * await readings.bucket({ series: 7, every: "1h", agg: { velocity: ["avg", "max"] } })
 * ```
 */

import { z } from "zod"

import { ensureWasm } from "./init.ts"
import { durationMicros, parseTableName, tablesIndex, timeMicros, trimTrailingSlashes } from "./util.ts"
import type { DurationInput, TimeInput } from "./util.ts"
import {
  ParquetFile,
  Query,
  Table as WasmTable,
  footerPrefetchBytes,
  headUri,
  heapPeakBytes,
  hintUri,
  memoryBytes,
  metadataUri,
  tableLocation,
  version as wasmVersion,
} from "./wasm/timelake_wasm.js"

export { initWasm } from "./init.ts"
export type { DurationInput, TimeInput } from "./util.ts"
export { memoryStore, r2Store, TableWriter } from "./writer.ts"
export type {
  AppendReport,
  AppendRowsOptions,
  MaintainOptions,
  MaintainReport,
  R2BucketLike,
  Store,
  StoredObject,
  Upload,
} from "./writer.ts"

/** Bytes of memory the WebAssembly module has grown to: the peak of what reads and writes used so far. */
export function wasmMemoryBytes(): number {
  ensureWasm()
  return memoryBytes()
}

/** The most heap bytes the WebAssembly module had in use at once so far (below {@link wasmMemoryBytes} by what the allocator keeps). */
export function wasmHeapPeakBytes(): number {
  ensureWasm()
  return heapPeakBytes()
}

/** Version of the embedded WASM reader. */
export function readerVersion(): string {
  ensureWasm()
  return wasmVersion()
}

// --- types -----------------------------------------------------------------------------------------

export type Row = Record<string, unknown>
export type Scalar = string | number
/** Series filter: one value or a list for the (first) series key, or `{ column: value(s) }`. */
export type SeriesFilter = Scalar | Scalar[] | Record<string, Scalar | Scalar[]>
export type AggOp = "count" | "sum" | "avg" | "min" | "max" | "first" | "last"
export type AggMap = { readonly [column: string]: readonly AggOp[] }

/** Output column names of an aggregation map: `velocity_avg`, …; `"*": ["count"]` is `count`. */
export type AggKeys<A extends AggMap> = {
  [C in keyof A & string]: C extends "*" ? "count" : `${C}_${A[C][number]}`
}[keyof A & string]

export type BucketRow<A extends AggMap, By extends string = never> = { bucket: Date } & {
  [K in AggKeys<A>]: number | null
} & {
  [K in By]: Scalar | null
}

/** The part of `fetch` the client uses. */
export type Fetch = (url: string, init?: RequestInit) => Promise<Response>

export interface LakeOptions {
  /** fetch implementation (defaults to the global fetch). */
  fetch?: Fetch
  /** Maximum concurrent HTTP requests per query. Default 16. */
  concurrency?: number
  /**
   * How long a loaded table version is reused before checking for a newer one, in ms. Default: each table's
   * `version-check-interval` setting (1 s unless the table sets it).
   */
  cacheMs?: number
  /** Rewrite object URLs before fetching (e.g. when a warehouse was copied to a new host). */
  rewriteUrl?: (url: string) => string
}

export interface SnapshotInfo {
  id: string
  timestampMs: number
  operation: string
  summary: Record<string, string>
}

export interface TableInfo {
  name: string
  location: string
  formatVersion: number
  schema: { id: number; name: string; type: string; required: boolean }[]
  timeColumn: string | null
  seriesKey: string[]
  chunk: string | null
  dedup: boolean
  /** The insertion-time column, if the table has one. */
  ingestTimeColumn: string | null
  /** Partitions older than this are dropped (`90d`); `null` keeps them forever. */
  retention: string | null
  properties: Record<string, string>
  currentSnapshot: SnapshotInfo | null
  lastValueIndex: string | null
  snapshotCount: number
  /** Newest first, at most 50. */
  snapshots: SnapshotInfo[]
  lastUpdatedMs: number
  /** The table's `version-check-interval` in ms: how long a loaded version is reused unless `cacheMs` is given. */
  versionCheckIntervalMs: number
  /** Committed version (`vN.metadata.json`). */
  version: number
  /** Number of manifests in the current snapshot; `null` when the table was read from its head. */
  manifests: number | null
  /** Live data files; `partition` is the time partition (hours, days or months since the epoch). */
  files: { path: string; size: number; records: number; partition: number | null }[]
}

export interface RangeOptions {
  series?: SeriesFilter
  from?: TimeInput
  to?: TimeInput
  columns?: string[]
  limit?: number
  order?: "asc" | "desc"
}

export interface BucketOptions<A extends AggMap, By extends string> {
  series?: SeriesFilter
  from?: TimeInput
  to?: TimeInput
  every: DurationInput
  /** A bucket boundary; buckets are aligned to it (default: the Unix epoch). */
  origin?: TimeInput
  agg: A
  /** Also group by these columns (e.g. the series key) instead of merging series. */
  by?: readonly By[]
}

/** Request statistics of the last query on a table handle. */
export interface QueryStats {
  requests: number
  bytes: number
  files: number
  ms: number
}

// --- helpers ---------------------------------------------------------------------------------------

const DEFAULT_CONCURRENCY = 16

const optionalMicros = (t: TimeInput | undefined) => (t === undefined ? undefined : timeMicros(t))

const emptyStats = (): QueryStats => ({ requests: 0, bytes: 0, files: 0, ms: 0 })

/** Runs at most `max` tasks at once, the rest in FIFO order. */
class Limiter {
  private active = 0
  private queue: (() => void)[] = []
  constructor(private max: number) {}
  async run<T>(f: () => Promise<T>): Promise<T> {
    if (this.active >= this.max) await new Promise<void>((r) => this.queue.push(r))
    this.active++
    try {
      return await f()
    } finally {
      this.active--
      this.queue.shift()?.()
    }
  }
}

/**
 * What a response's headers tell about an object, to see whether it is still the same one: the `ETag`, without
 * quotes, and the time and size, which a browser shows for other origins too.
 */
type Stamp = { etag?: string; modified?: string }

function stampOf(r: Response): Stamp {
  const etag = r.headers.get("etag")?.replace(/^W\//, "").replaceAll('"', "")
  const time = r.headers.get("last-modified")
  const size = r.headers.get("content-length")
  return { etag, modified: time && size ? `${time}, ${size} bytes` : undefined }
}

/** Whether two stamps are surely of the same object. */
function sameStamp(a: Stamp, b: Stamp): boolean {
  if (a.etag && b.etag) return a.etag === b.etag
  return a.modified !== undefined && a.modified === b.modified
}

/**
 * The requests of one call, loading the table included: at most `concurrency` in flight, counted
 * for `lastStats`. The limit applies to single requests only: a task waiting for its own requests
 * must never hold a slot they need.
 */
class Requests {
  readonly stats = emptyStats()
  private limiter: Limiter

  constructor(private lake: Lake) {
    this.limiter = new Limiter(lake.options.concurrency)
  }

  /** The response to a GET of `url`, or `undefined` if it is absent (HTTP 403 or 404). Read its body with {@link read}. */
  open(url: string): Promise<Response | undefined> {
    return this.limiter.run(() => {
      this.stats.requests++
      return this.lake.get(url, undefined, true)
    })
  }

  /** The {@link Stamp} of `url` (a HEAD request), or `undefined` if it is absent (HTTP 403 or 404). */
  look(url: string): Promise<Stamp | undefined> {
    return this.limiter.run(async () => {
      this.stats.requests++
      const r = await this.lake.get(url, { method: "HEAD" }, true)
      return r && stampOf(r)
    })
  }

  /** Whether `url` exists (a HEAD request; HTTP 403 and 404 mean it doesn't). */
  async exists(url: string): Promise<boolean> {
    return (await this.look(url)) !== undefined
  }

  /** The body of a response from {@link open}. */
  async read(r: Response): Promise<Uint8Array> {
    const b = new Uint8Array(await r.arrayBuffer())
    this.stats.bytes += b.length
    return b
  }

  /** The whole object, or bytes `[start, end)` of it. */
  bytes(url: string, range?: [number, number]): Promise<Uint8Array> {
    return this.limiter.run(async () => {
      const init = range ? { headers: { Range: `bytes=${range[0]}-${range[1] - 1}` } } : undefined
      this.stats.requests++
      const r = await this.lake.get(url, init)
      let b = new Uint8Array(await r.arrayBuffer())
      this.stats.bytes += b.length
      // Servers that ignore Range answer 200 with the whole object.
      if (range && r.status === 200 && b.length > range[1] - range[0]) b = b.slice(range[0], range[1])
      return b
    })
  }
}

/** Runs a query over one Parquet file held in memory (the last-value index). */
function queryWholeFile(bytes: Uint8Array, spec: object): unknown[] {
  const query = new Query(spec)
  try {
    const file = new ParquetFile(bytes.length, bytes)
    try {
      file.plan(spec)
      file.addRange(0, bytes)
      query.push(file)
    } finally {
      file.free()
    }
    return JSON.parse(query.finish()) as unknown[]
  } finally {
    query.free()
  }
}

const TableNames = z.array(z.string())

// --- Lake ------------------------------------------------------------------------------------------

/** A Timelake warehouse served over HTTP(S): Vercel Blob, S3/R2/GCS public URLs, a CDN, … */
export class Lake {
  readonly url: string
  readonly options: Required<Omit<LakeOptions, "rewriteUrl" | "cacheMs">> & Pick<LakeOptions, "rewriteUrl" | "cacheMs">

  constructor(url: string, options: LakeOptions = {}) {
    this.url = trimTrailingSlashes(url)
    this.options = {
      fetch: options.fetch ?? ((target, init) => globalThis.fetch(target, init)),
      concurrency: options.concurrency ?? DEFAULT_CONCURRENCY,
      cacheMs: options.cacheMs,
      rewriteUrl: options.rewriteUrl,
    }
  }

  /** Table names (`namespace.table`) from the warehouse's `timelake-tables.json`. */
  async tables(): Promise<string[]> {
    const url = tablesIndex(this.url)
    const parsed = TableNames.safeParse(await (await this.get(url)).json())
    if (!parsed.success) throw new Error(`${url}: not a list of table names (${parsed.error.message})`)
    return parsed.data
  }

  /**
   * A table handle. Pass a Zod schema to validate and type rows (use `z.coerce.date()` for time
   * columns; values arrive as ISO strings). Without one, rows are `Record<string, unknown>`.
   */
  table<S extends z.ZodType = z.ZodType<Row>>(name: string, schema?: S): TableHandle<z.output<S>> {
    return new TableHandle(this, name, schema)
  }

  /**
   * GETs `url` (after `rewriteUrl`). Throws on HTTP errors, except that a 403 or 404 returns
   * `undefined` when `optional` is set: public S3 and CloudFront buckets without `s3:ListBucket`
   * answer 403 for a missing key.
   * @internal
   */
  async get(url: string, init?: RequestInit): Promise<Response>
  async get(url: string, init: RequestInit | undefined, optional: true): Promise<Response | undefined>
  async get(url: string, init?: RequestInit, optional = false): Promise<Response | undefined> {
    const target = this.options.rewriteUrl?.(url) ?? url
    const r = await this.options.fetch(target, init)
    if (optional && (r.status === 404 || r.status === 403)) {
      void r.body?.cancel()
      return undefined
    }
    if (!r.ok) throw new Error(`GET ${target}: HTTP ${r.status}`)
    return r
  }
}

type Loaded = {
  wasm: WasmTable
  info: Omit<TableInfo, "files" | "name" | "version" | "manifests">
  files: TableInfo["files"]
  version: number
  manifests: number | null
  /** Of the version's metadata file; `undefined` if the version came from a head that doesn't name its `ETag`. */
  stamp: Stamp | undefined
  /** What became of the version, asked when it was loaded or reused. */
  check: Promise<Check>
}

/**
 * Whether a version is the newest, or newer ones exist. `gone`: its metadata file isn't there, or is another
 * version's. Maintenance deletes the oldest metadata files, and a table dropped and created again starts at
 * version 1, so newer versions may exist, or a table that has fewer.
 */
type Check = "newest" | "behind" | "gone"

/** What a version's metadata file alone gives. */
type Metadata = Pick<Loaded, "version" | "wasm" | "stamp">

/** One table of a {@link Lake}; rows are typed `T` (validated when a Zod schema was given). */
export class TableHandle<T = Row> {
  private loaded: Promise<Loaded> | null = null
  private loadedAt = 0
  /** The loaded version's `version-check-interval`; `undefined` while it loads. */
  private checkIntervalMs: number | undefined
  #location: string | undefined
  /** Statistics of the last query, the requests that loaded the table version included. */
  lastStats: QueryStats = emptyStats()

  constructor(
    readonly lake: Lake,
    readonly name: string,
    private schema?: z.ZodType,
  ) {
    // Checked now, before the WebAssembly module may be loaded, so a bad name fails here.
    parseTableName(name)
  }

  /** The table's root URI, as the module builds it. */
  private get location(): string {
    ensureWasm()
    this.#location ??= tableLocation(this.lake.url, this.name)
    return this.#location
  }

  private metadataUrl(version: number): string {
    return metadataUri(this.location, version)
  }

  /**
   * Loads (or reuses) the current table version. A version loaded earlier is reused within
   * `cacheMs`, or the table's `version-check-interval` without it, and after that while no newer
   * one exists (checked as the next query runs). A version still loading is reused.
   */
  private load(requests: Requests): Promise<Loaded> {
    const reuseMs = this.lake.options.cacheMs ?? this.checkIntervalMs ?? Infinity
    if (this.loaded && Date.now() - this.loadedAt < reuseMs) return this.loaded
    const previous = this.loaded
    return this.keep(previous ? previous.then((l) => this.checked(l, requests)) : this.fetchVersion(requests))
  }

  /** `l`, compared with what is stored now ({@link Check}). */
  private checked(l: Omit<Loaded, "check">, requests: Requests): Loaded {
    const loaded: Loaded = { ...l, check: Promise.resolve("newest") }
    loaded.check = this.compare(loaded, requests)
    return loaded
  }

  private async compare(l: Loaded, requests: Requests): Promise<Check> {
    const [next, there] = await Promise.all([
      requests.exists(this.metadataUrl(l.version + 1)),
      this.isThere(l, requests),
    ])
    if (!there) return "gone"
    return next ? "behind" : "newest"
  }

  /**
   * Whether the metadata file of `l` is still there. A table created again may have one of the same number, so the
   * file's headers are compared, and where they don't tell, its content.
   */
  private async isThere(l: Loaded, requests: Requests): Promise<boolean> {
    const url = this.metadataUrl(l.version)
    const seen = l.stamp && (await requests.look(url))
    if (l.stamp && !seen) return false
    if (l.stamp && seen && sameStamp(l.stamp, seen)) return true
    const file = await requests.open(url)
    if (!file || !l.wasm.isVersion(new TextDecoder().decode(await requests.read(file)))) return false
    l.stamp = seen ?? stampOf(file)
    return true
  }

  /** Loads the newest version instead of `l`, which `check` says is not. */
  private reload(l: Loaded, check: Check, requests: Requests): Promise<Loaded> {
    return this.keep(check === "gone" ? this.startAgain(requests) : this.newestAfter(l, requests))
  }

  /** Makes `loaded` the version later calls reuse. */
  private keep(loaded: Promise<Loaded>): Promise<Loaded> {
    this.loadedAt = Date.now()
    this.checkIntervalMs = undefined
    loaded.then(
      (l) => {
        if (this.loaded === loaded) this.checkIntervalMs = l.info.versionCheckIntervalMs
      },
      () => {
        if (this.loaded === loaded) this.loaded = null
      },
    )
    this.loaded = loaded
    return loaded
  }

  /**
   * Loads the current version: from the table's head object (`metadata/timelake-head`: metadata,
   * files, and when they fit the last-value index and file footers) when it has one, checked for
   * a newer version while the first query runs; otherwise through the version hint, metadata,
   * manifest list and manifests.
   */
  private async fetchVersion(requests: Requests): Promise<Loaded> {
    const { head, hinted } = await this.pointers(requests)
    if (head && !(hinted !== undefined && hinted > head.version)) return this.checked(head, requests)
    return this.newestFrom([hinted, head?.version, 1], requests)
  }

  /**
   * Loads the current version when the one this handle had is gone: expired by maintenance while the handle was many
   * versions behind, or the table was dropped, and maybe created again.
   */
  private async startAgain(requests: Requests): Promise<Loaded> {
    const { head, hinted } = await this.pointers(requests)
    if (head) {
      const loaded = this.checked(head, requests)
      const check = await loaded.check
      if (check === "newest") return loaded
      if (check === "behind") return this.newestAfter(loaded, requests)
    }
    return this.newestFrom([hinted, head?.version, 1], requests)
  }

  /**
   * The version the head describes, if it can be read here, and the one the version hint names. Both are written after
   * each commit, so they may lag, and those of a dropped table may land after it was created again.
   */
  private async pointers(requests: Requests): Promise<{ head?: Omit<Loaded, "check">; hinted?: number }> {
    ensureWasm()
    const [head, hintResponse] = await Promise.all([
      requests.open(headUri(this.location)),
      requests.open(hintUri(this.location)),
    ])
    if (!head && !hintResponse) {
      throw new Error(`${this.name}: table not found (no head or version hint; HTTP 403 or 404 for both)`)
    }
    const hint = hintResponse ? new TextDecoder().decode(await requests.read(hintResponse)).trim() : undefined
    const hinted = hint === undefined ? undefined : Number(hint)
    if (hinted !== undefined && !(Number.isSafeInteger(hinted) && hinted >= 0)) {
      void head?.body?.cancel()
      throw new Error(`${this.name}: bad version hint ${JSON.stringify(hint)}`)
    }
    return { head: head && this.fromHead(await requests.read(head)), hinted }
  }

  /** The newest version from the first of `versions` that exists. */
  private async newestFrom(versions: (number | undefined)[], requests: Requests): Promise<Loaded> {
    const from = [...new Set(versions)].filter((v) => v !== undefined)
    for (const version of from) {
      const loaded = await this.fromMetadata(version, requests)
      if (loaded) return loaded
    }
    throw new Error(`${this.name}: table not found (no metadata of version ${from.join(", ")})`)
  }

  /** The newest version of the table `l` is a version of, where a next version exists. */
  private async newestAfter(l: Loaded, requests: Requests): Promise<Loaded> {
    const newer = await this.fromMetadata(l.version + 1, requests, l)
    if (newer) return newer
    // The next version is another table's: this table was dropped and created again, or a writer that didn't know of the
    // drop of an earlier one has just committed, and takes its version back. The content of this version's file tells.
    l.stamp = undefined
    if (await this.isThere(l, requests)) return { ...l, check: Promise.resolve("newest") }
    return this.startAgain(requests)
  }

  /**
   * Version `version`, or the newest after it, through the metadata, manifest list and manifests;
   * `undefined` if it doesn't exist or isn't of `of`'s table. Looks for the next version while fetching this one.
   */
  private async fromMetadata(version: number, requests: Requests, of?: Loaded): Promise<Loaded | undefined> {
    const [first, next] = await Promise.all([
      this.metadata(version, requests),
      requests.exists(this.metadataUrl(version + 1)),
    ])
    if (!first) return undefined
    if (of && first.wasm.uuid !== of.wasm.uuid) {
      first.wasm.free()
      return undefined
    }
    const newest = next ? await this.newestVersion(first, requests) : first
    const { wasm } = newest
    let manifests: string[] = []
    try {
      if (wasm.manifestList) {
        manifests = wasm.addManifestList(await requests.bytes(wasm.manifestList))
        for (const bytes of await Promise.all(manifests.map((path) => requests.bytes(path)))) wasm.addManifest(bytes)
      }
    } catch (e) {
      wasm.free()
      throw e
    }
    return {
      ...newest,
      info: wasm.info() as Loaded["info"],
      files: wasm.files() as TableInfo["files"],
      manifests: manifests.length,
      check: Promise.resolve("newest"),
    }
  }

  /** Version `version` from its metadata file alone; `undefined` if there is none. */
  private async metadata(version: number, requests: Requests): Promise<Metadata | undefined> {
    const file = await requests.open(this.metadataUrl(version))
    if (!file) return undefined
    const wasm = new WasmTable(new TextDecoder().decode(await requests.read(file)))
    return { version, wasm, stamp: stampOf(file) }
  }

  /**
   * The newest version of `first`'s table, where a version after `first` exists. A version of another table may lie
   * above the newest one: a commit by a writer that didn't know the table had been dropped and created again.
   */
  private async newestVersion(first: Metadata, requests: Requests): Promise<Metadata> {
    let found = await this.lastVersion(first.version + 1, undefined, requests)
    while (found > first.version) {
      const newest = await this.metadata(found, requests)
      if (newest && newest.wasm.uuid === first.wasm.uuid) {
        first.wasm.free()
        return newest
      }
      newest?.wasm.free()
      found = await this.lastVersion(first.version, found, requests)
    }
    return first
  }

  /**
   * The last version from `known` (which exists) on, below `absent` if it is given. A handle loaded earlier may be many
   * commits behind. Versions are consecutive, so HEAD requests double their step from `known` until a version is
   * absent, then halve it: a handle n versions behind needs about 2 log2(n) requests.
   */
  private async lastVersion(known: number, absent: number | undefined, requests: Requests): Promise<number> {
    let found = known
    let end = absent
    let step = 1
    while (end === undefined) {
      if (await requests.exists(this.metadataUrl(found + step))) {
        found += step
        step *= 2
      } else end = found + step
    }
    while (end - found > 1) {
      const mid: number = found + Math.floor((end - found) / 2)
      if (await requests.exists(this.metadataUrl(mid))) found = mid
      else end = mid
    }
    return found
  }

  /** The version a head describes; `undefined` if it can't be read here. */
  private fromHead(bytes: Uint8Array): Omit<Loaded, "check"> | undefined {
    let wasm: WasmTable
    try {
      wasm = WasmTable.fromHead(bytes)
    } catch {
      return undefined // a format or layout this reader doesn't know
    }
    const version = wasm.version
    if (version === undefined) {
      wasm.free()
      return undefined
    }
    return {
      wasm,
      info: wasm.info() as Loaded["info"],
      files: wasm.files() as TableInfo["files"],
      version,
      manifests: null,
      stamp: wasm.metadataETag === undefined ? undefined : { etag: wasm.metadataETag },
    }
  }

  /** Drops the cached table version; the next call loads the latest commit. */
  refresh(): this {
    this.loaded = null
    return this
  }

  /** Contract, schema, snapshot and live files of the current version. */
  async info(): Promise<TableInfo> {
    const requests = new Requests(this.lake)
    let l = await this.load(requests)
    const check = await l.check
    if (check !== "newest") l = await this.reload(l, check, requests)
    return { name: this.name, ...l.info, version: l.version, manifests: l.manifests, files: l.files }
  }

  /**
   * Runs `query` on the loaded version while the check for a newer version is in flight. If the
   * version turns out outdated, its result is dropped and the query runs on the newest version.
   * The requests of both, and of loading the table, become `lastStats` when it succeeds.
   */
  private async run<R>(query: (l: Loaded, requests: Requests) => Promise<R>): Promise<R> {
    const t0 = performance.now()
    const requests = new Requests(this.lake)
    const l = await this.load(requests)
    const [result, check] = await Promise.allSettled([query(l, requests), l.check])
    if (check.status === "rejected") throw check.reason
    let value: R
    if (check.value === "newest") {
      if (result.status === "rejected") throw result.reason
      value = result.value
    } else {
      value = await query(await this.reload(l, check.value, requests), requests)
    }
    this.lastStats = { ...requests.stats, ms: performance.now() - t0 }
    return value
  }

  private seriesSpec(info: Loaded["info"], series?: SeriesFilter): Record<string, Scalar[]> {
    if (series === undefined) return {}
    if (typeof series === "object" && !Array.isArray(series)) {
      return Object.fromEntries(Object.entries(series).map(([k, v]) => [k, Array.isArray(v) ? v : [v]]))
    }
    const key = info.seriesKey[0]
    if (!key) throw new Error(`${this.name} has no series key; pass { column: value } instead`)
    return { [key]: Array.isArray(series) ? series : [series] }
  }

  /** Runs a query spec over the files that may match it. */
  private async scan(wasm: WasmTable, spec: object, requests: Requests): Promise<unknown[]> {
    const files = wasm.planFiles(spec) as TableInfo["files"]
    const prefetch = footerPrefetchBytes()
    const query = new Query(spec)
    // Every file opened so far, until it is pushed to the query; freed whatever fails.
    const opened: (ParquetFile | undefined)[] = []
    try {
      // Fetch files concurrently, decode in order (decoding is synchronous WASM work). Wait for
      // all fetches to settle before freeing anything, so none adds bytes to a freed file.
      const fetched = await Promise.allSettled(
        files.map(async ({ path, size }, i) => {
          let file = wasm.openFile(path, size)
          if (!file) {
            let tail = await requests.bytes(path, [Math.max(0, size - prefetch), size])
            const footer = ParquetFile.footerLength(tail)
            if (footer > tail.length) tail = await requests.bytes(path, [size - footer, size])
            file = new ParquetFile(size, tail)
          }
          opened[i] = file
          const ranges = file.plan(spec) as [number, number][]
          const chunks = await Promise.all(ranges.map((r) => requests.bytes(path, r)))
          ranges.forEach(([start], j) => file.addRange(start, chunks[j] as Uint8Array))
        }),
      )
      for (const f of fetched) if (f.status === "rejected") throw f.reason
      for (const [i, file] of opened.entries()) {
        if (!file) continue
        opened[i] = undefined
        try {
          query.push(file)
        } finally {
          file.free()
        }
      }
      requests.stats.files = files.length
      return JSON.parse(query.finish()) as unknown[]
    } finally {
      for (const file of opened) file?.free()
      query.free()
    }
  }

  private validate(rows: unknown[], columns?: string[]): T[] {
    if (!this.schema) return rows as T[]
    let schema = this.schema
    // A projection returns some columns only: validate against the matching part of the schema.
    const pick = (schema as unknown as { pick?: (m: Record<string, true>) => z.ZodType }).pick
    if (columns?.length && typeof pick === "function") {
      schema = pick.call(schema, Object.fromEntries(columns.map((c) => [c, true as const])))
    }
    return rows.map((r) => schema.parse(r) as T)
  }

  /**
   * The newest row of each series, from the table's last-value index (one small file). Tables
   * without the index (e.g. written by another Iceberg writer) are scanned instead.
   */
  async latest<C extends keyof T & string>(opts: { series?: SeriesFilter; columns: C[] }): Promise<Pick<T, C>[]>
  async latest(opts?: { series?: SeriesFilter; columns?: string[] }): Promise<T[]>
  async latest(opts: { series?: SeriesFilter; columns?: string[] } = {}): Promise<T[]> {
    const rows = await this.run(async ({ wasm, info }, requests) => {
      if (!info.timeColumn) throw new Error(`${this.name} has no time column, so no latest rows`)
      const spec = {
        timeColumn: info.timeColumn,
        series: this.seriesSpec(info, opts.series),
        columns: opts.columns ?? [],
      }
      const index = info.lastValueIndex
      if (!index) return this.scan(wasm, { ...spec, latestBy: info.seriesKey }, requests)
      requests.stats.files = 1
      // The index came with the head, or it is one small file.
      const inline = wasm.queryLastValues(spec)
      if (inline !== undefined) return JSON.parse(inline) as unknown[]
      return queryWholeFile(await requests.bytes(index), spec)
    })
    return this.validate(rows, opts.columns)
  }

  /** Rows of the selected series in `[from, to)`, ordered by time. */
  async range<C extends keyof T & string>(opts: RangeOptions & { columns: C[] }): Promise<Pick<T, C>[]>
  async range(opts?: RangeOptions): Promise<T[]>
  async range(opts: RangeOptions = {}): Promise<T[]> {
    const rows = await this.run(({ wasm, info }, requests) => {
      const spec = {
        timeColumn: info.timeColumn,
        series: this.seriesSpec(info, opts.series),
        from: optionalMicros(opts.from),
        to: optionalMicros(opts.to),
        columns: opts.columns ?? [],
        limit: opts.limit,
        descending: opts.order === "desc",
      }
      return this.scan(wasm, spec, requests)
    })
    return this.validate(rows, opts.columns)
  }

  /** Time-bucketed aggregates, e.g. `{ every: "1h", agg: { velocity: ["avg", "max"] } }`. */
  async bucket<A extends AggMap, By extends string = never>(opts: BucketOptions<A, By>): Promise<BucketRow<A, By>[]> {
    const aggs = Object.entries(opts.agg).flatMap(([column, ops]) => ops.map((op) => ({ column, op })))
    const rows = (await this.run(({ wasm, info }, requests) => {
      if (!info.timeColumn) throw new Error(`${this.name} has no time column`)
      const spec = {
        timeColumn: info.timeColumn,
        series: this.seriesSpec(info, opts.series),
        from: optionalMicros(opts.from),
        to: optionalMicros(opts.to),
        bucket: {
          every: durationMicros(opts.every),
          origin: optionalMicros(opts.origin),
          by: [...(opts.by ?? [])],
          aggs,
        },
      }
      return this.scan(wasm, spec, requests)
    })) as (Row & { bucket: string })[]
    return rows.map((r) => ({ ...r, bucket: new Date(r.bucket) })) as unknown as BucketRow<A, By>[]
  }

  /** TypeScript source of a Zod schema for this table's rows (paste it into your code). */
  async zodSource(exportName?: string): Promise<string> {
    return zodSource(await this.info(), exportName)
  }
}

// --- Zod helpers -------------------------------------------------------------------------------------

function zodType(icebergType: string): string {
  if (icebergType.startsWith("timestamp")) return "z.coerce.date()"
  switch (icebergType) {
    case "int":
    case "long":
      return "z.number().int()"
    case "float":
    case "double":
      return "z.number()"
    case "boolean":
      return "z.boolean()"
    default:
      return "z.string()"
  }
}

/** `word` without a trailing `s` unless it follows s, i or u: `Readings` → `Reading`; `Status`, `Address`, `Analysis` stay. */
function singular(word: string): string {
  return /[^siu]s$/i.test(word) ? word.slice(0, -1) : word
}

/**
 * Zod schema source for a table's rows (time columns coerce ISO strings to `Date`). The schema is
 * named after the table in PascalCase, without a trailing `s` unless it follows s, i or u
 * (`readings` → `Reading`, `status` → `Status`), unless `exportName` is given.
 */
export function zodSource(info: Pick<TableInfo, "name" | "schema">, exportName?: string): string {
  const table = info.name.split(".").at(-1) ?? info.name
  const name = exportName ?? singular(table.replace(/(^|[_-])(\w)/g, (_, __, c: string) => c.toUpperCase()))
  const fields = info.schema.map(
    (f) =>
      `  ${/^[A-Za-z_]\w*$/.test(f.name) ? f.name : JSON.stringify(f.name)}: ${zodType(f.type)}${f.required ? "" : ".nullable()"},`,
  )
  return `export const ${name} = z.object({\n${fields.join("\n")}\n})\nexport type ${name} = z.infer<typeof ${name}>\n`
}
