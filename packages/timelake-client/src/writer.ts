/**
 * Writing Timelake tables from JavaScript: Cloudflare Workers, Node, Deno, Bun, or a browser. The
 * WebAssembly module prepares rows, writes Parquet, and commits exactly as the Rust engine does;
 * this module gives it a store to read and write objects in.
 *
 * ```ts
 * import { TableWriter, r2Store } from "@timelake/client"
 *
 * // In a Worker with an R2 binding LAKE on the bucket that holds s3://my-bucket/lake:
 * const writer = new TableWriter(r2Store(env.LAKE), "s3://my-bucket/lake", "iot.readings")
 * await writer.append([{ time: new Date(), device: 7, temp: 21.5 }])
 * ```
 */

import { ensureWasm } from "./init.ts"
import { trimTrailingSlashes } from "./util.ts"
import { Writer as WasmWriter, tableLocation } from "./wasm/timelake_wasm.js"

/** An object in a store, as {@link Store.list} returns it. */
export interface StoredObject {
  key: string
  size: number
}

/** A multipart upload: parts in order (each but the last at least 5 MiB on S3 and R2), then complete. */
export interface Upload {
  putPart(part: Uint8Array): Promise<void>
  complete(): Promise<void>
  abort(): Promise<void>
}

/**
 * Where a writer keeps a warehouse's objects, by key (the path after the bucket). `putIfAbsent`
 * must be atomic: two writers putting the same new key must not both succeed. Commits rely on it.
 */
export interface Store {
  get(key: string): Promise<Uint8Array | null>
  getRange(key: string, start: number, length: number): Promise<Uint8Array>
  put(key: string, body: Uint8Array): Promise<void>
  /**
   * Writes only if no object has the key; false if one had. Don't send a request again that failed or timed out, but
   * throw: the store may have carried it out, and would refuse the second one because of what the first one wrote. If
   * others commit before the writer looks, it could then take its own commit for another's. The writer looks for the
   * object after an error, and tries again if there is none. `fetch` in Bun repeats a PUT by itself if the server
   * closes a connection that was used before; with `keepalive: false` it doesn't.
   */
  putIfAbsent(key: string, body: Uint8Array): Promise<boolean>
  /**
   * Every object whose key starts with `prefix`, in any order. The prefix can end within a name (`…/metadata/v`). In a
   * store that lists whole directories only, as an S3 directory bucket does, list the directory (up to the last `/`),
   * and leave out the other keys.
   */
  list(prefix: string): Promise<StoredObject[]>
  /**
   * Deletes objects; a missing one is no error. Don't send a request again that failed or timed out: the store may have
   * carried it out, and another writer may have put a new object at the key since. A later maintenance run deletes what
   * is left. If each object takes a request of its own, send them one after the other in the order given, and stop at
   * the first that fails: metadata files come oldest first, and those that stay have to lead up to the newest version.
   * If a call for data files fails, maintenance sends them again in halves, until it has the ones that can't go.
   */
  delete(keys: string[]): Promise<void>
  exists?(key: string): Promise<boolean>
  /** Multipart uploads, for files larger than a part; without it, files are written in one put. */
  upload?(key: string): Promise<Upload>
}

export interface AppendRowsOptions {
  /** Idempotency key: appending the same batch id twice commits once, as long as the table knows the id (`batch-id-retention`, 7 days). */
  batchId?: string
  /**
   * The ids of several batches that the rows are. They are committed together. If the table knows them all, the append
   * is a duplicate. If it knows some of them, nothing is written, and the error has those as `knownBatchIds`: append the
   * rows of the others.
   */
  batchIds?: string[]
  /** Extra snapshot summary properties. */
  properties?: Record<string, string>
  /** Run maintenance after the append (default: the table's `auto-maintain`, on unless turned off). */
  maintain?: boolean
  /** Bytes of files inline compaction may read after the append. Default 64 MiB, which keeps a Worker request well inside its CPU limit. */
  maxCompactBytes?: number
}

export interface MaintainOptions {
  /** Merge small files into sorted files of the target size (default true). */
  compact?: boolean
  /** Drop partitions past the table's retention (default true). */
  retention?: boolean
  /** Expire old snapshots and delete files only they used (default true). */
  expire?: boolean
  /** Stop compacting once this many bytes of files were read (at least one group is compacted); the next run continues. */
  maxBytes?: number
}

/** What maintenance did: the fields of the engine's report (and Python's), in camelCase. */
export interface MaintainReport {
  partitionsCompacted: number
  filesRewritten: number
  filesWritten: number
  rowsRewritten: number
  bytesRewritten: number
  duplicatesRemoved: number
  /** Compaction left files a later run merges: it stopped at `maxBytes`, or merged a large group in parts. */
  moreToCompact: boolean
  /** Files compaction left alone, because it can't match their columns with the table's for certain. */
  filesUnmatched: string[]
  partitionsDropped: number
  filesDropped: number
  /** Rows of the files that retention dropped, with those that a later row for the same series and time had replaced. */
  rowsDropped: number
  /** Always empty here: the engine finds out what Timelake 0.7.0 dropped, the WebAssembly writer doesn't. */
  partitionsTakenForDropped: string[]
  /** Always 0 here: the engine refreshes rollups, the WebAssembly writer doesn't. */
  rollupsRefreshed: number
  /** Always 0 here, as `rollupsRefreshed`. */
  rollupRows: number
  /** Always 0 here, as `rollupsRefreshed`. */
  rollupRowsBySeries: number
  /** Always 0 here, as `rollupsRefreshed`: rows computed for nothing, since another process finished first. */
  rowsLost: number
  /** Always false here, as `rollupsRefreshed`: whether a limit stopped the refresh before all rollups had all rows. */
  moreToRefresh: boolean
  /** Always empty here, as `rollupsRefreshed`: rollups whose creation hasn't ended, and how to go on. */
  rollupsUnfinished: { rollup: string; reason: string }[]
  /** Rows that retention dropped and that rollups don't have, counted for each rollup. */
  rollupRowsSkipped: number
  /** Always false here: the engine builds a last-value index for a table without one, the WebAssembly writer doesn't. */
  indexBuilt: boolean
  /** Always 0 here, as `indexBuilt`. */
  indexBytesRead: number
  snapshotsExpired: number
  objectsDeleted: number
  /** Files of the expired snapshots kept for running queries (`expired-file-retention`): a later run deletes them. */
  objectsWaiting: number
  /**
   * Files due for deletion that the newest version still uses, so they stayed: listed by an expiry that was cut short or
   * gave up before it published, or by a writer with an outdated version.
   */
  objectsKept: number
  /** Files no snapshot uses any more in another store than the table, where another engine added them from: left alone. */
  objectsOutside: number
  /**
   * Files with batch ids that another program had deleted, now replaced by empty ones: the batches that were in them
   * count as new. Only a run by itself looks for them, not the maintenance after an append.
   */
  batchIdFilesLost: number
  /**
   * Whether other engines refused the table, since a machine whose clock was behind had changed it, and this run wrote a
   * version that they read. An append does so by itself, and its maintenance doesn't report it.
   */
  timesPutInOrder: boolean
  /** Time the run took. */
  seconds: number
  /** The table version after maintenance. */
  version: number
}

export interface AppendReport {
  /** Rows committed, after removing rows with the same (series, time) within the append. */
  rows: number
  /** Data files and their bytes. */
  files: number
  bytes: number
  /** The table version after the commit. */
  version: number
  /** The snapshot, as a string (it doesn't fit a JavaScript number). */
  snapshotId: string
  /** Commit attempts: more than one means other writers committed at the same time. */
  attempts: number
  /** The batch id was already committed; nothing was written. */
  duplicate: boolean
  /**
   * Another program had deleted the table's last-value index, so `latest` reads the data files until the engine has
   * built one (`timelake maintain`). Later appends don't report it again.
   */
  indexDeleted: boolean
  /** Inline maintenance after the append, if it did something. */
  maintenance?: MaintainReport
  /** Why inline maintenance failed; the append is committed either way. Don't retry the append. */
  maintenanceError?: string
}

/** The part of a Cloudflare R2 binding (`R2Bucket`) the adapter uses. */
export interface R2BucketLike {
  get(
    key: string,
    options?: { range?: { offset: number; length: number } },
  ): Promise<{ arrayBuffer(): Promise<ArrayBuffer> } | null>
  head(key: string): Promise<object | null>
  put(key: string, value: Uint8Array, options?: { onlyIf?: Headers }): Promise<object | null>
  list(options: { prefix: string; cursor?: string }): Promise<{
    objects: { key: string; size: number }[]
    truncated: boolean
    cursor?: string
  }>
  delete(keys: string[]): Promise<void>
  createMultipartUpload(key: string): Promise<{
    uploadPart(partNumber: number, value: Uint8Array): Promise<{ partNumber: number; etag: string }>
    complete(parts: { partNumber: number; etag: string }[]): Promise<object>
    abort(): Promise<void>
  }>
}

/** A {@link Store} over a Cloudflare R2 binding. */
export function r2Store(bucket: R2BucketLike): Store {
  return {
    async get(key) {
      const o = await bucket.get(key)
      return o ? new Uint8Array(await o.arrayBuffer()) : null
    },
    async getRange(key, start, length) {
      const o = await bucket.get(key, { range: { offset: start, length } })
      if (!o) throw new Error(`not found: ${key}`)
      return new Uint8Array(await o.arrayBuffer())
    },
    async put(key, body) {
      await bucket.put(key, body)
    },
    async putIfAbsent(key, body) {
      // R2 returns null when the precondition fails: an object already has the key.
      return (await bucket.put(key, body, { onlyIf: new Headers({ "If-None-Match": "*" }) })) !== null
    },
    async list(prefix) {
      const out: StoredObject[] = []
      let cursor: string | undefined
      do {
        const page = await bucket.list({ prefix, cursor })
        out.push(...page.objects.map((o) => ({ key: o.key, size: o.size })))
        cursor = page.truncated ? page.cursor : undefined
      } while (cursor)
      return out
    },
    async delete(keys) {
      // R2 deletes at most 1,000 keys per call.
      for (let i = 0; i < keys.length; i += 1000) await bucket.delete(keys.slice(i, i + 1000))
    },
    async exists(key) {
      return (await bucket.head(key)) !== null
    },
    async upload(key) {
      const upload = await bucket.createMultipartUpload(key)
      const parts: { partNumber: number; etag: string }[] = []
      return {
        async putPart(part) {
          parts.push(await upload.uploadPart(parts.length + 1, part))
        },
        async complete() {
          await upload.complete(parts)
        },
        abort: () => upload.abort(),
      }
    },
  }
}

/** A {@link Store} in memory, for tests and examples. */
export function memoryStore(): Store & { keys(): string[] } {
  const objects = new Map<string, Uint8Array>()
  return {
    keys: () => [...objects.keys()].sort(),
    async get(key) {
      return objects.get(key) ?? null
    },
    async getRange(key, start, length) {
      const o = objects.get(key)
      if (!o) throw new Error(`not found: ${key}`)
      return o.slice(start, start + length)
    },
    async put(key, body) {
      objects.set(key, body.slice())
    },
    async putIfAbsent(key, body) {
      if (objects.has(key)) return false
      objects.set(key, body.slice())
      return true
    },
    async list(prefix) {
      return [...objects.entries()]
        .filter(([k]) => k.startsWith(prefix))
        .map(([key, body]) => ({ key, size: body.length }))
    },
    async delete(keys) {
      for (const k of keys) objects.delete(k)
    },
  }
}

/** `scheme://authority` of a warehouse URI, which store keys leave out. */
function rootOf(warehouse: string): string {
  const m = /^([a-z][a-z0-9+.-]*:\/\/[^/]*)/i.exec(warehouse)
  if (!m?.[1]) throw new Error(`warehouse must be a URI like s3://bucket/prefix, got ${warehouse}`)
  return m[1]
}

/**
 * Rows as newline-delimited JSON: Dates as ISO strings (as JSON does), bigints as exact number
 * literals. `JSON.rawJSON` (ES2025) writes the digits; without it, a bigint beyond 2^53 is an error.
 *
 * JSON has no NaN, infinity, or invalid Date, and `JSON.stringify` makes them null. The numbers are written as their
 * names, which a column of floats reads and other columns of numbers refuse. An invalid Date is an error.
 */
function rowsJson(rows: readonly Record<string, unknown>[]): string {
  const { rawJSON } = JSON as { rawJSON?: (text: string) => unknown }
  // A function with `this`, since JSON has already turned a Date into its text when it calls this.
  function replacer(this: Record<string, unknown>, key: string, v: unknown): unknown {
    if (typeof v === "number" && !Number.isFinite(v)) return String(v)
    if (v === null && this[key] instanceof Date) throw new RangeError(`${key}: invalid Date`)
    if (typeof v !== "bigint") return v
    if (rawJSON) return rawJSON(v.toString())
    const n = Number(v)
    if (!Number.isSafeInteger(n)) throw new RangeError(`${key}: bigint ${v} needs JSON.rawJSON to be written exactly`)
    return n
  }
  return rows.map((r) => JSON.stringify(r, replacer)).join("\n")
}

/**
 * Appends to one table. The table must exist (create it with the CLI or Python). The writer keeps
 * the version it last committed, so a steady writer doesn't reload the table before each append;
 * if another writer committed in between, the commit notices and retries on top of it.
 *
 * Appends run the engine's write path: rows aligned to the table's schema, given an insertion
 * time, sorted by series and time, deduplicated within the append, and written as one Parquet file
 * per time partition, then committed with the last-value index and the head updated. Timestamps
 * in rows are Dates, ISO strings (up to microseconds), or epoch milliseconds. A value that its
 * column can't hold as it is, such as 1.7 for a `bigint`, is an error.
 */
export class TableWriter {
  readonly location: string
  readonly #writer: WasmWriter

  /**
   * @param store where the warehouse's objects are
   * @param warehouse the warehouse root as table metadata records it, e.g. `s3://bucket/lake`
   * @param table `namespace.table`, or `table` in the namespace `default`
   */
  constructor(store: Store, warehouse: string, table: string) {
    ensureWasm()
    const base = trimTrailingSlashes(warehouse)
    this.location = tableLocation(base, table)
    const root = rootOf(base)
    const key = (uri: string): string => {
      if (!uri.startsWith(root + "/")) throw new Error(`${uri} is outside ${root}`)
      return uri.slice(root.length + 1)
    }
    const upload = store.upload?.bind(store)
    const host = {
      get: (uri: string) => store.get(key(uri)),
      getRange: (uri: string, start: number, length: number) => store.getRange(key(uri), start, length),
      exists: async (uri: string) => (store.exists ? store.exists(key(uri)) : (await store.get(key(uri))) !== null),
      put: (uri: string, body: Uint8Array) => store.put(key(uri), body),
      putIfAbsent: (uri: string, body: Uint8Array) => store.putIfAbsent(key(uri), body),
      list: async (prefix: string) =>
        (await store.list(key(prefix))).map((o) => ({ uri: `${root}/${o.key}`, size: o.size })),
      delete: (uris: string[]) => store.delete(uris.map(key)),
      ...(upload ? { upload: (uri: string) => upload(key(uri)) } : {}),
    }
    this.#writer = new WasmWriter(host, this.location)
  }

  /** Appends rows (objects, or an Arrow IPC stream) as one commit. */
  async append(
    rows: readonly Record<string, unknown>[] | Uint8Array,
    options: AppendRowsOptions = {},
  ): Promise<AppendReport> {
    const report: unknown =
      rows instanceof Uint8Array
        ? await this.#writer.appendIpc(rows, options)
        : await this.#writer.appendJson(rowsJson(rows), options)
    return report as AppendReport
  }

  /**
   * Runs maintenance on the newest version: retention, compaction of small files (up to
   * `maxBytes` read), and snapshot expiry, as the table's settings say. Appends already run it
   * inline; call this from a scheduled Worker to catch up.
   */
  async maintain(options: MaintainOptions = {}): Promise<MaintainReport> {
    return (await this.#writer.maintain(options)) as MaintainReport
  }

  /** The table's columns: name, Arrow type, and whether a value is required. */
  async schema(): Promise<{ name: string; type: string; required: boolean }[]> {
    const fields = (await this.#writer.schema()) as [string, string, boolean][]
    return fields.map(([name, type, required]) => ({ name, type, required }))
  }
}
