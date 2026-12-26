// Appends with the WebAssembly writer and checks the table with the Rust engine (the CLI) and the
// client's reader. Needs the CLI: `cargo build -p timelake-cli` at the repo root.
import { afterAll, beforeAll, expect, test } from "bun:test"
import { readdirSync, readFileSync, rmSync, writeFileSync } from "node:fs"
import path from "node:path"

import { Lake, TableWriter, memoryStore, r2Store, type MaintainReport, type R2BucketLike } from "../src/index"
import { buildFixture, type Fixture } from "./fixture"
import { dirStore } from "./store"

let fx: Fixture

beforeAll(() => {
  fx = buildFixture()
})
afterAll(() => fx?.close())

const count = (table: string) => Number(fx.sql(`SELECT count(*) AS n FROM ${table}`)[0]?.n)

test("rows appended from JavaScript read back in the engine and the client", async () => {
  const schema = ["--schema", "time:timestamptz,device:int,temp:double"]
  fx.cli("create", "iot.live", ...schema, "--time-column", "time", "--series-key", "device")
  const writer = new TableWriter(dirStore(fx.dir), fx.url, "iot.live")
  const t0 = Date.parse("2026-01-01T00:00:00Z")
  const rows = Array.from({ length: 50 }, (_, i) => ({ time: new Date(t0 + i * 60_000), device: i % 5, temp: i }))
  const first = await writer.append(rows)
  expect(first).toMatchObject({ rows: 50, files: 1, attempts: 1, duplicate: false })

  // A newer write of one reading, epoch milliseconds and an ISO string as times, and a batch id.
  const second = await writer.append(
    [
      { time: t0, device: 0, temp: -1 },
      { time: "2026-01-02T00:00:00.000Z", device: 9, temp: 99 },
    ],
    { batchId: "b1" },
  )
  expect(second).toMatchObject({ rows: 2, files: 2, version: first.version + 1 })
  expect(await writer.append([{ time: t0, device: 1, temp: 0 }], { batchId: "b1" })).toMatchObject({
    duplicate: true,
  })

  // Two batches in one commit. With one the table knows, and one it doesn't, nothing is written.
  const day3 = [{ time: "2026-01-03T00:00:00.000Z", device: 9, temp: 100 }]
  expect(await writer.append(day3, { batchIds: ["b2", "b3"] })).toMatchObject({ duplicate: false })
  expect(await writer.append(day3, { batchIds: ["b3", "b1"] })).toMatchObject({ duplicate: true })
  const refused = await writer.append(day3, { batchIds: ["b3", "b4"] }).catch((e: unknown) => e)
  expect(refused).toBeInstanceOf(Error)
  expect(refused).toMatchObject({ knownBatchIds: ["b3"] })
  expect(await writer.append(day3, { batchId: "b4" })).toMatchObject({ duplicate: false })
  // The two rows of day 3 have the same key.
  expect(count("iot.live")).toBe(52)
  expect(fx.sql("SELECT temp FROM iot.live WHERE device = 0 AND time = TIMESTAMP '2026-01-01T00:00:00Z'")).toEqual([
    { temp: -1 },
  ])
  const latest = await new Lake(fx.url).table("iot.live").latest()
  expect(latest.map((r) => r.device).sort()).toEqual([0, 1, 2, 3, 4, 9])
  expect(fx.cli("info", "iot.live")).toContain("files")
})

test("the engine and the client find a warehouse whose name has a space", async () => {
  const spaced = buildFixture("my lake")
  try {
    const latest = () => new Lake(spaced.url).table("iot.readings").latest()
    const series = (await latest()).length
    const writer = new TableWriter(dirStore(spaced.dir), spaced.url, "iot.readings")
    await writer.append([{ time: "2026-02-01T00:00:00Z", tags_id: 1000, velocity: 1.5, name: "new" }])
    expect(await latest()).toHaveLength(series + 1)
    expect(spaced.sql("SELECT velocity FROM iot.readings WHERE tags_id = 1000")).toEqual([{ velocity: 1.5 }])
    expect(readdirSync(spaced.dir).filter((name) => !name.endsWith(".csv"))).toEqual(["my lake"])
  } finally {
    spaced.close()
  }
})

test("a table that JavaScript writes is read from its head", async () => {
  fx.cli(
    "create",
    "iot.heads",
    "--schema",
    "time:timestamptz,device:int",
    "--time-column",
    "time",
    "--series-key",
    "device",
  )
  const writer = new TableWriter(dirStore(fx.dir), fx.url, "iot.heads")
  await writer.append([{ time: Date.parse("2026-01-01T00:00:00Z"), device: 7 }])
  const t = new Lake(fx.url).table("iot.heads")
  expect((await t.latest()).map((r) => r.device)).toEqual([7])
  // The head, the version hint, and a look for a newer version, as for a table that the engine writes. A head that
  // can't be read goes unnoticed otherwise: the reader takes the metadata file and the manifests instead.
  expect(t.lastStats.requests).toBe(3)

  // A writer that finds none reads the table's files for a new one.
  rmSync(path.join(fx.dir, "lake/iot/heads/metadata/timelake-head"))
  const other = new TableWriter(dirStore(fx.dir), fx.url, "iot.heads")
  await other.append([{ time: Date.parse("2026-01-01T00:00:01Z"), device: 8 }])
  const again = new Lake(fx.url).table("iot.heads")
  expect((await again.latest()).map((r) => r.device).sort()).toEqual([7, 8])
  expect(again.lastStats.requests).toBe(3)
})

test("bigints beyond 2^53 are written exactly", async () => {
  fx.cli("create", "iot.counters", "--schema", "time:timestamptz,id:long", "--time-column", "time")
  const writer = new TableWriter(dirStore(fx.dir), fx.url, "iot.counters")
  await writer.append([{ time: Date.parse("2026-01-01T00:00:00Z"), id: 2n ** 53n + 1n }])
  expect(fx.sql("SELECT CAST(id AS VARCHAR) AS id FROM iot.counters")).toEqual([{ id: "9007199254740993" }])

  // Without JSON.rawJSON (older runtimes), an unsafe bigint is an error, never a rounded number.
  const rawJSON = Object.getOwnPropertyDescriptor(JSON, "rawJSON")
  delete (JSON as { rawJSON?: unknown }).rawJSON
  try {
    await expect(writer.append([{ time: 0, id: -(2n ** 63n) }])).rejects.toThrow(/bigint/)
    expect((await writer.append([{ time: 0, id: 7n }])).rows).toBe(1)
  } finally {
    if (rawJSON) Object.defineProperty(JSON, "rawJSON", rawJSON)
  }
})

test("values are written as they are, or not at all", async () => {
  const schema = ["--schema", "time:timestamptz,price:decimal(10,2),n:long,name:string"]
  fx.cli("create", "iot.exact", ...schema, "--time-column", "time")
  const writer = new TableWriter(dirStore(fx.dir), fx.url, "iot.exact")
  const time = "2026-01-01T00:00:00.123456Z"
  for (const row of [{ price: 1.239 }, { price: "1.239" }, { n: 1.7 }, { time: "2026-01-01T00:00:00.1234567Z" }])
    await expect(writer.append([{ time, ...row }])).rejects.toThrow(/can't be stored/)
  await expect(writer.append([{ time: 0 }, { time: "1767571200" }])).rejects.toThrow(/time.*no quotes/)
  await writer.append([{ time, price: "1.23", n: 2, name: 5 }])
  const rows = fx.sql("SELECT CAST(time AS VARCHAR) AS time, CAST(price AS VARCHAR) AS price, n, name FROM iot.exact")
  expect(rows).toEqual([{ time, price: "1.23", n: 2, name: "5" }])
})

interface RoundingCase {
  number: string
  decimals: string
  rounded: string
}

// The same cases as in the tests of the Rust crates.
test("numbers are rounded to the decimals of their column, if the table wants it", async () => {
  const file = readFileSync(path.join(import.meta.dir, "../../../fixtures/rounding.csv"), "utf8")
  const cases = file
    .trim()
    .split("\n")
    .slice(1)
    .map((line): RoundingCase => {
      const [number = "", decimals = "", rounded = ""] = line.split(",")
      return { number, decimals, rounded }
    })
  const schema = "time:timestamptz,d0:decimal(18,0),d1:decimal(18,1),d2:decimal(18,2),d3:decimal(18,3)"
  fx.cli("create", "iot.rounded", "--schema", schema, "--time-column", "time", "--prop", "timelake.round-decimals=true")
  const writer = new TableWriter(dirStore(fx.dir), fx.url, "iot.rounded")
  const fitting = cases.filter((c) => c.rounded)
  const rows = fitting.flatMap((c, i) => [
    { time: 2 * i, [`d${c.decimals}`]: Number(c.number) },
    { time: 2 * i + 1, [`d${c.decimals}`]: c.number },
  ])
  const changed = fitting.filter((c) => Number(c.rounded) !== Number(c.number))
  expect(await writer.append(rows)).toMatchObject({ rows: rows.length, rounded: 2 * changed.length })
  const values = fx.sql(
    `SELECT coalesce(CAST(d0 AS VARCHAR), CAST(d1 AS VARCHAR), CAST(d2 AS VARCHAR), CAST(d3 AS VARCHAR)) AS value
     FROM iot.rounded ORDER BY time`,
  )
  expect(values).toEqual(fitting.flatMap((c) => [{ value: c.rounded }, { value: c.rounded }]))
  for (const c of cases.filter((other) => !other.rounded))
    for (const value of [Number(c.number), c.number])
      await expect(writer.append([{ time: 0, [`d${c.decimals}`]: value }])).rejects.toThrow(/can't be rounded/)
})

test("NaN, infinity, and invalid Dates never become null", async () => {
  const schema = "time:timestamptz,value:double,n:long,price:decimal(10,2),seen:timestamptz"
  fx.cli("create", "iot.nan", "--schema", schema, "--time-column", "time")
  const writer = new TableWriter(dirStore(fx.dir), fx.url, "iot.nan")
  await writer.append([Number.NaN, Infinity, -Infinity, null].map((value, time) => ({ time, value })))
  const rows = fx.sql("SELECT CAST(value AS VARCHAR) AS value FROM iot.nan ORDER BY time")
  expect(rows.map((r) => r.value ?? null)).toEqual(["NaN", "inf", "-inf", null])
  for (const value of [Number.NaN, Infinity, -Infinity])
    for (const column of ["n", "price"])
      await expect(writer.append([{ time: 9, [column]: value }])).rejects.toThrow(/can't be stored/)
  await expect(writer.append([{ time: 9, seen: new Date("no date") }])).rejects.toThrow(/seen: invalid Date/)
  expect(count("iot.nan")).toBe(4)
})

test("bad rows are rejected before anything is written", async () => {
  const writer = new TableWriter(dirStore(fx.dir), fx.url, "iot.readings")
  await expect(writer.append([{ time: Date.now(), tags_id: 1, nope: 1 }])).rejects.toThrow(/don't fit the table.*nope/)
  await expect(writer.append([{ tags_id: 1 }])).rejects.toThrow()
})

test("concurrent writers both commit", async () => {
  fx.cli("create", "iot.busy", "--schema", "time:timestamptz,device:int", "--time-column", "time")
  const a = new TableWriter(dirStore(fx.dir), fx.url, "iot.busy")
  const b = new TableWriter(dirStore(fx.dir), fx.url, "iot.busy")
  const rows = (d: number) => Array.from({ length: 10 }, (_, i) => ({ time: 1_767_225_600_000 + i, device: d }))
  const reports = await Promise.all([a.append(rows(1)), b.append(rows(2)), a.append(rows(3))])
  expect(reports.map((r) => r.version).sort()).toEqual([2, 3, 4])
  expect(count("iot.busy")).toBe(30)
})

interface Metadata {
  "current-schema-id": number
  schemas: { "schema-id": number; fields: { name: string; type: string }[] }[]
}

// The writer keeps the version that it committed last, so its next rows are fitted to the narrower types, and its
// commit goes on the version with the wider ones.
test("an append goes on a version in which columns got wider types", async () => {
  const schema = ["--schema", "time:timestamptz,device:int,ratio:float,price:decimal(4,1)"]
  fx.cli("create", "iot.wider", ...schema, "--time-column", "time", "--series-key", "device")
  const writer = new TableWriter(dirStore(fx.dir), fx.url, "iot.wider")
  const t0 = Date.parse("2026-01-01T00:00:00Z")
  const append = (minute: number, device: number, value: number, by = writer) =>
    by.append([{ time: t0 + minute * 60_000, device, ratio: value, price: value }], { maintain: false })
  const { version } = await append(0, 1, 1.5)

  // As another Iceberg writer does it: without a table head.
  const dir = path.join(fx.dir, "lake/iot/wider/metadata")
  const meta = JSON.parse(readFileSync(path.join(dir, `v${version}.metadata.json`), "utf8")) as Metadata
  const now = meta.schemas.find((s) => s["schema-id"] === meta["current-schema-id"])
  if (!now) throw new Error("no current schema")
  const wider: Record<string, string> = { device: "long", ratio: "double", price: "decimal(20,1)" }
  const id = now["schema-id"] + 1
  const fields = now.fields.map((f) => ({ ...f, type: wider[f.name] ?? f.type }))
  meta.schemas.push({ ...now, "schema-id": id, fields })
  meta["current-schema-id"] = id
  writeFileSync(path.join(dir, `v${version + 1}.metadata.json`), JSON.stringify(meta))
  writeFileSync(path.join(dir, "version-hint.text"), String(version + 1))
  rmSync(path.join(dir, "timelake-head"), { force: true })

  expect(await append(1, 2, 2.5)).toMatchObject({ version: version + 2, attempts: 2 })
  // A new writer has the wider types from the start.
  const large = 3_000_000_000
  await append(2, large, 12_345.5, new TableWriter(dirStore(fx.dir), fx.url, "iot.wider"))
  const check = async () => {
    const devices = (where: string) =>
      fx.sql(`SELECT device FROM iot.wider WHERE ${where} ORDER BY device`).map((r) => Number(r.device))
    expect(devices("device >= 2")).toEqual([2, large])
    expect(devices("ratio > 2")).toEqual([2, large])
    expect(devices("price < 3")).toEqual([1, 2])
    const t = new Lake(fx.url).table("iot.wider")
    expect((await t.latest()).map((r) => [Number(r.device), r.ratio]).sort()).toEqual([
      [1, 1.5],
      [2, 2.5],
      [large, 12_345.5],
    ])
    expect((await t.range({ series: 2, columns: ["ratio"] })).map((r) => r.ratio)).toEqual([2.5])
  }
  await check()
  expect((await writer.maintain()).filesRewritten).toBe(3)
  await check()
})

test("the memory store holds a table copied into it", async () => {
  const store = memoryStore()
  const disk = dirStore(fx.dir)
  for (const o of await disk.list("lake/iot/live/")) await store.put(o.key, (await disk.get(o.key)) ?? new Uint8Array())
  const writer = new TableWriter(store, fx.url, "iot.live")
  expect((await writer.schema()).map((f) => f.name)).toEqual(["time", "device", "temp", "_ingest_ts"])
  const report = await writer.append([{ time: Date.parse("2026-01-03T00:00:00Z"), device: 1, temp: 3 }])
  expect(report.rows).toBe(1)
  expect(store.keys().some((k) => k.includes("time_day=2026-01-03"))).toBe(true)
})

test("trailing slashes on the warehouse are trimmed, in linear time", () => {
  expect(new TableWriter(memoryStore(), "s3://b/lake///", "iot.live").location).toBe("s3://b/lake/iot/live")
  const many = `s3://b${"/".repeat(100_000)}x`
  const started = performance.now()
  expect(new TableWriter(memoryStore(), many, "iot.live").location).toBe(`${many}/iot/live`)
  expect(new Lake(`${many}${"/".repeat(100_000)}`).url).toBe(many)
  expect(performance.now() - started).toBeLessThan(1000)
})

test("the writer and the reader take table names as the engine does", () => {
  expect(new TableWriter(memoryStore(), "s3://b/lake", "readings").location).toBe("s3://b/lake/default/readings")
  for (const bad of ["iot/x.live", "iot.a/b", "a.b.c", "iot."]) {
    expect(() => new TableWriter(memoryStore(), "s3://b/lake", bad)).toThrow("must be [namespace.]table")
    expect(() => new Lake("https://x/lake").table(bad)).toThrow("must be [namespace.]table")
  }
})

test("appends compact small files inline, and maintain compacts the rest", async () => {
  const schema = ["--schema", "time:timestamptz,device:int,temp:double"]
  const props = ["--prop", "timelake.compact-min-files=3", "--prop", "timelake.snapshot-retention=0s"]
  fx.cli("create", "iot.small", ...schema, "--time-column", "time", "--series-key", "device", ...props)
  const writer = new TableWriter(dirStore(fx.dir), fx.url, "iot.small")
  const t0 = Date.parse("2026-01-01T00:00:00Z")
  let rewritten = 0
  for (let i = 0; i < 4; i++) {
    const rows = Array.from({ length: 20 }, (_, j) => ({ time: t0 + (i * 20 + j) * 1000, device: j % 4, temp: i }))
    const report = await writer.append(rows)
    rewritten += report.maintenance?.filesRewritten ?? 0
  }
  expect(rewritten).toBe(3)
  const maintained = await writer.maintain()
  expect(maintained).toMatchObject({ filesRewritten: 2, filesWritten: 1, moreToCompact: false, filesUnmatched: [] })
  // Every field of the interface, and no other: the type and the WebAssembly module agree.
  const fields = {
    partitionsCompacted: true,
    filesRewritten: true,
    filesWritten: true,
    rowsRewritten: true,
    bytesRewritten: true,
    duplicatesRemoved: true,
    moreToCompact: true,
    filesUnmatched: true,
    partitionsDropped: true,
    filesDropped: true,
    rowsDropped: true,
    partitionsTakenForDropped: true,
    rollupsRefreshed: true,
    rollupRows: true,
    rollupRowsSkipped: true,
    indexBuilt: true,
    indexBytesRead: true,
    snapshotsExpired: true,
    objectsDeleted: true,
    objectsWaiting: true,
    objectsKept: true,
    objectsOutside: true,
    batchIdFilesLost: true,
    seconds: true,
    version: true,
  } satisfies Record<keyof MaintainReport, true>
  expect(Object.keys(maintained).sort()).toEqual(Object.keys(fields).sort())
  expect(count("iot.small")).toBe(80)
  expect(fx.sql("SELECT count(*) AS n FROM iot.small WHERE temp = 3")).toEqual([{ n: 20 }])
})

/** An R2 bucket in memory that lists two objects a page and deletes as R2 does. */
function r2Bucket(): R2BucketLike {
  const objects = memoryStore()
  const found = (body: Uint8Array | null) => body && { arrayBuffer: async () => body.slice().buffer as ArrayBuffer }
  return {
    get: async (key, options) =>
      found(
        options?.range
          ? await objects.getRange(key, options.range.offset, options.range.length)
          : await objects.get(key),
      ),
    head: async (key) => ((await objects.get(key)) ? {} : null),
    async put(key, value, options) {
      if (options?.onlyIf) return (await objects.putIfAbsent(key, value)) ? {} : null
      await objects.put(key, value)
      return {}
    },
    async list({ prefix, cursor }) {
      const all = (await objects.list(prefix)).sort((a, b) => (a.key < b.key ? -1 : 1))
      const next = Number(cursor ?? 0) + 2
      return { objects: all.slice(next - 2, next), truncated: next < all.length, cursor: String(next) }
    },
    delete: (keys) => objects.delete(keys),
    createMultipartUpload: () => Promise.reject(new Error("no upload is expected")),
  }
}

test("files of expired snapshots wait on a list in the store, and a later run deletes them", async () => {
  const props = ["--prop", "timelake.min-snapshots=1", "--prop", "timelake.max-snapshots=1"]
  fx.cli("create", "iot.waiting", "--schema", "time:timestamptz,temp:double", "--time-column", "time", ...props)
  const disk = dirStore(fx.dir)
  const table = "lake/iot/waiting/"
  const created = await Promise.all((await disk.list(table)).map(async (o) => [o.key, await disk.get(o.key)] as const))
  for (const store of [memoryStore(), r2Store(r2Bucket())]) {
    for (const [key, body] of created) await store.put(key, body ?? new Uint8Array())
    const writer = new TableWriter(store, fx.url, "iot.waiting")
    const append = (i: number) => writer.append([{ time: 1_767_225_600_000 + i, temp: i }], { maintain: false })
    const lists = async () => (await store.list(`${table}metadata/timelake-expired-`)).map((o) => o.key)
    for (let i = 0; i < 3; i++) await append(i)

    const first = await writer.maintain()
    expect(first).toMatchObject({ snapshotsExpired: 3, objectsKept: 0 })
    expect(first.objectsWaiting).toBeGreaterThan(3)
    const waiting = await lists()
    expect(waiting).toHaveLength(1)
    const list = (await store.get(waiting.join())) ?? new Uint8Array()
    const { files } = JSON.parse(new TextDecoder().decode(list)) as { files: string[] }
    expect(files).toHaveLength(first.objectsWaiting)
    const keys = files.map((uri) => uri.slice(uri.indexOf(table)))
    for (const key of keys) expect(await store.get(key)).not.toBeNull()

    // The hour has passed.
    await store.put(`${table}metadata/timelake-expired-1-x.json`, list)
    await store.delete(waiting)
    expect(await writer.maintain()).toMatchObject({ snapshotsExpired: 0, objectsDeleted: files.length })
    expect(await lists()).toEqual([])
    for (const key of keys) expect(await store.get(key)).toBeNull()

    // The engine reads the table that is left.
    await disk.delete((await disk.list(table)).map((o) => o.key))
    for (const o of await store.list(table)) await disk.put(o.key, (await store.get(o.key)) ?? new Uint8Array())
    expect(count("iot.waiting")).toBe(3)
  }
})

test("batch ids are known after their snapshots have expired", async () => {
  const schema = ["--schema", "time:timestamptz,device:int", "--time-column", "time", "--series-key", "device"]
  const props = ["--prop", "timelake.min-snapshots=1", "--prop", "timelake.snapshot-retention=0s"]
  fx.cli("create", "iot.ids", ...schema, ...props)
  const row = (day: number) => [{ time: Date.UTC(2026, 0, day), device: day }]
  const open = () => new TableWriter(dirStore(fx.dir), fx.url, "iot.ids")
  const writer = open()
  await writer.append(row(1), { batchId: "b1", maintain: false })
  await writer.append(row(2), { batchIds: ["b2", "b3"], maintain: false })
  await writer.append(row(3), { maintain: false })
  expect(await writer.maintain()).toMatchObject({ snapshotsExpired: 2 })
  // The process that expired them, and one that opens the table now.
  for (const w of [writer, open()]) {
    expect(await w.append(row(4), { batchId: "b1" })).toMatchObject({ duplicate: true })
    expect(await w.append(row(4), { batchIds: ["b3", "b2"] })).toMatchObject({ duplicate: true })
    await expect(w.append(row(4), { batchIds: ["b2", "b4"] })).rejects.toMatchObject({ knownBatchIds: ["b2"] })
  }
  expect(count("iot.ids")).toBe(3)
})

test("the workers entry takes the module from initWasm", async () => {
  const workers = await import("../src/workers")
  const { wasmBase64 } = await import("../src/wasm/inline.js")
  workers.initWasm(Uint8Array.from(atob(wasmBase64), (c) => c.charCodeAt(0)))
  const writer = new workers.TableWriter(workers.memoryStore(), "s3://bucket/lake", "iot.none")
  await expect(writer.append([{ time: 0 }])).rejects.toThrow(/not found/)
})
