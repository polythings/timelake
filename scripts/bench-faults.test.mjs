import { expect, mock, test } from "bun:test"
import { readFileSync, readdirSync } from "node:fs"
import path from "node:path"

import {
  EVERY,
  excess,
  leastFirstRun,
  shownRatio,
  timeoutInDoubt,
  tooLong,
  unsureOrder,
} from "../dashboard/lib/bench-faults.ts"

const RESULTS = path.resolve(import.meta.dirname, "../bench/results")

const affected = (reader, query, up_to_ms, phase = "query", workload = "iiot") => ({
  phase,
  workload,
  reader: [reader],
  query: [query],
  up_to_ms,
})
const FAULTS = [
  {
    id: "first",
    issue: 1,
    from: "2026-10-16",
    fixed: 2,
    runs: "first",
    affected: [
      affected("parquet+duckdb", "trend", { fast: 100 }),
      affected("timelake+timelake", EVERY, { fast: 100 }, "live"),
    ],
  },
  {
    id: "every",
    issue: 1,
    from: "2026-10-16",
    fixed: 2,
    runs: "every",
    affected: [
      affected(
        "questdb+questdb",
        EVERY,
        {
          fast: [
            [10, 1],
            [1000, 20],
          ],
        },
        "query",
        EVERY,
      ),
    ],
  },
]
const run = { started: "2026-12-14T06:20:00+00:00", workload: "iiot", machine: "fast" }
const trend = { system: "parquet", reader: "duckdb", query: "trend" }
const answer = (rows, columns) => ({
  system: "questdb",
  reader: "questdb",
  query: "any",
  rows,
  sums: Array(columns).fill(1),
})

test("a time is too long only where the list says so", () => {
  expect(excess(FAULTS, run, trend)).toEqual({ first: 0.1, repeat: 0 })
  const right = { first: 0, repeat: 0 }
  expect(excess(FAULTS, { ...run, started: "2026-10-15T23:59:00+00:00" }, trend)).toEqual(right)
  expect(excess(FAULTS, { ...run, workload: "devops" }, trend)).toEqual(right)
  expect(excess(FAULTS, run, { ...trend, reader: "datafusion" })).toEqual(right)
  expect(excess(FAULTS, run, { ...trend, query: "latest" })).toEqual(right)
  expect(excess(FAULTS, run, trend, "live")).toEqual(right)
  const own = { system: "timelake", reader: "timelake", query: "latest" }
  expect(excess(FAULTS, run, own)).toEqual(right)
  expect(excess(FAULTS, run, own, "live").first).toBe(0.1)
})

test("a run with the fixed clock has no faults, unless a query's process still loaded something", () => {
  const right = { first: 0, repeat: 0 }
  expect(excess(FAULTS, { ...run, clock: 1 }, trend).first).toBe(0.1)
  expect(excess(FAULTS, { ...run, clock: 2 }, trend)).toEqual(right)
  expect(excess(FAULTS, { ...run, clock: 2 }, answer(501, 2))).toEqual(right)
  expect(excess(FAULTS, { ...run, clock: 2 }, { ...trend, loaded_while_timed: ["pandas"] }).first).toBe(Infinity)
})

test("a check of the answer adds to every run, by the answer's size", () => {
  expect(excess(FAULTS, run, answer(5, 2))).toEqual({ first: 0.001, repeat: 0.001 })
  expect(excess(FAULTS, run, answer(6, 2))).toEqual({ first: 0.02, repeat: 0.02 })
  expect(excess(FAULTS, { ...run, workload: "devops" }, answer(6, 2)).repeat).toBe(0.02)
})

test("a limit can grow with the answer, and the first entry that fits a query counts", () => {
  const rate = (per_1000_values) => ({ fast: { ms: 0.5, per_1000_values, up_to_values: 5000 } })
  const grows = { ...FAULTS[1], affected: [affected("a+a", "short", rate(0.5)), affected("a+a", EVERY, rate(1))] }
  const limit = (query, rows) => excess([grows], run, { system: "a", reader: "a", query, rows, sums: [1, 1] })
  expect(limit("long", 1000).repeat).toBeCloseTo(0.0025)
  expect(limit("short", 1000).first).toBeCloseTo(0.0015)
  expect(limit("short", 2501).first).toBe(Infinity)
})

test("an answer or a machine that wasn't measured has no limit", () => {
  expect(excess(FAULTS, run, answer(501, 2))).toEqual({ first: Infinity, repeat: Infinity })
  expect(excess(FAULTS, { ...run, machine: "laptop" }, trend).first).toBe(Infinity)
  expect(excess(FAULTS, run, { ...answer(5, 2), sums: undefined }).first).toBe(Infinity)
  expect(excess(FAULTS, run, { ...answer(5, 2), rows: null }).first).toBe(Infinity)
})

test("a timeout is in doubt where the list says so, and a refusal never is", () => {
  const asked = { ...FAULTS[0], id: "asked", affected: [], timeouts: [{ workload: "iiot", reader: ["a+a"] }] }
  const doubt = (q, header = run) =>
    timeoutInDoubt([...FAULTS, asked], header, { system: "a", reader: "a", query: "q", ...q })
  expect(doubt({ status: "timeout" })).toBe(true)
  expect(doubt({ status: "skipped", error: "timed out at 1d" })).toBe(true)
  expect(doubt({ status: "error", error: "Query would scan 500 files" })).toBe(false)
  expect(doubt({ status: "ok" })).toBe(false)
  expect(doubt({ error: "client timed out" })).toBe(true)
  expect(doubt({ error: "trend-30d: HTTP 500" })).toBe(false)
  expect(doubt({ status: "timeout", system: "b" })).toBe(false)
  expect(doubt({ status: "timeout" }, { ...run, workload: "devops" })).toBe(false)
  expect(doubt({ status: "timeout" }, { ...run, clock: 2 })).toBe(false)
  expect(excess([asked], run, answer(5, 2))).toEqual({ first: 0, repeat: 0 })
})

test("the least first run is the time without the excess, but at least the best repeat", () => {
  expect(leastFirstRun([0.3, 0.05, 0.04], { first: 0.1, repeat: 0 })).toBeCloseTo(0.2)
  expect(leastFirstRun([0.12, 0.05, 0.04], { first: 0.1, repeat: 0 })).toBeCloseTo(0.04)
  expect(leastFirstRun([0.12, 0.05, 0.04], { first: 0.1, repeat: 0.01 })).toBeCloseTo(0.03)
  expect(leastFirstRun([0.12, 0.05], { first: Infinity, repeat: Infinity })).toBe(0)
  expect(leastFirstRun([0.12, 0.15], { first: 0, repeat: 0 })).toBe(0.12)
})

test("a mean says how many of its queries are marked", () => {
  expect(tooLong([0, 0])).toBeUndefined()
  expect(tooLong([0, 0.0005])).toEqual({ queries: 0, upTo: 0.0005 })
  expect(tooLong([0.0005, 0.1, 0.004])).toEqual({ queries: 2, upTo: 0.1 })
})

test("an order is uncertain where the slower row could be the faster one", () => {
  const a = { key: "a", label: "A", value: 0.3 }
  const b = { key: "b", label: "B", value: 0.38, low: 0.25 }
  const c = { key: "c", label: "C", value: 0.5, low: 0.35 }
  const pairs = (rows) => unsureOrder(rows).map(([faster, slower]) => faster.key + slower.key)
  expect(pairs([a, b, c])).toEqual(["ab", "bc"])
  expect(pairs([a, { ...b, wrong: 2 }])).toEqual([])
  expect(pairs([a, { ...c, low: undefined }])).toEqual([])
})

test("a factor is shown only if no fault could change it", () => {
  const show = (ratio) => `${ratio.toFixed(1)}×`
  const best = { key: "a", label: "A", value: 0.1 }
  const row = { key: "b", label: "B", value: 0.3 }
  expect(shownRatio(row, best, show)).toBe("3.0×")
  expect(shownRatio({ ...row, low: 0.2 }, best, show)).toBeNull()
  expect(shownRatio({ ...row, low: 0.2999 }, best, show)).toBe("3.0×")
  expect(shownRatio(row, { ...best, low: 0.05 }, show)).toBeNull()
})

/** The published runs as the benchmark wrote them: their header, and their other records. */
const RUNS = readdirSync(path.join(RESULTS, "runs"))
  .filter((file) => file.endsWith(".jsonl"))
  .map((file) => {
    const lines = readFileSync(path.join(RESULTS, "runs", file), "utf8")
      .trim()
      .split("\n")
    const [header, ...records] = lines.map((line) => JSON.parse(line))
    return { header, records }
  })
const LIST = JSON.parse(readFileSync(path.join(RESULTS, "faults.json"), "utf8"))

test("the site marks every published time as the list says", async () => {
  const site = path.resolve(import.meta.dirname, "../dashboard")
  mock.module(Bun.resolveSync("server-only", site), () => ({}))
  mock.module(Bun.resolveSync("next/cache", site), () => ({ cacheLife: () => {} }))
  process.env.TIMELAKE_BENCH_RUNS = path.join(RESULTS, "runs")
  const { loadRuns, FAULTS: used } = await import("../dashboard/lib/benchmarks.ts")
  const shown = new Map((await loadRuns()).map((r) => [r.header.id, r]))
  for (const { header, records } of RUNS) {
    const queries = records.filter((r) => r.kind === "query" && r.system !== "reference")
    const read = shown.get(header.id)
    expect(read.queries.map((q) => excess(used, read.header, q))).toEqual(queries.map((q) => excess(LIST, header, q)))
    const doubtful = (r) =>
      r.system.startsWith("influxdb3") && (r.status === "timeout" || r.error?.startsWith("timed out"))
    expect(read.queries.map((q) => timeoutInDoubt(used, read.header, q))).toEqual(
      queries.map((r) => r.status !== "ok" && doubtful(r)),
    )
  }
})

test("the list names only workloads, readers, and queries of published runs", () => {
  const published = new Set()
  for (const { header, records } of RUNS) {
    for (const r of records) {
      const queries = r.kind === "query" ? [r.query] : r.kind === "live" ? Object.keys(r.queries) : []
      for (const workload of [header.workload, EVERY])
        for (const query of [...queries, EVERY])
          published.add([r.kind, workload, `${r.system}+${r.reader}`, query].join(" "))
    }
  }
  const named = LIST.flatMap((f) =>
    f.affected.flatMap((a) =>
      a.reader.flatMap((reader) => a.query.map((query) => [a.phase, a.workload, reader, query].join(" "))),
    ),
  )
  expect(named.length).toBeGreaterThan(0)
  expect(named.filter((name) => !published.has(name))).toEqual([])
})
