import { expect, test } from "bun:test"

import { runGaps } from "../dashboard/lib/run-gaps.ts"

const readers = { timelake: ["timelake", "duckdb"], clickhouse: ["clickhouse"] }
const ingest = (system, status = "ok", error) => ({ system, status, error })
const query = (system, reader, status = "ok", error) => ({ system, reader, status, error })
const both = [ingest("timelake"), ingest("clickhouse")]

test("a run with results from every reader has no gaps", () => {
  const queries = [query("timelake", "timelake"), query("timelake", "duckdb"), query("clickhouse", "clickhouse")]
  expect(runGaps({ readers, ingests: both, queries })).toEqual([])
  const timeout = query("clickhouse", "clickhouse", "timeout")
  expect(runGaps({ readers, ingests: both, queries: [...queries, timeout] })).toEqual([])
})

test("a system whose server didn't start is a gap, with the error", () => {
  const ingests = [ingest("timelake"), ingest("clickhouse", "error", "server: chmod: not permitted\nmore")]
  const queries = [query("timelake", "timelake"), query("timelake", "duckdb")]
  expect(runGaps({ readers, ingests, queries })).toEqual([
    { system: "clickhouse", reason: "server: chmod: not permitted" },
  ])
})

test("a system or a reader without one answer is a gap", () => {
  const queries = [query("timelake", "timelake"), query("timelake", "duckdb", "error", "no such file")]
  expect(runGaps({ readers, ingests: both, queries })).toEqual([
    { system: "timelake", reader: "duckdb", reason: "every query failed: no such file" },
    { system: "clickhouse", reason: "no query was run" },
  ])
})

test("a run in which no query was answered has a gap for every system", () => {
  const queries = [query("timelake", "timelake", "timeout"), query("clickhouse", "clickhouse", "error", "refused")]
  expect(runGaps({ readers, ingests: both, queries })).toEqual([
    { system: "timelake", reason: "every query failed: timeout" },
    { system: "clickhouse", reason: "every query failed: refused" },
  ])
})

test("a bulk load has no queries, and is judged by its ingests", () => {
  expect(runGaps({ readers, ingests: both, queries: [] })).toEqual([])
  expect(runGaps({ readers, ingests: [ingest("timelake")], queries: [] })).toEqual([
    { system: "clickhouse", reason: "no record of it" },
  ])
})

test("published results without an ingest have queries", () => {
  const queries = [query("clickhouse", "clickhouse")]
  expect(runGaps({ readers: { clickhouse: ["clickhouse"] }, ingests: [], queries })).toEqual([])
})
