import { expect, test } from "bun:test"

import { newVersions, versionsUnder } from "../dashboard/lib/bench-versions.ts"

const run = (id, versions) => ({ id, versions })
const LINES = ["timelake+timelake", "lance+duckdb", "parquet+datafusion"]

test("a run has the programs whose version changed since the last run that names them", () => {
  const news = newVersions([
    run("a", { duckdb: "1.5.6", datafusion: "54.1", timelake: "0.6.0" }),
    run("b", { duckdb: "1.5.6", datafusion: "54.1.0", timelake: "0.7.0" }),
    run("c", { timelake: "0.7.0" }), // a run of Timelake alone
    run("d", { duckdb: "2.0.1", datafusion: "55.0.0", pylance: "15.0.0", pyarrow: "26.0.1" }),
    run("e", { duckdb: "2.0.1", datafusion: "55.0.0", pylance: "15.0.0", pyarrow: "27.0.0" }),
  ])
  expect(news.get("a")).toEqual([])
  expect(news.get("b")).toEqual([]) // the same version, written in two ways, and Timelake's own
  expect(news.get("c")).toEqual([])
  expect(news.get("d")).toEqual([
    { program: "duckdb", version: "2.0.1" },
    { program: "datafusion", version: "55.0.0" },
  ])
  expect(news.get("e")).toEqual([]) // PyArrow only holds the answers
})

test("a chart names the new versions that its lines rest on", () => {
  const points = [
    { run: "a", date: "2026-11-30", newVersions: [{ program: "clickhouse", version: "26.8" }] },
    {
      run: "b",
      date: "2026-12-28",
      newVersions: [
        { program: "pylance", version: "15.0.0" },
        { program: "datafusion", version: "55.0.0" },
      ],
    },
    { run: "c", date: "2027-01-04" },
  ]
  const named = (engines) => versionsUnder(engines, points).map((v) => [v.point.run, ...v.names])
  expect(named(LINES)).toEqual([["b", "Lance 15.0.0", "DataFusion 55.0.0"]])
  expect(named(["iceberg+duckdb", "clickhouse+clickhouse"])).toEqual([["a", "ClickHouse 26.8"]])
  expect(named(["timelake+timelake"])).toEqual([])
})
