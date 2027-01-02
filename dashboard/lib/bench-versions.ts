/**
 * New versions of the programs that a chart's lines rest on: a step in a line can come from them, and not from the
 * system or from the benchmark. Without other imports: its tests run it alone.
 */

/** A program with a new version in a run. */
export type NewVersion = { program: string; version: string }

/** A run's versions, and what a chart shows of the run. */
type Point = { run: string; date: string; newVersions?: NewVersion[] }

/** By its name in a run's `versions`: what a program is called, and which lines rest on it. */
const PROGRAMS: Record<string, { label: string; reads: (system: string, reader: string) => boolean }> = {
  duckdb: { label: "DuckDB", reads: (_, reader) => reader === "duckdb" },
  datafusion: { label: "DataFusion", reads: (_, reader) => reader === "datafusion" },
  pylance: { label: "Lance", reads: (system) => system === "lance" },
  deltalake: { label: "Delta Lake (delta-rs)", reads: (system) => system === "delta" },
  paimon: { label: "Paimon", reads: (system) => system === "paimon" },
  hudi: { label: "Hudi", reads: (system) => system === "hudi" },
  ducklake: { label: "DuckLake", reads: (system) => system.startsWith("ducklake") },
  timescaledb: { label: "TimescaleDB", reads: (system) => system === "timescaledb" },
  clickhouse: { label: "ClickHouse", reads: (system) => system === "clickhouse" },
  questdb: { label: "QuestDB", reads: (system) => system === "questdb" },
  cassandra: { label: "Cassandra", reads: (system) => system === "cassandra" },
  iotdb: { label: "IoTDB", reads: (system) => system === "iotdb" },
  influxdb3: { label: "InfluxDB", reads: (system) => system === "influxdb3" },
}

/** Whether two versions are the same: early runs wrote "54.1" for 54.1.0. */
const same = (a: string, b: string) => a === b || `${a}.0` === b || a === `${b}.0`

/** What each run has newer than the runs before it, by run; `runs` are in order of time. */
export function newVersions(runs: { id: string; versions: Record<string, string> }[]): Map<string, NewVersion[]> {
  const last: Record<string, string> = {}
  return new Map(
    runs.map(({ id, versions }) => {
      const changed = Object.keys(PROGRAMS).flatMap((program) => {
        const version = versions[program]
        const before = last[program]
        if (!version) return []
        last[program] = version
        return before && !same(before, version) ? [{ program, version }] : []
      })
      return [id, changed]
    }),
  )
}

/** The new versions that a chart's lines rest on ("system+reader"), by run, in words: "DuckDB 2.0.1". */
export function versionsUnder<P extends Point>(engines: string[], points: P[]): { point: P; names: string[] }[] {
  const pairs = engines.map((e) => e.split("+"))
  return points.flatMap((point) => {
    const names = (point.newVersions ?? []).flatMap(({ program, version }) => {
      const known = PROGRAMS[program]
      return known && pairs.some(([system = "", reader = ""]) => known.reads(system, reader))
        ? [`${known.label} ${version}`]
        : []
    })
    return names.length > 0 ? [{ point, names }] : []
  })
}
