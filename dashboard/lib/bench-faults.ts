/**
 * Times that faults of the harness made too long, from the list that the benchmark keeps with its results
 * (bench/results/faults.json; data/faults.json is its copy). The published numbers stay as they were measured: pages
 * mark the affected ones, and leave out what rests on them. Without other imports: its tests run it alone.
 */

/** Where a time was measured: as a query at a checkpoint, or by a probe while a system ingests. */
export type Phase = "query" | "live"

/** How much too long, in milliseconds: for answers of up to so many values (rows times columns), at most so much. */
export type Step = [values: number, ms: number]

/** How much too long at most, where that grows with the answer: some milliseconds, and more for every 1,000 values. */
export type Rate = { ms: number; per_1000_values: number; up_to_values: number }

/** Which results have a fault, and how much too long they are at most. */
export type Affected = {
  phase: Phase
  /** A workload, or `*` for all. */
  workload: string
  reader: string[]
  query: string[]
  /** By machine: one number, or by the answer's size. A machine or a size that isn't there isn't measured. */
  up_to_ms: Record<string, number | Step[] | Rate>
}

/** A fault, and the results that have it. */
export type Fault = {
  id: string
  issue: number
  /** The first day of the runs that have it. */
  from: string
  /** The clock of the runs that don't have it any more (`clock` in a run's header, timebench's `CLOCK`). */
  fixed: number
  /** Whether it concerns every run of a query, or only the first in a process. */
  runs: "first" | "every"
  /** The first of them that fits a result counts. */
  affected: Affected[]
  /** Whose queries ran into the time limit although the system may answer them: the harness asked in a way that hangs. */
  timeouts?: { workload: string; reader: string[] }[]
}

/** What it needs of a run's header, and of a query. */
type Header = { started: string; workload: string; machine: string; clock?: number }
type Query = {
  system: string
  reader: string
  query: string
  rows?: number | null
  sums?: (number | null)[] | null
  /** Modules that this query's process loaded while the clock ran: none since the faults were fixed. */
  loaded_while_timed?: string[]
}

/** Whether a run can have a fault: it's from its first day or later, and from before its fix. */
export const hasFault = (fault: Pick<Fault, "from" | "fixed">, header: Pick<Header, "started" | "clock">) =>
  header.started >= fault.from && (header.clock ?? 1) < fault.fixed

/** Stands for every workload, or every query of a workload. */
export const EVERY = "*"

/** Seconds that a query's times are too long at most, of a first run and of a repeat. Infinite: not measured yet. */
export type Excess = { first: number; repeat: number }

const matches = (names: string[], name: string) => names.includes(EVERY) || names.includes(name)

/** How many milliseconds a fault adds at most to an answer of `values` values on a machine. */
function atMost(upTo: Affected["up_to_ms"][string] | undefined, values: number): number {
  if (typeof upTo === "number") return upTo
  if (upTo === undefined) return Number.POSITIVE_INFINITY
  if (Array.isArray(upTo)) return upTo.find(([most]) => values <= most)?.[1] ?? Number.POSITIVE_INFINITY
  return values <= upTo.up_to_values ? upTo.ms + (values / 1000) * upTo.per_1000_values : Number.POSITIVE_INFINITY
}

/**
 * How many seconds too long a query's times are at most: 0 where no fault of the list concerns it, infinite where it
 * isn't measured, or where the answer's size isn't known and the fault depends on it.
 */
export function excess(faults: Fault[], header: Header, q: Query, phase: Phase = "query"): Excess {
  const values = q.rows != null && q.sums ? q.rows * q.sums.length : Number.POSITIVE_INFINITY
  const seconds = (runs: Fault["runs"]) =>
    faults
      .filter((f) => f.runs === runs && hasFault(f, header))
      .flatMap(
        (f) =>
          f.affected.find(
            (a) =>
              a.phase === phase &&
              matches([a.workload], header.workload) &&
              matches(a.query, q.query) &&
              a.reader.includes(`${q.system}+${q.reader}`),
          ) ?? [],
      )
      .reduce((sum, a) => sum + atMost(a.up_to_ms[header.machine], values), 0) / 1000
  const repeat = seconds("every")
  return { first: q.loaded_while_timed ? Number.POSITIVE_INFINITY : seconds("first") + repeat, repeat }
}

/**
 * Whether a query, or one of several clients, got no answer in time (or was skipped because the query hadn't before), and
 * the harness may have been the reason. A query that the system refused isn't one.
 */
export function timeoutInDoubt(
  faults: Fault[],
  header: Header,
  q: { system: string; reader: string; status?: string; error?: string },
): boolean {
  if (q.status !== "timeout" && !/^(client )?timed out/.test(q.error ?? "")) return false
  return faults
    .filter((f) => hasFault(f, header))
    .flatMap((f) => f.timeouts ?? [])
    .some((t) => matches([t.workload], header.workload) && t.reader.includes(`${q.system}+${q.reader}`))
}

/**
 * The least that a first run can have taken: without the excess, but not less than the best repeat without its own,
 * since a first run does all that a repeat does.
 */
export function leastFirstRun([first, ...repeats]: [number, ...number[]], x: Excess): number {
  const repeat = repeats.length > 0 ? Math.min(...repeats) - x.repeat : 0
  return Math.min(first, Math.max(first - x.first, repeat, 0))
}

/** From how many seconds on a time is marked as too long; what is less is said once for all. */
export const MARKED_FROM = 0.002

/** How many of a value's queries are marked, and by how many seconds each is too long at most. */
export type TooLong = { queries: number; upTo: number }

/** Sums up the excess of a value's queries; undefined if none of them is too long. */
export function tooLong(excesses: number[]): TooLong | undefined {
  const upTo = Math.max(0, ...excesses)
  return upTo > 0 ? { queries: excesses.filter((s) => s >= MARKED_FROM).length, upTo } : undefined
}

/** A row of a ranking whose value may be too high: the right one is between `low` and `value`. */
type Between = { key: string; label: string; value: number; low?: number; wrong?: number }

/** Pairs of rows whose order the ranking can't tell: with its right value, the second could come before the first. */
export function unsureOrder<R extends Between>(rows: R[]): [R, R][] {
  const right = rows.filter((r) => !r.wrong)
  return right.flatMap((slower, i) =>
    right
      .slice(0, i)
      .flatMap((faster): [R, R][] => ((slower.low ?? slower.value) < faster.value ? [[faster, slower]] : [])),
  )
}

/** How many times worse than the best a row is, as it's shown; null where the rows' faults could change that number. */
export function shownRatio(row: Between, best: Between, show: (ratio: number) => string): string | null {
  const ratio = show(row.value / best.value)
  const least = show((row.low ?? row.value) / best.value)
  const most = show(row.value / (best.low ?? best.value))
  return ratio === least && ratio === most ? ratio : null
}
