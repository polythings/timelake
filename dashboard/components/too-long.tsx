import { CircleAlert } from "lucide-react"

import type { HistoryLine } from "@/components/bench-history"
import { MARKED_FROM, unsureOrder } from "@/lib/bench-faults"
import type { Rank } from "@/lib/bench-systems"
import type { HistoryPoint } from "@/lib/benchmarks"
import { formatTime } from "@/lib/format"
import { TOO_LONG_HREF } from "@/lib/site"

/** Names in a sentence: "A", "A and B", "A, B, and C". */
const list = (names: string[]) =>
  names.length < 3 ? names.join(" and ") : `${names.slice(0, -1).join(", ")}, and ${names.at(-1)}`

/** "up to 140 ms too high", or that it isn't measured. */
export const upTo = (seconds: number) =>
  Number.isFinite(seconds)
    ? `up to ${formatTime(seconds)} too high`
    : "too high by an amount that we haven't measured yet"

/** A muted note with the sign that the pages put before what limits a result. */
export function Caution({ children }: { children: React.ReactNode }) {
  return (
    <p className="flex items-start gap-1.5 text-xs text-muted-foreground">
      <CircleAlert className="mt-px size-3.5 shrink-0" aria-hidden />
      <span>{children}</span>
    </p>
  )
}

/** Links to what the faults are, on the timebench page. */
export function WhyTooLong() {
  return (
    <a href={TOO_LONG_HREF} className="underline underline-offset-4 hover:text-foreground">
      Why
    </a>
  )
}

/** Beside a time: by how much it is too high, or for a mean in how many of its queries. Nothing for less than 2 ms. */
export function TooLongMark({ row, queries }: { row: Rank; queries: number }) {
  if (!row.tooLong?.queries) return null
  return (
    <span className="font-mono text-[11px] text-muted-foreground tabular-nums">
      {queries > 1
        ? `${row.tooLong.queries} of ${queries} queries too high`
        : Number.isFinite(row.tooLong.upTo)
          ? upTo(row.tooLong.upTo)
          : "too high"}
    </span>
  )
}

/** Under a ranking of times: whom the harness's faults favour, how much the rows are too high, and which order that hides. */
export function TooLongNote({ rows }: { rows: Rank[] }) {
  const excesses = rows.flatMap((r) => r.tooLong?.upTo ?? [])
  if (excesses.length === 0) return null
  const marked = excesses.filter((s) => s >= MARKED_FROM)
  const rest = Math.max(0, ...excesses.filter((s) => s < MARKED_FROM))
  const pairs = unsureOrder(rows)
  const slower = [...new Set(pairs.map(([, b]) => b.label))]
  return (
    <Caution>
      The benchmark measured every reader but Timelake's own too long, which favours Timelake.{" "}
      {marked.length > 0 && `The marked times are ${upTo(Math.max(...marked))}${rest > 0 ? ", the others " : ". "}`}
      {rest > 0 &&
        `${marked.length > 0 ? "" : "Their times are "}up to ${formatTime(rest)}${marked.length > 0 ? "" : " too high"}. `}
      <WhyTooLong />.
      {slower.map((label) => {
        const others = pairs.flatMap(([a, b]) => (b.label === label ? [a.label] : []))
        return ` The order of ${list([label, ...others])} can't be told from this run.`
      })}
    </Caution>
  )
}

/** The first point with the clock of today after one with an older clock: from there on, the times cover something else. */
export const clockChanged = (points: HistoryPoint[]) =>
  points.find((p, i) => p.clock > (points[i - 1]?.clock ?? p.clock))

/** Under a chart of first runs over time: the lines whose points are too high, and from which run on they aren't. */
export function TooLongLines({ lines, points }: { lines: HistoryLine[]; points: HistoryPoint[] }) {
  const names = lines.filter((l) => points.some((p) => p.tooLong.includes(l.engine))).map((l) => l.label)
  const fixed = clockChanged(points)
  if (names.length === 0) return null
  return (
    <Caution>
      {fixed ? `Before the dashed line at ${fixed.date}, the benchmark` : "The benchmark"} measured {list(names)} too
      long, which favours Timelake.{" "}
      {fixed
        ? "A step down there comes from the benchmark, not from the system. "
        : `${names.length > 1 ? "These lines are" : "This line is"} too high. `}
      <WhyTooLong />.
    </Caution>
  )
}
