import { CircleAlert } from "lucide-react"

import type { HistoryLine } from "@/components/bench-history"
import { MARKED_FROM, unsureOrder } from "@/lib/bench-faults"
import type { Rank } from "@/lib/bench-systems"
import { versionsUnder } from "@/lib/bench-versions"
import type { HistoryPoint } from "@/lib/benchmarks"
import { formatTime } from "@/lib/format"
import { CLOCK_EFFECT_HREF, TOO_LONG_HREF, WHAT_IS_TIMED_HREF } from "@/lib/site"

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

/** Under the systems that timed out: whose timeouts may come from how the benchmark asked. */
export function TimeoutsInDoubt({ names }: { names: string[] }) {
  if (names.length === 0) return null
  return (
    <Caution>
      {list([...new Set(names)])} may have run into the time limit because of how the benchmark asked, which favours
      Timelake. <WhyTooLong />.
    </Caution>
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

/**
 * Beside Timelake's time: how much more it would be in Python, where the others are timed. Nothing where that is less
 * than a hundredth of it.
 */
export function MorePythonMark({ row }: { row: Rank }) {
  if (!row.morePython || row.value > 100 * row.morePython) return null
  return (
    <a
      href={WHAT_IS_TIMED_HREF}
      title="Timelake ran in its command line, and the others in Python."
      className="font-mono text-[11px] text-muted-foreground underline decoration-dotted underline-offset-4 hover:text-foreground"
    >
      about {formatTime(row.morePython)} more in Python
    </a>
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

/**
 * Under a chart of first runs over time: the lines whose points are too high, from which run on they aren't, and that
 * run's new versions, whose effect the chart can't tell from the clock's.
 */
export function TooLongLines({ lines, points }: { lines: HistoryLine[]; points: HistoryPoint[] }) {
  const names = lines.filter((l) => points.some((p) => p.tooLong.includes(l.engine))).map((l) => l.label)
  const fixed = clockChanged(points)
  if (names.length === 0 && !fixed) return null
  const engines = lines.map((l) => l.engine)
  const also = fixed ? versionsUnder(engines, [fixed]).flatMap((v) => v.names) : []
  return (
    <Caution>
      {names.length === 0
        ? `At the dashed line, ${fixed?.date}, the benchmark's clock changed, which makes a difference of less than ${formatTime(MARKED_FROM)} for these lines. `
        : `${fixed ? `Before the dashed line at ${fixed.date}, the benchmark` : "The benchmark"} measured ${list(names)} too long, which favours Timelake. `}
      {names.length > 0 &&
        (fixed
          ? "A step down there comes from the benchmark, not from the system. "
          : `${names.length > 1 ? "These lines are" : "This line is"} too high. `)}
      {also.length > 0 &&
        `The same run is the first with ${list(also)}. In the lines that use ${also.length > 1 ? "them" : "it"}, a step up or down can come from that as well. `}
      {fixed && (
        <>
          <a href={CLOCK_EFFECT_HREF} className="underline underline-offset-4 hover:text-foreground">
            What the clock changes by itself
          </a>
          .{" "}
        </>
      )}
      <WhyTooLong />.
    </Caution>
  )
}

/** Under a chart of times over time: the runs with a new version of a program that its lines rest on. */
export function NewVersions({ lines, points }: { lines: HistoryLine[]; points: HistoryPoint[] }) {
  const news = versionsUnder(
    lines.map((l) => l.engine),
    points,
  )
  if (news.length === 0) return null
  return (
    <p className="text-xs text-muted-foreground">
      New versions of other programs: {news.map((n) => `${list(n.names)} since ${n.point.date}`).join("; ")}.
    </p>
  )
}
