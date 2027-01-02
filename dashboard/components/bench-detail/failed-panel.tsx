import { Panel } from "@/components/ranking-card"
import { TimeoutsInDoubt } from "@/components/too-long"
import { CHECKPOINTS, type Failure, type Missing } from "@/lib/benchmarks"

export const FAILED_TITLE = "Failed or timed out"

/** Systems without any result and why, then the queries that failed or timed out, by reader. */
export function FailedPanel({ missing, failed }: { missing: Missing[]; failed: Failure[] }) {
  const limit = failed.find((f) => f.limit)?.limit
  const byEngine = Map.groupBy(failed, (f) => f.engine)
  return (
    <Panel title="Per reader">
      <ul className="flex flex-col divide-y">
        {missing.map(({ name, reason }) => (
          <li key={name} className="grid gap-x-4 gap-y-1 py-2 sm:grid-cols-[14rem_3rem_minmax(0,1fr)]">
            <span className="text-sm">{name}</span>
            <span className="font-mono text-xs text-muted-foreground sm:text-right">all</span>
            <span className="text-xs break-words text-muted-foreground">No results in this run: {reason}</span>
          </li>
        ))}
        {[...byEngine]
          .filter(([engine]) => !missing.some((m) => m.name === engine))
          .map(([engine, fs]) => (
            <li key={engine} className="grid gap-x-4 gap-y-1 py-2 sm:grid-cols-[14rem_3rem_minmax(0,1fr)]">
              <span className="text-sm">{engine}</span>
              <span className="font-mono text-xs text-muted-foreground tabular-nums sm:text-right">{fs.length}</span>
              <span className="text-xs text-muted-foreground">
                {fs.map((f) => `${f.query} (${(CHECKPOINTS[f.checkpoint] ?? f.checkpoint).toLowerCase()})`).join(", ")}
              </span>
            </li>
          ))}
      </ul>
      {limit && (
        <p className="mt-2 text-xs text-muted-foreground">
          A query times out if its first run and its repeats together take more than {limit} s. The limit is the same
          for every system.
        </p>
      )}
      <TimeoutsInDoubt names={failed.flatMap((f) => (f.doubtful ? [f.engine] : []))} />
    </Panel>
  )
}
