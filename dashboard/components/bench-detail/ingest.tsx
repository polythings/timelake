import { BenchCards } from "@/components/bench-cards"
import { NumberCell, SystemRow, SystemTable } from "@/components/bench-detail/system-table"
import { TableCell } from "@/components/ui/table"
import { SYSTEM_INFO } from "@/lib/bench-systems"
import { type PhaseRecord, type Run, s3TablesDelay } from "@/lib/benchmarks"
import { formatBytes, formatDuration, formatMs, formatNumber, orDash } from "@/lib/format"

/** A run's ingest: load and commit rankings, the requests one query takes, and the per-system table. */
export function IngestContent({ run }: { run: Run }) {
  const delay = s3TablesDelay(run)
  return (
    <>
      <BenchCards run={run} queries={false} />
      <IngestPanel run={run} />
      {delay && (
        <p className="text-sm text-muted-foreground">
          S3 Tables compacted {formatNumber(delay[0], 1)}–{formatNumber(delay[1], 1)} hours after ingest; until then its
          readers see the &quot;right after ingest&quot; numbers.
        </p>
      )}
    </>
  )
}

/** The machine's CPU time over ingest and maintenance; undefined where the run didn't record it for one of them. */
function cpuSeconds(ingest: PhaseRecord, maintain?: PhaseRecord) {
  const phases = maintain ? [ingest.machine_cpu_s, maintain.machine_cpu_s] : [ingest.machine_cpu_s]
  return phases.reduce((sum, s) => (sum == null || s == null ? undefined : sum + s), 0)
}

/** Each system's ingest and maintenance: time committing, commit latency, files and storage after maintenance. */
function IngestPanel({ run }: { run: Run }) {
  const ingest = run.phases.filter((p) => p.kind === "ingest")
  if (ingest.length === 0) return null
  const maintain = new Map(run.phases.filter((p) => p.kind === "maintain").map((p) => [p.system, p]))
  // A staged stream (history in bulk, then a live day): commit times are the live day's.
  const staged = ingest.some((p) => p.stages)
  // Older runs didn't record it.
  const expiring = run.phases.some((p) => p.expiring_bytes != null)
  const current = run.phases.some((p) => p.current_data_bytes != null)
  const catalogs = run.phases.some((p) => p.catalog_bytes != null)
  const cpu = run.phases.some((p) => p.machine_cpu_s != null)
  const extra = [current, expiring, catalogs, cpu].filter(Boolean).length
  return (
    <SystemTable
      title="Per system"
      note={
        <>
          Committing is the time spent in all commits together
          {staged ? "; commit times are the live day's, a 5-minute window per commit" : ""}. Storage is all files after
          maintenance, counting replaced files still waiting for cleanup, and the files of old snapshots that a system
          keeps.
          {current &&
            " Current data is the data files of the tables' newest version alone, so that systems that keep more history compare. In the tuned form, Timelake's have its rollups."}
          {expiring &&
            " Deleted later is how much of it, at least, the system deletes by itself, without another command. Timelake keeps replaced files for an hour for running queries, and deletes them with the next expiry after that. Files that stay until someone cleans up aren't counted. Runs before 2026-12-25 don't have this number, and leave such files out of ClickHouse's storage."}
          {catalogs && " In the catalog is how much of the storage is in the database that keeps a system's metadata."}
          {cpu &&
            " CPU is what all processors worked during ingest and maintenance, with a catalog's server and the readers that query meanwhile."}
        </>
      }
      columns={[
        "Committing",
        "Commit p50",
        ...(staged ? [] : ["Commit p95"]),
        "Maintenance",
        "Files",
        "Storage",
        ...(current ? ["Current data"] : []),
        ...(expiring ? ["Deleted later"] : []),
        ...(catalogs ? ["In the catalog"] : []),
        ...(cpu ? ["CPU"] : []),
      ]}
    >
      {ingest.map((p) => {
        const m = maintain.get(p.system)
        const after = m ?? p
        if (p.status !== "ok")
          return (
            <SystemRow key={p.system} system={p.system} systems={run.header.systems} plain>
              <TableCell
                colSpan={(staged ? 5 : 6) + extra}
                className="min-w-56 whitespace-normal text-muted-foreground"
              >
                Load failed: {p.error?.split("\n")[0] ?? p.status}
              </TableCell>
            </SystemRow>
          )
        return (
          <SystemRow key={p.system} system={p.system} systems={run.header.systems}>
            <NumberCell>{orDash(p.commit_seconds ?? p.seconds, formatDuration)}</NumberCell>
            <NumberCell>{orDash(staged ? p.stages?.live?.commit_ms_p50 : p.commit_ms_p50, formatMs)}</NumberCell>
            {!staged && <NumberCell>{orDash(p.commit_ms_p95, formatMs)}</NumberCell>}
            <NumberCell>
              {SYSTEM_INFO[p.system]?.maintains === "managed" ? "managed" : orDash(m?.seconds, formatDuration)}
            </NumberCell>
            <NumberCell>{orDash(after.data_files, formatNumber)}</NumberCell>
            <NumberCell>{orDash(after.bytes, formatBytes)}</NumberCell>
            {current && <NumberCell>{orDash(after.current_data_bytes, formatBytes)}</NumberCell>}
            {expiring && <NumberCell>{orDash(after.expiring_bytes, formatBytes)}</NumberCell>}
            {catalogs && <NumberCell>{orDash(after.catalog_bytes, formatBytes)}</NumberCell>}
            {cpu && <NumberCell>{orDash(cpuSeconds(p, m), formatDuration)}</NumberCell>}
          </SystemRow>
        )
      })}
    </SystemTable>
  )
}
