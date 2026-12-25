/** Which systems a benchmark run was meant to have and has no results for. Without imports: the workflow runs it, too. */

/** What this needs of a run: its readers by system, and its records of ingests and queries. */
type Results = {
  readers: Record<string, string[]>
  ingests: { system: string; status: string; error?: string | undefined }[]
  queries: { system: string; reader: string; status: string; error?: string | undefined }[]
}

/** A system without any result in a run, or one of its readers, and why. */
export type Gap = { system: string; reader?: string; reason: string }

/** The first line of an error. */
const firstLine = (error: string | undefined) => error?.split("\n")[0]

/**
 * The systems of a run without results: their ingest failed or isn't there, or no query of any reader was answered. Of
 * the other systems, the readers that answered no query. A run without queries (a bulk load) is judged by its ingests.
 */
export function runGaps({ readers, ingests, queries }: Results): Gap[] {
  const isBulk = queries.length === 0
  const answered = queries.filter((q) => q.status === "ok")
  return Object.entries(readers).flatMap(([system, names]): Gap[] => {
    const ingest = ingests.find((p) => p.system === system)
    if (ingest && ingest.status !== "ok") return [{ system, reason: firstLine(ingest.error) ?? ingest.status }]
    if (isBulk) return ingest ? [] : [{ system, reason: "no record of it" }]
    const silent = names.filter((name) => !answered.some((q) => q.system === system && q.reader === name))
    const why = (name?: string) => {
      const failed = queries.find((q) => q.system === system && (name === undefined || q.reader === name))
      return failed ? `every query failed: ${firstLine(failed.error) ?? failed.status}` : "no query was run"
    }
    if (silent.length === names.length) return [{ system, reason: why() }]
    return silent.map((reader) => ({ system, reader, reason: why(reader) }))
  })
}
