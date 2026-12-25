/**
 * Prints, in Markdown, which systems the given run files (../bench/results/runs) were meant to have and have no
 * results for, and why. Nothing if there are none. The weekly benchmark's workflow puts it into its pull request.
 *
 *   bun dashboard/scripts/run-gaps.ts bench/results/runs/<run>.jsonl ...
 */
import { readFile } from "node:fs/promises"
import path from "node:path"

import { runGaps } from "../lib/run-gaps.ts"

const lines: string[] = []
for (const file of process.argv.slice(2)) {
  const records = (await readFile(file, "utf8"))
    .split("\n")
    .filter((line) => line.trim())
    .map((line) => JSON.parse(line))
  const of = (kind: string) => records.filter((r) => r.kind === kind)
  for (const gap of runGaps({ readers: records[0].readers, ingests: of("ingest"), queries: of("query") }))
    lines.push(
      // Double backticks: an error can have single ones.
      `- \`${path.basename(file, ".jsonl")}\`: ${gap.system}${gap.reader ? ` with ${gap.reader}` : ""}, \`\` ${gap.reason} \`\``,
    )
}
if (lines.length > 0) console.log(["**Systems without results:**", "", ...lines].join("\n"))
