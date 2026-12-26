// Checks a commit's subject, or a pull request's title, against Conventional Commits 1.0.0
// (https://www.conventionalcommits.org/en/v1.0.0/) with the types and scopes in CONTRIBUTING.md, "Commits".
//
//   bun scripts/commit-message.mjs .git/COMMIT_EDITMSG       # the commit-msg hook
//   PR_TITLE='fix(cli): …' bun scripts/commit-message.mjs    # CI (.github/workflows/pr-title.yml)
import { readFileSync } from "node:fs"

export const TYPES = ["feat", "fix", "perf", "refactor", "docs", "test", "build", "ci", "chore", "revert"]

export const SCOPES = [
  "engine",
  "format",
  "cli",
  "python",
  "wasm",
  "client",
  "ingest",
  "catalog",
  "service",
  "site",
  "bench",
  "spec",
  "deps",
  "release",
]

const SUBJECT = /^(?<type>[^\s():!]+)(?:\((?<scope>[^()]*)\))?!?: (?<description>\S.*)$/

/** What git writes by itself. These stay on branches: only a pull request's title reaches main. */
const FROM_GIT = /^(Merge |Revert "|Reapply "|(fixup|squash|amend)! )/

/** What is wrong with a pull request's title, or null. */
export function checkTitle(title) {
  const match = SUBJECT.exec(title)
  if (!match) return "it isn't `type(scope): description`, or `type: description`"
  const { type, scope } = match.groups
  if (!TYPES.includes(type)) return `the type is one of ${TYPES.join(", ")}`
  if (scope !== undefined && !SCOPES.includes(scope)) return `the scope is one of ${SCOPES.join(", ")}, or left out`
  return null
}

/** What is wrong with a commit message as git hands it to the hook, comments included, or null. */
export function checkMessage(message) {
  const lines = message.split(/\r?\n/)
  const first = lines.findIndex((line) => line.trim() !== "" && !line.startsWith("#"))
  if (first === -1) return null // git refuses an empty message itself
  if (FROM_GIT.test(lines[first])) return null
  const next = lines[first + 1] ?? ""
  if (next.trim() !== "" && !next.startsWith("#")) return "a blank line has to follow the first line"
  return checkTitle(lines[first])
}

if (import.meta.main) {
  const file = process.argv[2]
  const title = process.env.PR_TITLE ?? ""
  const problem = file ? checkMessage(readFileSync(file, "utf8")) : checkTitle(title)
  if (problem) {
    console.error(`${file ? "The commit message" : `The title ${JSON.stringify(title)}`} can't be used: ${problem}.`)
    console.error("Examples: `fix(engine): keep the newest version hint`, `feat(cli)!: a flag has another name`.")
    console.error('See CONTRIBUTING.md, "Commits".')
    process.exit(1)
  }
}
