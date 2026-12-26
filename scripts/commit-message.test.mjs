import { expect, test } from "bun:test"
import { spawnSync } from "node:child_process"
import { readFileSync } from "node:fs"
import { fileURLToPath } from "node:url"

import { checkMessage, checkTitle, SCOPES, TYPES } from "./commit-message.mjs"

const read = (name) => readFileSync(new URL(`../${name}`, import.meta.url), "utf8")

test("titles with a type, and maybe a scope and a `!`", () => {
  for (const title of [
    "fix(engine): a late version hint doesn't replace a newer one (#588)",
    "feat(ingest)!: rename a setting",
    "feat!: drop format 0.2",
    "docs: a page: with a colon",
  ])
    expect(checkTitle(title)).toBeNull()
})

test("titles that don't follow the convention", () => {
  for (const title of ["", "Engine: faster", "Fix a bug", "fix(engine):faster", "fix (engine): faster", "fix: "])
    expect(checkTitle(title)).not.toBeNull()
  expect(checkTitle("feature: rollups")).toContain("the type is one of")
  expect(checkTitle("Fix: rollups")).toContain("the type is one of")
  expect(checkTitle("fix(storage): rollups")).toContain("the scope is one of")
  expect(checkTitle("fix(): rollups")).toContain("the scope is one of")
})

test("a title can't be one of git's own subjects, but a commit on a branch can", () => {
  for (const subject of [
    "Merge remote-tracking branch 'origin/main' into rollups",
    'Revert "feat(engine): rollups"',
    'Reapply "feat(engine): rollups"',
    "fixup! feat(engine): rollups",
    "squash! feat(engine): rollups",
    "amend! feat(engine): rollups",
  ]) {
    expect(checkMessage(`${subject}\n`)).toBeNull()
    expect(checkTitle(subject)).not.toBeNull()
  }
})

test("a commit message is read as git leaves it", () => {
  expect(checkMessage("\nfix(cli): a flag\n# Please enter the commit message\n")).toBeNull()
  expect(checkMessage("feat(cli): a flag\n\nWhy.\n\nBREAKING CHANGE: the old flag is gone\n")).toBeNull()
  expect(checkMessage("fix(cli): a flag\nWhy.\n")).toContain("blank line")
  expect(checkMessage("CLI: a flag\n")).not.toBeNull()
  expect(checkMessage("\n# Please enter the commit message\n")).toBeNull()
})

test("the title comes from the environment, and nothing in it is run", () => {
  const run = (title) =>
    spawnSync(process.execPath, [fileURLToPath(new URL("commit-message.mjs", import.meta.url))], {
      env: { ...process.env, PR_TITLE: title },
      encoding: "utf8",
    })
  expect(run("fix(cli): a `flag` with $(quotes)").status).toBe(0)
  const bad = run("$(echo run)\n::error::run")
  expect(bad.status).toBe(1)
  expect(bad.stderr).toContain(String.raw`"$(echo run)\n::error::run"`)
})

test("CONTRIBUTING.md has the types and scopes, and what the repository writes by itself passes", () => {
  const guide = read("CONTRIBUTING.md")
  for (const name of [...TYPES, ...SCOPES]) expect(guide).toContain(`| \`${name}\` |`)
  const weekly = read(".github/workflows/bench-weekly.yml")
  const titles = [...weekly.matchAll(/(?:commit -m|--title) "([^"]+)"/g)].map((match) => match[1])
  expect(titles).toHaveLength(2)
  const release = /"commit", "-m", f"([^"]+)"/.exec(read("scripts/release.py"))
  for (const title of [...titles, release?.[1]]) expect(checkTitle(title ?? "")).toBeNull()
  // Dependabot puts a colon after a prefix that ends with a parenthesis.
  const dependabot = read(".github/dependabot.yml")
  const prefixes = [...dependabot.matchAll(/commit-message: \{ prefix: "([^"]+)" \}/g)].map((match) => match[1])
  expect(prefixes).toHaveLength(dependabot.match(/- package-ecosystem:/g)?.length ?? 0)
  for (const prefix of prefixes) expect(checkTitle(`${prefix}: Bump zod from 4.0.0 to 4.0.1`)).toBeNull()
})
