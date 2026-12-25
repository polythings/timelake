import { expect, test } from "bun:test"
import { readFileSync } from "node:fs"

import { isReleased, parseRelease } from "../dashboard/lib/release.ts"

const CARGO = '[workspace.package]\nversion = "0.7.0"\n\n[workspace.dependencies]\narrow = { version = "58" }\n'

test("a release leaves nothing under Unreleased, and the next entry is a change again", () => {
  const after = "# Changelog\n\n## Unreleased\n\n## 0.7.0 – 2026-10-18\n\n### Added\n\n- Rollups.\n"
  expect(parseRelease(CARGO, after)).toEqual({ version: "0.7.0", pending: false })
  const next = after.replace("## Unreleased\n", "## Unreleased\n\n### Fixed\n\n- A bug.\n")
  expect(parseRelease(CARGO, next)).toEqual({ version: "0.7.0", pending: true })
})

test("files that say nothing about the release are an error", () => {
  expect(() => parseRelease("[workspace]\n", "## Unreleased\n\n## 0.7.0\n")).toThrow("Cargo.toml")
  expect(() => parseRelease(CARGO, "## 0.7.0\n")).toThrow("CHANGELOG.md")
})

test("the repository's files can be read", () => {
  const read = (name) => readFileSync(new URL(`../${name}`, import.meta.url), "utf8")
  expect(parseRelease(read("Cargo.toml"), read("CHANGELOG.md")).version).toMatch(/^\d+\.\d+\.\d+$/)
})

test("versions are compared by number", () => {
  expect(isReleased("0.7.0", "0.7.0")).toBe(true)
  expect(isReleased("0.8.0", "0.7.9")).toBe(false)
  expect(isReleased("0.8.0", "0.10.0")).toBe(true)
  expect(isReleased("0.8.0", "1.0.0")).toBe(true)
})
