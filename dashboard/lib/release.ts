/** The latest release, and whether main has changes that it doesn’t. */
export type Release = { version: string; pending: boolean }

/** Reads it from Cargo.toml, whose version a release sets, and CHANGELOG.md, whose Unreleased section it empties. */
export function parseRelease(cargo: string, changelog: string): Release {
  const version = /^version = "(\d+\.\d+\.\d+)"$/m.exec(cargo)?.[1]
  const unreleased = /^## Unreleased$([\s\S]*?)^## \d/m.exec(changelog)?.[1]
  if (version === undefined) throw new Error("Cargo.toml has no version")
  if (unreleased === undefined) throw new Error("CHANGELOG.md has no Unreleased section before the releases")
  return { version, pending: /^- /m.test(unreleased) }
}

/** Whether `version` is out, given the latest release. */
export function isReleased(version: string, latest: string): boolean {
  return latest.localeCompare(version, "en", { numeric: true }) >= 0
}

/** Both are set by next.config.ts when the site is built. */
export const RELEASE = process.env.TIMELAKE_RELEASE ?? ""
export const HAS_UNRELEASED = process.env.TIMELAKE_UNRELEASED === "true"
