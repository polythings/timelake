import Link from "next/link"
import type { ReactNode } from "react"

import { HAS_UNRELEASED, isReleased, RELEASE } from "@/lib/release"
import { REPO_URL } from "@/lib/site"

const LINK = "underline decoration-primary underline-offset-4 hover:text-foreground"

/** Above every docs page, as long as main has changes that the latest release doesn’t. */
export function ReleaseLine() {
  if (!HAS_UNRELEASED) return null
  return (
    <p className="mb-6 border-b pb-4 text-sm text-muted-foreground">
      These pages describe the development version. The latest release is{" "}
      <a href={`${REPO_URL}/releases/tag/v${RELEASE}`} className={LINK}>
        {RELEASE}
      </a>
      ; what it doesn’t have yet is listed under{" "}
      <Link href="/docs/changelog#unreleased" className={LINK}>
        Unreleased
      </Link>{" "}
      in the changelog.
    </p>
  )
}

/** Text about something that comes with `version`: it’s gone once that is released. */
export function Until({ version, children }: { version: string; children: ReactNode }) {
  return isReleased(version, RELEASE) ? null : children
}
