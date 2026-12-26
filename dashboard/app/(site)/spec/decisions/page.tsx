import type { Metadata } from "next"
import Link from "next/link"

import { PageTitle } from "@/components/page-title"
import { SpecAside } from "@/components/spec/spec-page"
import { SpecSidebar } from "@/components/spec/spec-sidebar"
import { DecisionBadge } from "@/components/spec/status-badge"
import { REPO_URL } from "@/lib/site"
import { DECISIONS } from "@/lib/specs"

export const metadata: Metadata = {
  title: "Decision records",
  description: "Why ideas for Timelake were accepted, rejected, or put off, and what was measured.",
}

const LINK = "underline underline-offset-4 hover:text-foreground"

/** Every decision record, newest first. */
export default function DecisionsPage() {
  return (
    <div className="mx-auto flex max-w-6xl gap-10 px-4 py-10">
      <SpecAside>
        <SpecSidebar />
      </SpecAside>
      <div className="min-w-0 flex-1 space-y-8">
        <header className="max-w-3xl space-y-3">
          <PageTitle>Decision records</PageTitle>
          <p className="text-muted-foreground">
            Why ideas were accepted, rejected, or put off, and what was measured. A record explains a decision, it
            doesn&apos;t bind: if you have a reason to doubt one, measure again and write a new one. The{" "}
            <a className={LINK} href={`${REPO_URL}/blob/main/spec/decisions/README.md`}>
              rules
            </a>{" "}
            are on GitHub.
          </p>
        </header>
        <ul className="divide-y border-y">
          {DECISIONS.toReversed().map((d) => (
            <li key={d.slug} className="space-y-2 py-4">
              <div className="flex flex-wrap items-center gap-x-3 gap-y-1 text-sm text-muted-foreground tabular-nums">
                <DecisionBadge decision={d} />
                <span>{d.decided}</span>
                <span>Confidence: {d.confidence}</span>
              </div>
              <Link href={`/spec/decisions/${d.slug}`} className="block font-medium underline-offset-4 hover:underline">
                {d.number}. {d.title}
              </Link>
              <p className="line-clamp-3 text-sm text-muted-foreground">{d.summary.replaceAll("`", "")}</p>
            </li>
          ))}
        </ul>
      </div>
    </div>
  )
}
