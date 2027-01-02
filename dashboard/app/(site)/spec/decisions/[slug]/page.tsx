import { ArrowUpRight } from "lucide-react"
import type { Metadata } from "next"
import Link from "next/link"
import { notFound } from "next/navigation"
import { Suspense } from "react"

import { BackLink } from "@/components/back-link"
import { SpecAside } from "@/components/spec/spec-page"
import { SpecSidebar } from "@/components/spec/spec-sidebar"
import { DecisionBadge } from "@/components/spec/status-badge"
import { REPO_URL } from "@/lib/site"
import { DECISION_PAGES } from "@/lib/spec-pages"
import { decisionByNumber, DECISIONS, RAW_DATA_LABEL, specByNumber } from "@/lib/specs"

type Props = { params: Promise<{ slug: string }> }

const LINK = "underline underline-offset-4 hover:text-foreground"

export function generateStaticParams() {
  return Object.keys(DECISION_PAGES).map((slug) => ({ slug }))
}

export async function generateMetadata({ params }: Props): Promise<Metadata> {
  const { slug } = await params
  const d = DECISIONS.find((x) => x.slug === slug)
  return d ? { title: d.title, description: d.summary } : { title: "Decision record" }
}

export default function DecisionPage({ params }: Props) {
  return (
    <div className="mx-auto flex max-w-6xl gap-10 px-4 py-10">
      <SpecAside>
        <SpecSidebar />
      </SpecAside>
      <Suspense fallback={<div className="h-96 flex-1 animate-pulse rounded-xl bg-muted" />}>
        <DecisionBody params={params} />
      </Suspense>
    </div>
  )
}

/** A record's header and its Markdown. */
async function DecisionBody({ params }: Props) {
  const { slug } = await params
  const load = DECISION_PAGES[slug]
  const d = DECISIONS.find((x) => x.slug === slug)
  if (!load || !d) notFound()
  const { default: Content } = await load()
  const specs = d.specs.map(specByNumber).filter((s) => s !== undefined)
  const newer = d.supersededBy === null ? undefined : decisionByNumber(d.supersededBy)
  return (
    <div className="min-w-0 flex-1 space-y-8">
      <header className="space-y-3">
        <BackLink href="/spec/decisions">Decision records</BackLink>
        <p className="text-sm text-muted-foreground">Decision {d.number}</p>
        <h1 className="text-3xl font-light tracking-tight">{d.title}</h1>
        <div className="flex flex-wrap items-center gap-x-3 gap-y-2 text-sm text-muted-foreground">
          <DecisionBadge decision={d} />
          <span className="tabular-nums">Decided {d.decided}</span>
          <a
            className="inline-flex items-center gap-0.5 hover:text-foreground"
            href={`${REPO_URL}/blob/main/spec/decisions/${d.slug}.md`}
          >
            View on GitHub
            <ArrowUpRight className="size-3.5" />
          </a>
        </div>
        {newer && (
          <p className="text-sm">
            Superseded by{" "}
            <Link className={LINK} href={`/spec/decisions/${newer.slug}`}>
              {newer.number}. {newer.title}
            </Link>
          </p>
        )}
        <dl className="grid gap-x-4 gap-y-1 text-sm text-muted-foreground sm:grid-cols-[6rem_1fr]">
          <dt className="font-medium text-foreground">Confidence</dt>
          <dd className="capitalize">{d.confidence}</dd>
          <dt className="font-medium text-foreground">Raw data</dt>
          <dd>{RAW_DATA_LABEL[d.rawData]}</dd>
          {specs.length > 0 && (
            <>
              <dt className="font-medium text-foreground">Specs</dt>
              <dd>
                {specs.map((s, i) => (
                  <span key={s.slug}>
                    {i > 0 && ", "}
                    <Link className={LINK} href={`/spec/${s.slug}`}>
                      {s.number}. {s.title}
                    </Link>
                  </span>
                ))}
              </dd>
            </>
          )}
        </dl>
      </header>
      <article className="prose-docs min-w-0">
        <Content />
      </article>
    </div>
  )
}
