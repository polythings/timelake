import { ArrowUpRight } from "lucide-react"
import type { Metadata } from "next"
import Link from "next/link"

import { BackLink } from "@/components/back-link"
import { Badge } from "@/components/ui/badge"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { type Affected, EVERY, type Fault, type Phase } from "@/lib/bench-faults"
import { READERS, SYSTEM_INFO, engineLabel, systemLabel, systemOf } from "@/lib/bench-systems"
import { BENCHMARKS, type Status } from "@/lib/benchmark-catalog"
import { FAULTS, REFERENCE } from "@/lib/benchmarks"
import { formatCompact, formatTime } from "@/lib/format"
import { REPO_URL } from "@/lib/site"

export const metadata: Metadata = {
  title: "timebench",
  description: "How every benchmark on this site is run: workloads, systems, measurements, and history.",
}

const STATUS: Record<Status, { label: string; variant: "default" | "secondary" | "outline" }> = {
  running: { label: "Running", variant: "default" },
  planned: { label: "Planned", variant: "secondary" },
  "not planned": { label: "Not planned", variant: "outline" },
}

/** The machine of the weekly runs. */
const BENCH_MACHINE = "c8gd.2xlarge"

function H2({ id, children }: { id?: string; children: React.ReactNode }) {
  return (
    <h2 id={id} className="scroll-mt-20 text-xl font-semibold tracking-tight">
      {children}
    </h2>
  )
}

/** What a fault does, by its id in the list that the benchmark keeps. */
const FAULT_TEXT: Record<string, { title: string; text: string }> = {
  "import-while-timed": {
    title: "A library was loaded while the clock ran",
    text: "This concerns first runs only. After each query, the harness looked at the first value of the answer. If that was a time with a time zone, PyArrow, which holds the answer, first loaded another library (pandas), once per process. InfluxDB's answers loaded it whatever their first value was.",
  },
  "answer-checked-while-timed": {
    title: "The answer was checked while the clock ran",
    text: "This concerns first runs and repeats. The harness adds up the columns of each answer, to compare it with the right one. Timelake's command line stopped the clock before that, all other readers after. How long it took depends on the size of the answer, and on its form: TimescaleDB and QuestDB returned Python rows, the others Arrow tables. The values of an answer are its rows times its columns. The largest answer, high-cpu-all of TSBS DevOps, has 21 million: the check took 10.8 s of the 13 to 14 s measured for TimescaleDB.",
  },
}

/** Where a fault's times were measured, as the results pages call it. */
const PHASES: Record<Phase, string> = { query: "Queries", live: "While ingesting" }

const workloadName = (id: string) => (id === EVERY ? "All" : (BENCHMARKS.find((b) => b.workload === id)?.name ?? id))

/** By how much a fault's times are too high at most, on the machine of the weekly runs. */
function AtMost({ upTo }: { upTo: Affected["up_to_ms"][string] | undefined }) {
  if (upTo === undefined) return "Not measured yet"
  if (typeof upTo === "number") return formatTime(upTo / 1000)
  return upTo.map(([values, ms]) => (
    <span key={values} className="block whitespace-nowrap">
      {formatTime(ms / 1000)} up to {formatCompact(values)} values
    </span>
  ))
}

function FaultTable({ fault }: { fault: Fault }) {
  return (
    <div className="overflow-x-auto">
      <Table>
        <TableHeader>
          <TableRow>
            <TableHead>Benchmark</TableHead>
            <TableHead>Results</TableHead>
            <TableHead>Read by</TableHead>
            <TableHead>Queries</TableHead>
            <TableHead>Too high by at most</TableHead>
          </TableRow>
        </TableHeader>
        <TableBody>
          {fault.affected.map((a) => (
            <TableRow key={[a.phase, a.workload, ...a.reader].join()} className="align-top">
              <TableCell className="font-medium">{workloadName(a.workload)}</TableCell>
              <TableCell className="text-muted-foreground">{PHASES[a.phase]}</TableCell>
              <TableCell className="min-w-44 whitespace-normal text-muted-foreground">
                {a.reader
                  .filter((r) => systemOf(r) !== REFERENCE)
                  .map((r) => engineLabel(r))
                  .join(", ")}
              </TableCell>
              <TableCell className="min-w-44 whitespace-normal text-muted-foreground">
                {a.query.includes(EVERY) ? "All" : a.query.join(", ")}
              </TableCell>
              <TableCell className="text-muted-foreground">
                <AtMost upTo={a.up_to_ms[BENCH_MACHINE]} />
              </TableCell>
            </TableRow>
          ))}
        </TableBody>
      </Table>
    </div>
  )
}

/** Where each reader's queries run, the answer it's timed for, and what it has done when the clock starts. */
const TIMED: { readers: string; where: string; answer: string; before: string }[] = [
  {
    readers: "Timelake",
    where: "Its command line, a new process for each query",
    answer: "Arrow, in the process's memory",
    before: "Nothing is read from the tables",
  },
  {
    readers: "Timelake while data arrives, and with several clients",
    where: "Python: a new process for each query, or one for each client",
    answer: "An Arrow table",
    before: "Nothing is read from the tables",
  },
  {
    readers: "DuckDB on Iceberg tables",
    where: "Python, a new process for each query",
    answer: "An Arrow table",
    before: "Each table's newest metadata is looked up and read",
  },
  {
    readers: "DuckDB and DataFusion on Lance tables",
    where: "Python, a new process for each query",
    answer: "An Arrow table",
    before: "Each table is opened, which reads its newest manifest",
  },
  {
    readers: "DuckDB and DataFusion on Parquet files",
    where: "Python, a new process for each query",
    answer: "An Arrow table",
    before: "The files are listed, and their columns are read",
  },
  {
    readers: "TimescaleDB and QuestDB",
    where: "The server",
    answer: "PostgreSQL's binary format, in the client's memory",
    before: "The connection is open",
  },
  {
    readers: "ClickHouse and InfluxDB",
    where: "The server",
    answer: "An Arrow table",
    before: "The connection is open",
  },
]

/** What a time covers for each reader, and what isn't equal between them. */
function WhatIsTimed() {
  return (
    <section className="space-y-4">
      <H2 id="clock">What a time covers</H2>
      <p className="text-muted-foreground">
        One rule for every system since 2026-12-26: the clock starts when the query is sent, and stops when the whole
        answer is in the client&apos;s memory, in the form in which the system&apos;s usual client takes it. Loading a
        library and checking the answer aren&apos;t part of it. A test checks this for every reader.
      </p>
      <div className="overflow-x-auto">
        <Table>
          <TableHeader>
            <TableRow>
              <TableHead>Read by</TableHead>
              <TableHead>Where the query runs</TableHead>
              <TableHead>The answer</TableHead>
              <TableHead>Before the clock starts</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {TIMED.map((t) => (
              <TableRow key={t.readers}>
                <TableCell className="min-w-36 align-top font-medium whitespace-normal">{t.readers}</TableCell>
                {[t.where, t.answer, t.before].map((text) => (
                  <TableCell key={text} className="min-w-40 align-top whitespace-normal text-muted-foreground">
                    {text}
                  </TableCell>
                ))}
              </TableRow>
            ))}
          </TableBody>
        </Table>
      </div>
      <div className="space-y-3 text-muted-foreground">
        <p>What isn&apos;t equal:</p>
        <ul className="ml-5 list-disc space-y-1.5">
          <li>
            <span className="text-foreground">Opening the tables</span> is in Timelake&apos;s time, and not in that of
            the other lake systems. @OPEN@ This favours the others.
          </li>
          <li>
            <span className="text-foreground">Timelake&apos;s command line</span> doesn&apos;t hand its answer to
            another program, and the others&apos; answers end up in Python. @CLI@ This favours Timelake.
          </li>
          <li>
            <span className="text-foreground">TimescaleDB and QuestDB</span> are timed until their answer is in the
            client, but not turned into values that a program can use. Python takes about 0.5 ms for 1,000 values. This
            favours them.
          </li>
          <li>
            <span className="text-foreground">Database servers</span> are running and warm, while lake systems start
            with nothing in memory. This favours the servers in first runs.
          </li>
        </ul>
      </div>
    </section>
  )
}

/** Which times the harness's faults made too high, from the list that the benchmark keeps. */
function TooLong() {
  if (FAULTS.length === 0) return null
  const issues = [...new Set(FAULTS.map((f) => f.issue))]
  return (
    <section className="space-y-4">
      <H2 id="too-long">Times that were measured too long</H2>
      <div className="space-y-3 text-muted-foreground">
        <p>
          Until 2026-12-26, two faults of our benchmark favoured Timelake: it measured the queries of all other readers
          too long, and Timelake&apos;s right. We keep the published times as they were measured. The results pages mark
          them, and leave out how many times slower a system is, and which of two is faster, where these faults could
          change that. In the charts over time, a dashed line shows where the clock changed. Details:{" "}
          {issues.map((issue) => (
            <a key={issue} className="underline underline-offset-4" href={`${REPO_URL}/issues/${issue}`}>
              #{issue}
            </a>
          ))}
          .
        </p>
        <p>
          The numbers here are for the machine of the weekly runs. On others, we haven&apos;t measured them. While data
          arrived, Timelake was read like the others, so there its times are too high as well. With several clients at
          once, every client also checked each answer before it sent its next query. That makes all queries per second
          too low, most of all those of TimescaleDB and QuestDB, by an amount that we haven&apos;t measured.
        </p>
      </div>
      {FAULTS.map((fault) => (
        <div key={fault.id} className="space-y-3">
          <h3 className="font-medium">{FAULT_TEXT[fault.id]?.title ?? fault.id}</h3>
          <p className="text-muted-foreground">
            In all runs from {fault.from} to the fix. {FAULT_TEXT[fault.id]?.text}
          </p>
          <FaultTable fault={fault} />
        </div>
      ))}
    </section>
  )
}

export default function TimebenchPage() {
  return (
    <div className="mx-auto max-w-3xl space-y-10 px-4 py-12">
      <header className="space-y-3">
        <BackLink href="/benchmarks">Benchmarks</BackLink>
        <h1 className="text-3xl font-semibold tracking-tight">timebench</h1>
        <p className="text-muted-foreground">
          The benchmark system behind every result on this site. It streams the same data into each system, runs each
          system&apos;s own maintenance, and times the same queries before and after. It is open source, lives in the{" "}
          <a className="underline underline-offset-4" href={`${REPO_URL}/tree/main/bench`}>
            Timelake repository
          </a>{" "}
          for now, and is built to move to a repository of its own.
        </p>
      </header>

      <section className="space-y-3">
        <H2>Principles</H2>
        <ul className="ml-5 list-disc space-y-1.5 text-muted-foreground">
          <li>Every system gets the same rows, in the same order, and the same queries.</li>
          <li>Each system is written, maintained, and read the way its own documentation suggests.</li>
          <li>Data arrives as it does in production, in small batches from a stream, not in one bulk load.</li>
          <li>
            Not only table formats: databases and plain files run too, so a result says what a team would otherwise use.
          </li>
          <li>Losses are published next to wins.</li>
          <li>Every run is kept, with the commit, the machine, and every version, and anyone can rerun it.</li>
        </ul>
      </section>

      <section className="space-y-3">
        <H2>How a run works</H2>
        <ol className="ml-5 list-decimal space-y-1.5 text-muted-foreground">
          <li>The workload&apos;s data is generated from a fixed seed, the same every time.</li>
          <li>
            <span className="text-foreground">Ingest.</span> Each system creates its tables and commits the data batch
            by batch. Each commit is timed, and the files and requests it took are counted.
          </li>
          <li>
            <span className="text-foreground">Probes while ingesting.</span> Every few seconds, a fresh reader runs the
            dashboard queries and asks for the newest row it can see. That gives query latency while data is being
            written, and whether a reader sees every commit that has finished.
          </li>
          <li>
            <span className="text-foreground">Queries right after ingest.</span> What readers see before any cleanup:
            many small files and a long history of commits. Systems whose compaction runs later, as a scheduled job or a
            managed service, look like this until it has run.
          </li>
          <li>
            <span className="text-foreground">Maintenance.</span> Each system&apos;s own: compaction, cleanup of old
            versions. For S3 Tables, the run waits for AWS&apos;s managed compaction, which takes hours.
          </li>
          <li>
            <span className="text-foreground">Queries after maintenance.</span> The same queries on tidy tables, the
            best case for each system.
          </li>
          <li>
            <span className="text-foreground">Concurrent dashboards.</span> 1, 4, and then 16 clients at once, each
            keeping a reader open like a dashboard backend, run the dashboard queries in turn for 30 seconds: queries
            per second over all clients, and how slow the slowest 5% were.
          </li>
          <li>Row counts are compared across systems. A mismatch is recorded with the run.</li>
        </ol>
      </section>

      <section className="space-y-3">
        <H2>Reading the results</H2>
        <ul className="ml-5 list-disc space-y-1.5 text-muted-foreground">
          <li>
            <span className="text-foreground">First run.</span> Each query runs in a fresh process, once, then twice
            more. The first run loads table metadata, file footers, and data from storage: the latency a new dashboard,
            job, or serverless function sees. The ranked lists show first runs; the results pages also show the best
            repeat.{" "}
            <a className="underline underline-offset-4" href="#clock">
              What a time covers
            </a>
            . Until 2026-12-26, many were{" "}
            <a className="underline underline-offset-4" href="#too-long">
              measured too long
            </a>
            , and the pages mark them.
          </li>
          <li>
            <span className="text-foreground">Geometric mean.</span> A benchmark&apos;s time is the geometric mean over
            the queries every system completed, so one slow query doesn&apos;t hide the rest and every system answers
            the same set. The multiplier is relative to the fastest.
          </li>
          <li>
            <span className="text-foreground">System and reader.</span> &quot;Lance + DuckDB&quot; means Lance&apos;s
            tables read by DuckDB. Timelake alone means Timelake&apos;s own reader.
          </li>
          <li>
            <span className="text-foreground">Failures</span> are left out of the means and listed on the results page.
            A query that runs past its time limit isn&apos;t run again at that system&apos;s later checkpoints; it is
            listed as skipped.
          </li>
          <li>
            <span className="text-foreground">Requests and bytes.</span> On S3, every request goes through a proxy that
            counts requests and bytes: what object storage bills for, and the same wherever the client runs.
          </li>
          <li>
            <span className="text-foreground">Cost.</span> On AWS, requests by kind and the bytes stored are priced at
            S3&apos;s list prices for the region, recorded with each run so later price changes don&apos;t rewrite
            history. Ingest is scaled to a month of data arriving at the benchmark&apos;s rate. Machines aren&apos;t
            included yet, and S3 Tables&apos; own storage and compaction fees aren&apos;t modeled.
          </li>
          <li>
            <span className="text-foreground">Order of the runs.</span> The weekly runs of a benchmark follow one
            another on one machine, and only the first finds an empty disk. In each of the others, one commit of the
            bulk load takes several seconds longer, for Timelake as for Iceberg (
            <a className="underline underline-offset-4" href={`${REPO_URL}/issues/436`}>
              #436
            </a>
            , cause not known yet). So compare a load rate with the same run of another week, not a tuned run with the
            default run after it.
          </li>
          <li>
            <span className="text-foreground">Database servers</span> keep data in memory between queries, so their
            first run is warmer than a fresh process reading object storage.
          </li>
        </ul>
      </section>

      <WhatIsTimed />

      <TooLong />

      <section className="space-y-3">
        <H2 id="systems">Systems</H2>
        <div className="overflow-x-auto">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>System</TableHead>
                <TableHead>What it is</TableHead>
                <TableHead>Written</TableHead>
                <TableHead>Maintenance</TableHead>
                <TableHead>Read by</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {Object.entries(SYSTEM_INFO).map(([system, info]) => (
                <TableRow key={system}>
                  <TableCell className="font-medium whitespace-normal">{systemLabel(system)}</TableCell>
                  <TableCell className="min-w-56 whitespace-normal text-muted-foreground">{info.summary}</TableCell>
                  <TableCell className="min-w-48 whitespace-normal text-muted-foreground">{info.writes}</TableCell>
                  <TableCell className="min-w-48 whitespace-normal text-muted-foreground">{info.maintenance}</TableCell>
                  <TableCell className="text-muted-foreground">
                    {info.readers.map((r) => READERS[r] ?? r).join(", ")}
                  </TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </div>
        <p className="text-muted-foreground">
          Each benchmark&apos;s page lists the systems in its results, and its methodology what each does in it.
          Planned: Iceberg written the way an expert team would, with a streaming sink and scheduled compaction.
        </p>
      </section>

      <section className="space-y-3">
        <H2>Where it runs, and the history</H2>
        <ul className="ml-5 list-disc space-y-1.5 text-muted-foreground">
          <li>
            Tables live on the machine&apos;s disk, or on S3. For development, a local object store with a fixed delay
            per request stands in for S3.
          </li>
          <li>
            Every week, the same benchmarks run on one fixed AWS machine in us-east-2 (8 Graviton cores, local SSD):
            TSBS on Mondays, on the disk and on S3 in the same region, and industrial IoT on Thursdays. Other
            systems&apos; versions are pinned, so a change in the history comes from Timelake.
          </li>
          <li>
            Each run is one file in the repository, which the results pages chart over time. Each results page links the
            commit it measured.
          </li>
        </ul>
      </section>

      <section className="space-y-3">
        <H2 id="benchmarks">Benchmarks</H2>
        <p className="text-muted-foreground">
          The public benchmarks for time-series data that we know of, our own, and why each runs or doesn&apos;t.
        </p>
        <div className="overflow-x-auto">
          <Table>
            <TableHeader>
              <TableRow>
                <TableHead>Benchmark</TableHead>
                <TableHead>Status</TableHead>
                <TableHead>Why</TableHead>
              </TableRow>
            </TableHeader>
            <TableBody>
              {BENCHMARKS.map((b) => (
                <TableRow key={b.id}>
                  <TableCell className="align-top font-medium whitespace-nowrap">
                    {b.methodology ? (
                      <Link href={`/benchmarks/${b.id}/methodology`} className="hover:underline">
                        {b.name}
                      </Link>
                    ) : b.origin ? (
                      <a href={b.origin.url} className="flex items-center gap-1 hover:underline">
                        {b.name} <ArrowUpRight className="size-3.5 text-muted-foreground" />
                      </a>
                    ) : (
                      b.name
                    )}
                  </TableCell>
                  <TableCell className="align-top">
                    <Badge variant={STATUS[b.status].variant}>{STATUS[b.status].label}</Badge>
                  </TableCell>
                  <TableCell className="min-w-64 whitespace-normal text-muted-foreground">{b.why}</TableCell>
                </TableRow>
              ))}
            </TableBody>
          </Table>
        </div>
      </section>

      <section className="space-y-3">
        <H2>Run it yourself</H2>
        <pre className="overflow-x-auto rounded-lg border bg-muted/40 p-4 font-mono text-xs">
          {`uv sync && cargo build --release -p timelake-cli
uv run timebench list                          # benchmarks, sizes, systems
uv run timebench run tsbs-iot --scale small    # every lake system on your disk, a few minutes
uv run timebench report latest`}
        </pre>
        <p className="text-muted-foreground">
          Setup, storage options, and how to add a benchmark or a system:{" "}
          <a className="underline underline-offset-4" href={`${REPO_URL}/tree/main/bench`}>
            bench/README.md
          </a>
          .
        </p>
      </section>
    </div>
  )
}
