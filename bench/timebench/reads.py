"""``timebench reads``: a stream of small reads, as dashboards and APIs send it, instead of a few big queries.

Most reads want a latest value, some a short range of one series, a few a long range, and some series are asked for
far more often than others. The stream is drawn from a seed, so every system answers the same reads in the same order.
It runs in one process that keeps its reader open, as a backend does, and in a new process per read, as a function
that starts for each request. Reported per kind of read: latency percentiles, requests and bytes, and how much of
what the reads needed came from the reader's cache.

It reads the tables an earlier ``timebench run`` left on the target, all of them after their systems' maintenance or
none, and records their files and rows.
"""

from __future__ import annotations

import datetime as dt
import itertools
import json
import subprocess
from collections import Counter
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, NotRequired, TypedDict, cast

import numpy as np

from timebench import BENCH, meta
from timebench.results import CLOCK, INGESTED, MAINTAINED, append_jsonl
from timebench.systems import systems
from timebench.worker import command, job_for, measurements
from timebench.workloads import suite_queries

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from pathlib import Path

    from timebench.systems import System
    from timebench.targets import Place, TableStats, Tuning
    from timebench.worker import ReadResult
    from timebench.workloads import Query, Workload

RESULTS = BENCH / "results" / "reads"
MIX: Mapping[str, float] = {"latest": 84, "alarms": 1, "latest-all": 5, "hour": 9, "range": 1}
"""Share of each kind of read, in percent.

``alarms`` came later. It took its share from ``latest`` and stands beside it, so all other reads of a stream are the
ones that they were before. The suites have two more kinds, for ``--mix``: ``day`` and ``days``, one series' raw values
of a day and of 30 days."""
ZIPF = 1.1
"""How skewed the choice of series is: the r-th most popular one is asked for in proportion to 1 / r**ZIPF."""
SERIES = "@SERIES"
MACHINE = "@MACHINE"
"""What the series is of: its name up to the first dot."""
TIMEOUT_S = 1800


@dataclass(frozen=True)
class Stream:
    """The reads to send: how many, of which kinds, and of which series."""

    reads: int = 1000
    """In one process that keeps its reader open."""
    fresh: int = 100
    """The first reads of the stream, each in a new process; 0 = none."""
    mix: Mapping[str, float] = field(default_factory=lambda: MIX)
    zipf: float = ZIPF
    seed: int = 1

    def draw(self, series: Sequence[str]) -> list[tuple[str, str]]:
        """``(kind, series)`` of every read."""
        rng = np.random.default_rng(self.seed)
        kinds = list(self.mix)
        shares = np.array([self.mix[k] for k in kinds], float)
        popularity = 1 / np.arange(1, len(series) + 1) ** self.zipf
        ranked = rng.permutation(len(series))  # which series are popular
        drawn = rng.choice(len(kinds), self.reads, p=shares / shares.sum())
        asked = ranked[rng.choice(len(series), self.reads, p=popularity / popularity.sum())]
        return [(kinds[k], series[s]) for k, s in zip(drawn.tolist(), asked.tolist(), strict=True)]


class KindRecord(TypedDict):
    """The reads of one kind in one system: a line of the results file."""

    kind: str
    """``reads``."""
    system: str
    reader: str
    process: str
    """``kept`` (one process, its reader open for the whole stream) or ``fresh`` (a new one per read)."""
    read: str
    """The kind of read, or ``all``."""
    reads: int
    p50_ms: float
    p90_ms: float
    p99_ms: float
    max_ms: float
    requests: NotRequired[float]
    """Per read, on average (S3 targets)."""
    kilobytes: NotRequired[float]
    from_memory: NotRequired[float]
    """Share of the blocks the reads needed that the cache had in memory (Timelake)."""
    from_disk: NotRequired[float]
    from_store: NotRequired[float]
    no_requests: NotRequired[float]
    """Share of reads answered without any request to the store."""


class TablesRecord(TypedDict):
    """The tables one system answered from, in the results file's header."""

    run: str | None
    """The run that made them (None if it didn't say)."""
    state: str
    """``maintained`` or ``ingested``."""
    tables: dict[str, TableStats] | None
    """Files and rows of each (None where the system can't tell)."""


def suite(workload: Workload) -> dict[str, Query]:
    """The workload's small reads, by kind."""
    if not workload.reads_suite:
        msg = f"{workload.name} has no reads suite (queries/<suite>_reads)"
        raise SystemExit(msg)
    return {query.name: query for query in suite_queries(workload.reads_suite)}


def statements(workload: Workload, stream: Stream, reader: str, tuning: Tuning) -> list[dict[str, str]]:
    """The stream in a reader's SQL: ``name`` (the kind) and ``sql`` of every read."""
    queries, now = suite(workload), workload.stages()[-1].now
    if unknown := set(stream.mix) - set(queries):
        msg = f"unknown kinds of read {sorted(unknown)} (kinds: {', '.join(queries)})"
        raise SystemExit(msg)
    sql = {kind: queries[kind].sql_for(reader, tuning, now) for kind in stream.mix}
    return [
        {"name": kind, "sql": sql[kind].replace(SERIES, s).replace(MACHINE, s.partition(".")[0])}
        for kind, s in stream.draw(workload.series())
    ]


def ask(system: System, reader: str, reads: list[dict[str, str]]) -> list[ReadResult]:
    """Sends reads to one new process, one after the other."""
    job = job_for(system, reader)
    job["mode"] = "reads"
    proc = subprocess.run(
        command(job),
        input=json.dumps(reads),  # more than a command line holds
        capture_output=True,
        text=True,
        timeout=TIMEOUT_S,
        check=False,
        env=system.place.config.environ(),
    )
    return cast("list[ReadResult]", measurements(proc.returncode, proc.stdout, proc.stderr))


def summary(system: System, reader: str, process: str, results: Sequence[ReadResult]) -> list[KindRecord]:
    """One record per kind of read, and one over all of them."""
    kinds = dict.fromkeys(["all", *sorted({r["name"] for r in results})])
    return [
        kind_record(system, reader, (process, kind), [r for r in results if kind in ("all", r["name"])])
        for kind in kinds
    ]


def kind_record(
    system: System, reader: str, process_and_kind: tuple[str, str], results: Sequence[ReadResult]
) -> KindRecord:
    """The measurements of one kind of read together."""
    process, kind = process_and_kind
    p50, p90, p99 = np.percentile([r["seconds"] for r in results], [50, 90, 99]) * 1000
    out: KindRecord = {
        "kind": "reads",
        "system": system.name,
        "reader": reader,
        "process": process,
        "read": kind,
        "reads": len(results),
        "p50_ms": round(float(p50), 2),
        "p90_ms": round(float(p90), 2),
        "p99_ms": round(float(p99), 2),
        "max_ms": round(max(r["seconds"] for r in results) * 1000, 2),
    }
    if all("requests" in r for r in results):
        requests = [r.get("requests", 0) for r in results]
        out["requests"] = round(sum(requests) / len(results), 2)
        out["kilobytes"] = round(sum(r.get("bytes", 0) for r in results) / len(results) / 1000, 1)
        out["no_requests"] = round(sum(n == 0 for n in requests) / len(results), 3)
    blocks = [sum(r["cache"][i] for r in results if "cache" in r) for i in range(3)]
    if total := sum(blocks):
        memory, disk, store = (round(b / total, 3) for b in blocks)
        out.update(from_memory=memory, from_disk=disk, from_store=store)
    return out


def differing(answers: dict[str, list[ReadResult]]) -> list[str]:
    """Reads (their places in the stream) whose answers differ between systems: how many rows, or a column's sum."""
    out = []
    for (a, ours), (b, theirs) in itertools.pairwise(answers.items()):
        wrong = [i for i, (x, y) in enumerate(zip(ours, theirs, strict=True)) if not same(x, y)]
        if wrong:
            kinds = Counter(ours[i]["name"] for i in wrong)
            of_kinds = ", ".join(f"{n} {kind}" for kind, n in kinds.items())
            out.append(f"{a} and {b}: {len(wrong)} of {len(ours)} reads ({of_kinds}): {', '.join(map(str, wrong))}")
    return out


def same(a: ReadResult, b: ReadResult) -> bool:
    """Whether two answers have as many rows and the same sum per column."""
    x, y = (np.array([np.nan if s is None else s for s in r["sums"] or []]) for r in (a, b))
    return a["rows"] == b["rows"] and x.shape == y.shape and bool(np.allclose(x, y, rtol=1e-6, equal_nan=True))


def tables_read(system: System, state: str) -> TablesRecord:
    """What a system's tables are, which must be in ``state``: only then do the systems compare."""
    try:
        saved = system.place.load_state()
    except FileNotFoundError:
        msg = f"{system.name} has no tables of {system.place.dataset} on {system.place.target.name}: run them first"
        raise SystemExit(msg) from None
    found = MAINTAINED if saved["phase"] == MAINTAINED else INGESTED
    if found != state:
        msg = (
            f"{system.name}'s tables are {found}, not {state}: run them again with `--checkpoints {state}`, "
            f"or compare every system's with `--state {found}`"
        )
        raise SystemExit(msg)
    return {"run": saved.get("run"), "state": found, "tables": system.table_stats()}


def run(workload: Workload, places: Sequence[Place], stream: Stream, state: str = MAINTAINED) -> Path:
    """Sends the stream to the system of each place, whose tables are all in ``state``; returns the results file."""
    target, tuning, config = places[0].target, places[0].tuning, places[0].config
    chosen = {place.system: systems()[place.system](place, workload.namespace) for place in places}
    tables = {name: tables_read(system, state) for name, system in chosen.items()}
    started = dt.datetime.now(dt.timezone.utc)
    suffix = "" if state == MAINTAINED else f"-{state}"
    path = RESULTS / f"{started:%Y%m%dT%H%M%SZ}-{workload.dataset}-{target.name}{suffix}.jsonl"
    versions: dict[str, str] = {}
    answers: dict[str, list[ReadResult]] = {}
    records: list[KindRecord] = []
    for name, system in chosen.items():
        versions.update(system.versions())
        reader = system.readers[0]
        reads = statements(workload, stream, reader, tuning)
        answers[name] = ask(system, reader, reads)
        records += summary(system, reader, "kept", answers[name])
        if fresh := [r for read in reads[: stream.fresh] for r in ask(system, reader, [read])]:
            records += summary(system, reader, "fresh", fresh)
    header = {
        "kind": "run",
        "started": started.isoformat(timespec="seconds"),
        "workload": workload.name,
        "scale": workload.scale,
        "params": workload.params(),
        "target": target.name,
        "tuning": tuning,
        "state": state,
        "tables": tables,
        "commit": meta.commit(),
        "dirty": meta.dirty(),
        "machine": meta.machine(config.machine),
        "versions": versions,
        "mix": dict(stream.mix),
        "zipf": stream.zipf,
        "seed": stream.seed,
        "clock": CLOCK,
    }
    if "timelake" in chosen:
        header["builds"] = meta.builds(config.timelake_cli)
    if config.timelake_settings:
        header["reader_settings"] = dict(config.timelake_settings)
    if config.timelake_options:
        header["reader_options"] = dict(config.timelake_options)
    for record in (header, *records, {"kind": "end", "differing": differing(answers)}):
        append_jsonl(path, record)
    return path


def tables_line(system: str, record: TablesRecord) -> str:
    """The tables a system answered from, in words."""
    sizes = [f"{name} {t['files']:,} files, {t['rows']:,} rows" for name, t in (record["tables"] or {}).items()]
    return f"{system}, {record['state']}: {'; '.join(sizes) or 'unknown size'} (run {record['run'] or 'unknown'})"


def settings_line(header: Mapping[str, Any]) -> str:
    """What Timelake's readers were set to, in words, so that a setting that didn't arrive shows."""
    changed = {**header.get("reader_settings", {}), **header.get("reader_options", {})}
    return "Timelake's readers: " + (", ".join(f"{k}={v}" for k, v in changed.items()) or "default settings")


def table(path: Path) -> str:
    """A results file as a Markdown table."""
    lines = [
        "| System | Process | Read | Reads | p50 | p90 | p99 | Requests | KB | No requests | Memory / disk / store |",
        "|---|---|---|--:|--:|--:|--:|--:|--:|--:|--:|",
    ]
    end = ""
    for r in map(json.loads, path.read_text().splitlines()):
        if r["kind"] == "run":
            lines[:0] = [*(tables_line(name, t) for name, t in r["tables"].items()), settings_line(r), ""]
        if r["kind"] == "end" and r["differing"]:
            end = "\nAnswers differ: " + "; ".join(r["differing"])
        if r["kind"] != "reads":
            continue
        tiers = (
            " / ".join(f"{r[k]:.0%}" for k in ("from_memory", "from_disk", "from_store")) if "from_store" in r else ""
        )
        without = f"{r['no_requests']:.1%}" if "no_requests" in r else ""
        lines.append(
            f"| {r['system']} | {r['process']} | {r['read']} | {r['reads']} | {r['p50_ms']} ms | {r['p90_ms']} ms | "
            f"{r['p99_ms']} ms | {r.get('requests', '')} | {r.get('kilobytes', '')} | {without} | {tiers} |"
        )
    return "\n".join(lines) + end
