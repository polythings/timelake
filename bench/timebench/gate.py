"""``timebench gate``: a run's request and byte counts against a checked-in baseline (``baselines/<run>.json``).

Times depend on the machine; how many requests an append, a merge, or a query makes, and how many bytes it reads,
don't. So a small run catches an extra metadata read or a lost pruning step on any machine. After maintenance the
files are the same in every run, and so are the requests; before it, the order in which commits and merges finish
moves some of them.
"""

from __future__ import annotations

import json
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

from timebench import BENCH
from timebench.results import MAINTAINED, read_jsonl

if TYPE_CHECKING:
    from pathlib import Path

BASELINES = BENCH / "baselines"
SHARE = 0.05
"""How far a count may be from the baseline, as a share of it."""
REQUESTS = 3
"""Requests a small count may be off by, whatever share that is."""
BYTES = 4096
"""Bytes a small count may be off by: compressed metadata differs by a few with its random names."""

Counts = dict[str, dict[str, int]]
"""By step (``ingest``, ``maintain``, ``<checkpoint>/<query>``): what was counted, by name."""


@dataclass(frozen=True)
class Difference:
    """A count outside what the baseline allows."""

    step: str
    count: str
    expected: int | None
    got: int | None

    def __str__(self) -> str:
        if self.expected is None:
            return f"{self.step}: {self.count} {self.got:,}, not in the baseline"
        if self.got is None:
            return f"{self.step}: no {self.count}, {self.expected:,} in the baseline"
        change = f" ({(self.got - self.expected) / self.expected:+.1%})" if self.expected else ""
        return f"{self.step}: {self.count} {self.expected:,} → {self.got:,}{change}"


def phase(r: dict[str, Any]) -> dict[str, int]:
    """What ingest or maintenance counted: requests by kind, and what it left in the store."""
    kinds = {f"{kind} requests": n for kind, n in sorted(r.get("kinds", {}).items())}
    return {"requests": r["requests"], **kinds, "objects": r["objects"], "stored bytes": r["bytes"]}


def query(r: dict[str, Any]) -> dict[str, int]:
    """What a query counted: its first run in a fresh process, and the next one there, which caches serve."""
    out = {"requests": r["requests"][0], "bytes": r["bytes"][0]}
    if len(r["requests"]) > 1:
        out["repeated requests"] = r["requests"][1]
    return out


def counts(path: Path) -> tuple[dict[str, Any], Counts]:
    """A run file's header, and the counts of its one system read by its one reader."""
    header, *records = read_jsonl(path)
    out: Counts = {}
    for r in records:
        if r["kind"] not in ("ingest", "maintain", "query"):
            continue
        step = f"{r['checkpoint']}/{r['query']}" if r["kind"] == "query" else r["kind"]
        if r["status"] != "ok":
            raise SystemExit(f"{step} failed: {r.get('error', r['status'])}")
        if "requests" not in r:
            raise SystemExit(f"{path.stem} counted no requests: the gate needs an S3 target behind tools/s3proxy")
        if step in out:
            raise SystemExit(f"{path.stem} has {step} more than once: the gate takes one system and one reader")
        out[step] = query(r) if r["kind"] == "query" else phase(r)
    return header, out


def allowed(step: str, count: str, expected: int) -> int:
    """How far a count may be from the baseline: not at all for the requests of queries after maintenance."""
    if "bytes" in count:
        return max(BYTES, int(expected * SHARE))
    if step.startswith(f"{MAINTAINED}/"):
        return 0
    return max(REQUESTS, int(expected * SHARE))


def compare(baseline: Counts, got: Counts) -> list[Difference]:
    """Every count outside what the baseline allows, in either direction: an improvement is a new baseline."""
    out: list[Difference] = []
    for step in dict.fromkeys([*baseline, *got]):
        old, new = baseline.get(step, {}), got.get(step, {})
        for count in dict.fromkeys([*old, *new]):
            expected, value = old.get(count), new.get(count)
            if expected is None or value is None or abs(value - expected) > allowed(step, count, expected):
                out.append(Difference(step, count, expected, value))
    return out


def baseline_path(header: dict[str, Any]) -> Path:
    """The baseline of a run: one per workload, scale, and tuning."""
    return BASELINES / f"{header['workload']}-{header['scale']}-{header['tuning']}.json"


def gate(path: Path, *, update: bool) -> None:
    """Compares a run with its baseline, and exits with what differs; ``update`` writes the baseline instead."""
    header, got = counts(path)
    file = baseline_path(header)
    if update:
        file.parent.mkdir(exist_ok=True)
        about = {"run": header["id"], "commit": header["commit"], "params": header["params"], "counts": got}
        file.write_text(json.dumps(about, indent=2) + "\n")
        print(f"wrote {file}")
        return
    if not file.exists():
        raise SystemExit(f"no baseline {file}: write it with --update")
    baseline = json.loads(file.read_text())
    if baseline["params"] != header["params"]:
        raise SystemExit(f"{file.name} is for {baseline['params']}, this run had {header['params']}")
    if differences := compare(baseline["counts"], got):
        lines = "\n".join(f"  {d}" for d in differences)
        raise SystemExit(
            f"{len(differences)} counts differ from {file.name}:\n{lines}\n"
            f"If that is meant, update the baseline: uv run timebench gate {path.stem} --update"
        )
    print(f"{sum(map(len, got.values()))} counts in {len(got)} steps match {file.name}")
