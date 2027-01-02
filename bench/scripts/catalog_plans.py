"""Who finds the files that a query has to read: PyIceberg from the bucket, or `timelake-catalog` for it.

Each table gets a number of commits, each with a file for each day. For a filter, PyIceberg makes the list of files once
by itself (the snapshot's manifest list and its manifests, from the bucket), and once by asking the catalog
(`scan-planning-mode`). The time is that from a loaded table to the list. The requests are those of the client and of
the catalog to the store, counted by `s3proxy`.

- `warm`: the catalog has planned a scan of this version before
- `after a commit`: it has planned one of the version before
- `cold`: it has just started

It writes a JSON line for each filter, and prints a summary.

    cargo build --release -p timelake-cli -p timelake-catalog
    export AWS_ACCESS_KEY_ID=benchkey AWS_SECRET_ACCESS_KEY=benchsecret123 AWS_REGION=us-east-1 AWS_ALLOW_HTTP=true
    export AWS_ENDPOINT=http://localhost:29100              # RustFS behind s3proxy, see README.md
    python scripts/catalog_plans.py s3://bench/plans --commits 1 20 100 --out plans.jsonl
"""

from __future__ import annotations

import argparse
import collections
import datetime as dt
import json
import statistics
import tempfile
import time
import urllib.request
from dataclasses import replace
from pathlib import Path
from typing import TYPE_CHECKING, TypedDict

from catalog_writers import CREATE, ROOT, START, TABLE, Run, serving

if TYPE_CHECKING:
    from pyiceberg.table import Table

FILTERS = {
    "no filter": "True",
    "one day": "time >= '2026-01-03T00:00:00+00:00' and time < '2026-01-04T00:00:00+00:00'",
    "a series that isn't there": "device = 1000000",
}
STATES = ("warm", "after a commit", "cold")


class Found(TypedDict):
    """What finding the files for one filter took."""

    commits: int
    days: int
    filter: str
    who: str
    state: str
    files: int
    ms: list[float]
    requests: list[int]


def requests(admin: str) -> int:
    """How many requests the store has got."""
    with urllib.request.urlopen(f"http://{admin}/stats", timeout=5) as answer:
        return json.load(answer)["requests"]


def append(run: Run, number: int, days: int, devices: int, *maintain: str) -> None:
    """One commit with a file for each day, by Timelake itself."""
    with tempfile.TemporaryDirectory() as directory:
        file = Path(directory) / "rows.csv"
        lines = ["time,device,value"]
        for day in range(days):
            at = (START + dt.timedelta(days=day, seconds=number)).isoformat()
            lines += [f"{at},{device},1.0" for device in range(devices)]
        file.write_text("\n".join(lines) + "\n")
        run.timelake("append", TABLE, str(file), *maintain).check_returncode()


def plan(run: Run, who: str, where: str, admin: str) -> tuple[int, float, int]:
    """The number of files, the milliseconds, and the requests of one plan."""
    table: Table = run.client(0, collections.Counter(), **{"scan-planning-mode": who}).load_table(TABLE)
    before, start = requests(admin), time.perf_counter()
    files = len(list(table.scan(row_filter=where).plan_files()))
    return files, round((time.perf_counter() - start) * 1000, 1), requests(admin) - before


def measure(run: Run, commits: int, days: int, rounds: int, admin: str, *maintain: str) -> list[Found]:
    """All filters on one table, by the client and by the catalog in each state."""
    found = []
    for name, where in FILTERS.items():
        for who, state in [("client", "warm"), *(("server", state) for state in STATES)]:
            line: Found = {
                "commits": commits, "days": days, "filter": name, "who": who, "state": state,
                "files": 0, "ms": [], "requests": [],
            }  # fmt: skip
            for _ in range(rounds):
                with serving(run, 1, []) as addresses:
                    now = replace(run, catalogs=addresses)
                    if state != "cold":
                        plan(now, "server", where, admin)
                    if state == "after a commit":
                        append(run, 10_000 + time.time_ns() % 10_000, 1, 1, *maintain)
                    line["files"], ms, count = plan(now, who, where, admin)
                line["ms"].append(ms)
                line["requests"].append(count)
            found.append(line)
    return found


def main() -> None:
    """Runs what the command line says."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("warehouse", help="an empty prefix, such as s3://bench/plans; each table has its own below it")
    parser.add_argument("--commits", type=int, nargs="+", default=[1, 20, 100])
    parser.add_argument("--days", type=int, default=30, help="files of each commit")
    parser.add_argument("--devices", type=int, default=20, help="rows of each file")
    parser.add_argument("--no-maintain", action="store_true", help="leave the files as the commits wrote them")
    parser.add_argument("--rounds", type=int, default=5)
    parser.add_argument("--admin", default="localhost:29101", help="the admin address of s3proxy")
    parser.add_argument("--programs", type=Path, default=ROOT / "target" / "release")
    parser.add_argument("--out", type=Path, help="a file to add the JSON lines to")
    args = parser.parse_args()
    maintain = ("--no-maintain",) if args.no_maintain else ()
    for commits in args.commits:
        run = Run(f"{args.warehouse}/{time.time_ns()}", args.programs, 0, ())
        run.timelake("create", TABLE, *CREATE.split()).check_returncode()
        for number in range(commits):
            append(run, number, args.days, args.devices, *maintain)
        for line in measure(run, commits, args.days, args.rounds, args.admin, *maintain):
            if args.out:
                with args.out.open("a") as file:
                    file.write(json.dumps(line) + "\n")
            print(
                f"{commits} commits, {line['filter']}, {line['who']}, {line['state']}: {line['files']} files, "
                f"{statistics.median(line['ms']):.0f} ms, {statistics.median(line['requests']):.0f} requests"
            )
        run.timelake("drop", TABLE)


if __name__ == "__main__":
    main()
