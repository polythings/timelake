"""Many clients that append to one table through `timelake-catalog`, and what else writes to the table meanwhile.

Each client is a process with PyIceberg that appends one row after the other, without a pause. It says that its appends
can go on top of others (`Timelake-Rebase-Appends`), and one that gives up after its own tries starts the same append
again. Beside them can run:

- `maintain`: `timelake maintain`, five seconds after the last one has ended
- `writer`: a Timelake writer that appends one row after the other to the bucket, without the catalog
- `delete`: a client that appends a row and deletes it again

At the end of each run it looks whether every row is in the table once. It writes a JSON line for each run, with the
milliseconds of each append and the status codes that the clients got, and prints a summary.

    cargo build --release -p timelake-cli -p timelake-catalog
    export AWS_ACCESS_KEY_ID=benchkey AWS_SECRET_ACCESS_KEY=benchsecret123 AWS_REGION=us-east-1 AWS_ALLOW_HTTP=true
    export AWS_ENDPOINT=http://localhost:29100              # RustFS behind s3proxy, see README.md
    python scripts/catalog_writers.py s3://bench/catalog --writers 16 --beside maintain,writer --out runs.jsonl
    python scripts/catalog_writers.py s3://bench/catalog --writers 2 8 16 "--catalog-args=--rebase-appends none"
"""

from __future__ import annotations

import argparse
import collections
import contextlib
import csv
import datetime as dt
import io
import itertools
import json
import multiprocessing as mp
import os
import shlex
import statistics
import subprocess
import sys
import tempfile
import time
from dataclasses import dataclass, field, replace
from pathlib import Path
from typing import TYPE_CHECKING, TypedDict

import pyarrow as pa
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import CommitFailedException, CommitStateUnknownException, RESTError, ValidationException

if TYPE_CHECKING:
    from collections.abc import Callable, Generator
    from multiprocessing.synchronize import Barrier

    from pyiceberg.table import Table

ROOT = Path(__file__).resolve().parents[2]
TABLE = "iot.readings"
START = dt.datetime(2026, 1, 1, tzinfo=dt.timezone.utc)
SCHEMA = pa.schema(
    [
        pa.field("time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("device", pa.int64()),
        pa.field("value", pa.float64()),
    ]
)
CREATE = "--schema time:timestamptz,device:long,value:double --time-column time --series-key device --no-ingest-time"
OTHERS = {"writer": 1000, "maintain": 1001, "delete": 1002}
"""What can run beside the clients, with the `device` of its rows."""


@dataclass(frozen=True)
class Run:
    """What every process of a run has to know."""

    warehouse: str
    programs: Path
    seconds: float
    options: tuple[str, ...]
    """Storage options for Timelake's own programs, as `-o key=value`."""
    catalogs: tuple[str, ...] = ()
    """The addresses of the catalogs."""

    def timelake(self, *args: str) -> subprocess.CompletedProcess[str]:
        """Runs a command of Timelake, which goes to the bucket without the catalog."""
        command = [str(self.programs / "timelake"), "-w", self.warehouse, *self.options, *args]
        return subprocess.run(command, capture_output=True, text=True, check=False)

    def sql(self, query: str) -> list[list[str]]:
        """The rows of a query with the engine."""
        done = self.timelake("sql", "--format", "csv", query)
        done.check_returncode()
        return list(csv.reader(io.StringIO(done.stdout)))[1:]

    def client(self, number: int, told: collections.Counter[str], **more: str) -> RestCatalog:
        """A client of one of the catalogs, with `more` properties. Counts the answers to its commits in `told`."""
        s3 = {
            "s3.endpoint": os.environ["AWS_ENDPOINT"],
            "s3.access-key-id": os.environ["AWS_ACCESS_KEY_ID"],
            "s3.secret-access-key": os.environ["AWS_SECRET_ACCESS_KEY"],
            "s3.region": os.environ.get("AWS_REGION", "us-east-1"),
        }
        rebase = {"header.Timelake-Rebase-Appends": "true"}
        catalog = RestCatalog("bench", uri=self.catalogs[number % len(self.catalogs)], **s3, **rebase, **more)

        def count(answer: object, **_: object) -> None:
            request = getattr(answer, "request", None)
            if getattr(request, "method", None) == "POST":
                told[str(getattr(answer, "status_code", None))] += 1

        catalog._session.hooks["response"].append(count)
        return catalog


@dataclass
class Seen:
    """What one process has done."""

    device: int
    ms: list[float] = field(default_factory=list)
    """How long each append took, or each run of the maintenance, or each delete."""
    told: collections.Counter[str] = field(default_factory=collections.Counter)
    seconds: float = 0
    """How long it ran for."""

    @contextlib.contextmanager
    def timed(self) -> Generator[None]:
        """Adds the time of what is done in it."""
        start = time.perf_counter()
        yield
        self.ms.append(round((time.perf_counter() - start) * 1000, 1))


class Other(TypedDict):
    """What ran beside the clients."""

    ms: list[float]
    told: dict[str, int]


class Found(TypedDict):
    """The numbers of a run."""

    writers: int
    catalogs: int
    args: str
    seconds: float
    """How long the clients appended, until the last one had stopped."""
    ms: list[float]
    """How long each append took."""
    told: dict[str, int]
    """The status codes of the answers to the clients' commits, and their errors."""
    beside: dict[str, Other]
    version: int
    snapshots: int
    wrong: dict[int, tuple[int, tuple[int, int] | None]]
    """By client, if they differ: its appends, and the rows and the different times that the table has of it."""


def row(number: int, device: int) -> pa.Table:
    """Row `number` of a device."""
    at = START + dt.timedelta(seconds=number)
    return pa.table({"time": [at], "device": [device], "value": [1.0]}, schema=SCHEMA)


def until_done(
    catalog: RestCatalog, change: Callable[[Table], object], is_done: Callable[[Table], bool], seen: Seen, end: float
) -> bool:
    """Makes a change again after each error until it is there. Nobody begins again after `end`."""
    while True:
        table = catalog.load_table(TABLE)
        try:
            change(table)
        except CommitFailedException:
            seen.told["gave up"] += 1
        except ValidationException:
            seen.told["found a conflict"] += 1  # such as with files that were merged meanwhile
        except (CommitStateUnknownException, RESTError, OSError) as e:
            seen.told[f"{type(e).__name__}: {str(e)[:200]}"] += 1
            if is_done(catalog.load_table(TABLE)):
                return True
        else:
            return True
        if time.perf_counter() > end:
            return False


def append_rows(run: Run, device: int, end: float) -> Seen:
    """A client that appends all the time."""
    seen = Seen(device)
    catalog = run.client(device, seen.told)
    table = catalog.load_table(TABLE)
    for number in itertools.count():
        if time.perf_counter() > end:
            break
        rows = row(number, device)
        found = f"device == {device} and time == '{rows['time'][0].as_py().isoformat()}'"
        with seen.timed():
            try:
                table.append(rows)
            except (CommitFailedException, CommitStateUnknownException, RESTError, OSError) as e:
                seen.told["gave up" if isinstance(e, CommitFailedException) else f"{type(e).__name__}: {e}"[:200]] += 1

                def is_there(now: Table, found: str = found) -> bool:
                    return now.scan(row_filter=found).to_arrow().num_rows > 0

                if not is_there(catalog.load_table(TABLE)):
                    until_done(catalog, lambda t, rows=rows: t.append(rows), is_there, seen, float("inf"))
                table = catalog.load_table(TABLE)
    return seen


def delete_rows(run: Run, device: int, end: float) -> Seen:
    """A client that appends a row and deletes it, over and over. The time is that of the deletes that got through."""
    seen = Seen(device)
    catalog = run.client(device, seen.told)

    def rows(table: Table) -> int:
        return table.scan(row_filter=f"device == {device}").to_arrow().num_rows

    for number in itertools.count():
        if time.perf_counter() > end:
            break
        added = row(number, device)
        if not until_done(catalog, lambda t, added=added: t.append(added), lambda t: rows(t) > 0, seen, end):
            break
        start = time.perf_counter()
        if not until_done(catalog, lambda t: t.delete(f"device == {device}"), lambda t: rows(t) == 0, seen, end):
            seen.told["not deleted"] += 1
            break
        seen.ms.append(round((time.perf_counter() - start) * 1000, 1))
    return seen


def append_directly(run: Run, device: int, end: float) -> Seen:
    """A Timelake writer that knows nothing of the catalog. Each append is a process of its own."""
    seen = Seen(device)
    with tempfile.TemporaryDirectory() as directory:
        file = Path(directory) / "row.csv"
        for number in itertools.count():
            if time.perf_counter() > end:
                break
            file.write_text(f"time,device,value\n{(START + dt.timedelta(seconds=number)).isoformat()},{device},1.0\n")
            with seen.timed():
                done = run.timelake("append", TABLE, str(file))
            seen.told["done" if done.returncode == 0 else done.stderr[-200:]] += 1
    return seen


def maintain(run: Run, device: int, end: float) -> Seen:
    """Maintenance by hand, again and again."""
    seen = Seen(device)
    while time.perf_counter() + 5 < end:
        time.sleep(5)
        with seen.timed():
            done = run.timelake("maintain", TABLE)
        seen.told["done" if done.returncode == 0 else done.stderr[-200:]] += 1
    return seen


WORK = {"writer": append_directly, "maintain": maintain, "delete": delete_rows}


def work(run: Run, what: str | None, device: int, barrier: Barrier, out: mp.Queue[Seen]) -> None:
    """A process: a client that appends (`None`), or one of [`OTHERS`]."""
    barrier.wait()
    start = time.perf_counter()
    seen = (WORK[what] if what else append_rows)(run, device, start + run.seconds)
    out.put(replace(seen, seconds=time.perf_counter() - start))


@contextlib.contextmanager
def serving(run: Run, catalogs: int, args: list[str]) -> Generator[tuple[str, ...]]:
    """Starts catalogs, and gives their addresses."""
    program, listen = str(run.programs / "timelake-catalog"), ["--listen", "127.0.0.1:0"]
    command = [program, "--warehouse", run.warehouse, *listen, *run.options, *args]
    environment = os.environ | {"RUST_LOG": "error"}
    servers = [subprocess.Popen(command, env=environment, stdout=subprocess.PIPE, text=True) for _ in range(catalogs)]
    try:
        lines = [server.stdout.readline() if server.stdout else "" for server in servers]
        yield tuple(line.split(" at ")[1].split()[0] for line in lines)
    finally:
        for server in servers:
            server.kill()
            server.wait()


def measure(run: Run, writers: int, beside: list[str], args: str) -> Found:
    """One run. The rows of each client are there once, or `wrong` has their numbers."""
    context = mp.get_context("spawn")
    barrier, out = context.Barrier(writers + len(beside) + 1), context.Queue()
    who = [(None, device) for device in range(writers)] + [(what, OTHERS[what]) for what in beside]
    processes = [context.Process(target=work, args=(run, what, device, barrier, out)) for what, device in who]
    for process in processes:
        process.start()
    barrier.wait()
    all_seen = {seen.device: seen for seen in (out.get() for _ in processes)}
    for process in processes:
        process.join()

    query = f"SELECT device, count(*), count(DISTINCT time) FROM {TABLE} GROUP BY 1"
    there = {int(device): (int(rows), int(times)) for device, rows, times in run.sql(query)}
    clients = [seen for device, seen in sorted(all_seen.items()) if device < writers]
    wrong = {s.device: (len(s.ms), there.get(s.device)) for s in clients if there.get(s.device) != (len(s.ms),) * 2}
    table = run.client(0, collections.Counter()).load_table(TABLE)
    return {
        "writers": writers,
        "catalogs": len(run.catalogs),
        "args": args,
        "seconds": round(max(seen.seconds for seen in clients), 1),
        "ms": [ms for seen in clients for ms in seen.ms],
        "told": sum((seen.told for seen in clients), collections.Counter()),
        "beside": {what: {"ms": all_seen[OTHERS[what]].ms, "told": all_seen[OTHERS[what]].told} for what in beside},
        "version": int(table.metadata_location.rsplit("/", 1)[1].split(".")[0][1:]),
        "snapshots": len(table.metadata.snapshots),
        "wrong": wrong,
    }


def times(ms: list[float]) -> str:
    """The median, the 90th percentile, and the longest."""
    if not ms:
        return "none"
    ordered = sorted(ms)
    ninetieth = ordered[int(len(ordered) * 0.9)]
    return f"{len(ordered)}, p50 {statistics.median(ordered):.0f} ms, p90 {ninetieth:.0f} ms, max {ordered[-1]:.0f} ms"


def main() -> None:
    """Runs what the command line says, and exits with 1 if a row is missing or there twice."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("warehouse", help="an empty prefix, such as s3://bench/catalog; each run has its own below it")
    parser.add_argument("--writers", type=int, nargs="+", default=[16])
    parser.add_argument("--catalogs", type=int, default=1, help="the clients are shared out among them")
    parser.add_argument("--beside", default="", help="maintain, writer, and delete, separated by commas")
    parser.add_argument("--seconds", type=float, default=45)
    parser.add_argument("-o", "--option", action="append", default=[], help="a storage option for all of Timelake")
    parser.add_argument("--catalog-args", default="", help="more arguments for timelake-catalog")
    parser.add_argument("--programs", type=Path, default=ROOT / "target" / "release")
    parser.add_argument("--out", type=Path, help="a file to add the JSON lines to")
    args = parser.parse_args()
    beside = [what for what in args.beside.split(",") if what]
    options = tuple(part for option in args.option for part in ("-o", option))
    is_wrong = False
    for writers in args.writers:
        run = Run(f"{args.warehouse}/{time.time_ns()}", args.programs, args.seconds, options)
        with serving(run, args.catalogs, shlex.split(args.catalog_args)) as addresses:
            run.timelake("create", TABLE, *CREATE.split()).check_returncode()
            told = shlex.join([*options, *shlex.split(args.catalog_args)])
            found = measure(replace(run, catalogs=addresses), writers, beside, told)
        run.timelake("drop", TABLE)
        if args.out:
            with args.out.open("a") as file:
                file.write(json.dumps(found) + "\n")
        is_wrong |= bool(found["wrong"])
        report(found)
    sys.exit(is_wrong)


def report(found: Found) -> None:
    """Prints the summary of a run."""
    ms, beside = found["ms"], found["beside"]
    rows = f"WRONG ROWS {found['wrong']}" if found["wrong"] else "each row once"
    print(f"{found['writers']} clients, {found['catalogs']} catalogs {found['args']}, beside them: {', '.join(beside)}")
    print(f"  appends: {times(ms)}, {len(ms) / found['seconds']:.1f} a second, {rows}")
    print(f"  answers: {dict(found['told'])}, version {found['version']}")
    for what, seen in beside.items():
        print(f"  {what}: {times(seen['ms'])}, {dict(seen['told'])}")


if __name__ == "__main__":
    main()
