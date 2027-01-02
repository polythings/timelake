"""Every order of events around a commit, and what becomes of the rows.

A writer appends one row to a table on an S3 server in memory (``s3_memory``). One order after the other, it is held at
each of its requests, while something else happens (``EVENTS``): others commit, the writer ends, an
answer is lost, the table is dropped and created again. Then all go on, and a new lake reads the table. A row whose
append reported success must be there once, those of others too, and nothing of a dropped table. If a table was dropped
and its files kept, all files that its last version refers to must be there. The orders in ``SCENARIOS`` need more than
one held request.

This is a check from outside: it uses the Python package as it is installed, or another build of it (``--engine``), also
beside processes that use an older release (``--others``).
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import sys
import time
from collections import defaultdict
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field, replace
from functools import partial
from itertools import count, product, takewhile
from pathlib import Path
from typing import TYPE_CHECKING, Any, cast, override

from pyiceberg.table.metadata import TableMetadataUtil

from timebench import meta
from timebench.process import CheckError, Process, UnfinishedError, python, side_by_side
from timebench.s3_memory import BUCKET, Bucket, Fate, Gate, Request, Server

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterable, Iterator, Sequence
    from collections.abc import Set as AbstractSet

    from pyiceberg.io import FileIO
    from pyiceberg.manifest import ManifestFile

    from timebench.s3_memory import Rule

TABLE = "iot.r"
ROLLUP, ROLLUP_FILES = "iot.r_daily", "lake/iot/r_daily/"
START = 1_767_225_600
"""2026-01-01 00:00 UTC: the processes count the times of their rows from here, in seconds."""
DAY = 24 * 3600
TODAY = int(time.time()) // DAY * DAY - START
INDEX_STEPS: tuple[tuple[str, tuple[str | int, ...]], ...] = (
    ("append", ("late", TODAY - 69 * DAY)),
    ("append", ("since", TODAY - 2 * DAY)),
    ("load", (TABLE, "since", TODAY - 75 * DAY)),
    ("load", (TABLE, "taken", TODAY - 5 * DAY)),
    ("load", (TABLE, "taken", TODAY - DAY)),
    ("retain", (TABLE,)),
    ("compact", (TABLE,)),
    ("index", (TABLE,)),
    ("recompute", (ROLLUP,)),
    ("retain", (ROLLUP,)),
)
"""What changes the rows or the last-value index, with the arguments of ``orders_process.py``."""
INDEX_STEPS_JS = ("append", "retain", "compact")
"""Those that the JavaScript writer has."""
ROOT = f"s3://{BUCKET}/lake"
FILES = "lake/iot/r/"
MUTABLE = ("version-hint.text", "timelake-head", "timelake-tables.json")
"""Objects that are written more than once."""
FEW = 40
"""Requests of an append up to which a writer is held at each. Of more, reads in a row count as one: the first."""

POSITIONS = {
    "fresh": "the writer holds the newest version",
    "behind": "others have committed many times since, and the metadata of the writer's version is deleted",
    "unread": "the same, and the writer has only opened the table: it knows none of its files",
    "expiring": "the writer's own commit is one after which old metadata is deleted",
}
EVENTS = {
    "one": "another process commits once",
    "many": "others commit many times: the metadata of the writer's version is deleted, and its snapshot expires",
    "kill": "the writer ends; the request it had sent still arrives",
    "refuse": "the store answers that request with 403",
    "lose": "the store serves that request, and its answer is lost",
    "drop": "the table is dropped",
    "drop-0": "the table is dropped and created again",
    "drop-5": "the same, and the new table has 5 commits",
    "drop-20": "the same with 20 commits",
    "used-2": "others commit once, so that the number the writer is about to write is free after the drop; then drop-2",
    "left-1": "the same with 1 commit; the writer goes on until it has written its version, and ends there",
    "keep": "the table is dropped, and its files are kept",
    "keep-2": "the same, and it is created again, with 2 commits",
    "over": "others commit once, if possible on top of the writer's version, and then keep",
    "over-2": "the same with keep-2",
}
KEEPING = ("keep", "keep-2", "over", "over-2", "keeper", "compactor")
"""The events and scenarios with a drop that keeps the files. Older releases can't do that."""
SCENARIOS = {
    "dropper": "the process that drops the table is held at each request, while others append, drop, and create",
    "keeper": "the same for a drop that keeps the files",
    "creator": "a process that creates the table is held at each request, while others create, use, and drop it",
    "compactor": "a process that compacts the table is held at each request, while others commit, and drop it",
    "stale": "two writers hold the old table when it is dropped and created again; one is held after its commit",
    "cold": "a new process opens the new table beside a version that a writer of the old one left",
    "unmarked": "the same, but the table was dropped by deleting its files, so that the new one starts at version 1",
    "below": "versions of a dropped table lie below its marker, with its hint and head, as 0.7.0 leaves them",
    "gap": "the metadata file before the newest version is missing",
    "undeleted": "expiry has committed, but the metadata file of the writer's version is still there",
    "unclear": "the PUT that commits gets no clear answer, or arrives twice",
    "again": "a batch is sent again after many commits by others, when its snapshot has expired",
    "numbered": "a batch with a number is sent again under another id, after many commits by others",
    "takeback": "a writer deletes the version it wrote after the drop, and goes on when others have written more",
    "retention": "a process that drops old partitions is held, while others append a reading of a new series as old",
    "index": "a process that changes the last-value index or the rows is held at its commit, while others do the same",
    "restart": "a rollup is refreshed after a rollback of its table, beside a refresh that began before the rollback",
    "staged": "another engine that creates a table with its first rows is held, while others create, use, and drop it",
    "purger": "the process that drops the table is held, while another engine creates one with its first rows",
}
LEAST = {
    "dropper": 40,
    "keeper": 20,
    "creator": 20,
    "compactor": 20,
    "numbered": 6,
    "index": 4,
    "cold": 4,
    "unclear": 4,
    "below": 4,
    "gap": 3,
    "staged": 40,
    "purger": 40,
}
"""The fewest orders that these have; the others in ``SCENARIOS`` have 2. A group that runs fewer has failed: it has
missed what it is about."""
STAGED = ("staged", "purger")
"""The scenarios with another engine, PyIceberg, which needs a catalog (``timelake-catalog``). Older releases don't look
for what it reserves."""
NOT_JS = ("dropper", "keeper", "creator", "compactor", "unread", "numbered", "restart", *STAGED)
"""What the JavaScript writer is never in: it creates, drops, and compacts no tables, holds one only once it has
appended, has no option for the number of a batch, and refreshes no rollups."""
QUICK = (
    *(f"fresh/{e}" for e in ("many", "lose", "drop-0", "used-2", "keep", "over-2")),
    *(f"behind/{e}" for e in ("one", "many", "kill", "drop", "drop-5")),
    "unread/one",
    *(f"expiring/{e}" for e in ("drop-5", "over")),
    *SCENARIOS,
)
"""The groups of the quick set, of which it takes the first request, the commit, the first delete of old metadata, and
the last request."""

MISSING = "row missing"
TWICE = "row twice"
UNREADABLE = "unreadable"
DROPPED = "rows of the dropped table"
DELETED = "files of the new table deleted"
LOST = "files deleted of a table that was dropped without them"
UNTRUE = "reported as written, but the table was dropped"
STUCK = "the writer can't go on"
BLOCKED = "others can't go on"
LEFT = "something is left of the dropped table"
KEPT = "its files are still there"
"""The error of a drop that found another table under the name before it had deleted the files."""
MAYBE = "its files may still be there"
"""The same, where another process had dropped the table, too, and the drop can't tell whose the files are."""
CHANGED = "the table changed while it was dropped"
"""The error of a drop that found no table, only its place reserved, and then the table that this was for."""
REPEATED = "the client sent the PUT again by itself"
UNREAD = "a DELETE without a look at the file since the one before"
TAKEN_BACK = "rows that a rollback has taken back"
INDEX = "the last-value index has other series or times than the rows"
REFUSED = "the engine was told that its table isn't there, for no reason that it knows"
FALSE = "the engine was told something that isn't so"
BROKEN = "the check failed"
NOTICED = "the writer noticed the drop, and left no version"
"""Not what a ``left`` order is about: it doesn't count as right, and at the commit itself it is a failure."""

BY_HAND = "a file of a table dropped without a marker has to be deleted by hand"
BY_HINT = "the client can't list, and goes by the hint and the head that Timelake 0.7.0 left (#326)"

BATCH = "batch-w"
"""The id of the batch that the writer appends."""
PATIENCE = 20
"""Seconds to wait for a process to come to the request it is held at."""
PAST = 8
"""Commits by others that take a new table past what a writer of the old one can have left (v6), if it starts at v1."""
TRIES = 3
"""An append doesn't make the same number of requests every time: how often to try."""

CONSEQUENCES = frozenset({UNREADABLE, STUCK, BLOCKED, UNTRUE})
"""What else goes wrong with a table that can't be read."""

UNKNOWN = "commit outcome unknown"
"""What an error says when a writer can't tell whether its rows are in the table."""


def bugs(*, js: bool) -> list[Bug]:
    """The open bugs that orders with a writer can run into."""
    return [bug for bug in BUGS if js or not bug.js]


def groups() -> list[str]:
    """All groups of orders."""
    return [f"{p}/{e}" for p in POSITIONS for e in EVENTS] + list(SCENARIOS)


@dataclass
class Result:
    """What one order led to."""

    group: str
    order: str
    request: str = ""
    """The request the process was held at."""
    committed: bool = False
    """Whether the writer had written its version by then."""
    wrong: list[str] = field(default_factory=list)
    known: list[str] = field(default_factory=list)
    """Known limits and open bugs it ran into."""
    notes: list[str] = field(default_factory=list)
    answers: dict[str, str] = field(default_factory=dict)
    """What processes were told, for the groups in which more than one answer is right."""
    seconds: float = 0

    def told(self, who: str, answer: dict[str, Any]) -> None:
        """Notes what a process was told."""
        self.answers[who] = answer.get("error", "ok")

    def add(self, problem: str, note: str) -> None:
        """Notes a problem, once."""
        if problem not in self.wrong:
            self.wrong.append(problem)
            self.notes.append(note)

    def compare(self, answer: dict[str, Any], want: dict[str, int], when: str, others: str = DROPPED) -> None:
        """Compares what a lake reads with the rows that must be there. ``others``: what it is if there are more."""
        if "error" in answer:
            self.add(UNREADABLE, f"{when}: {answer['error'][:200]}")
            return
        got = answer["ok"]
        note = f"{when}: {got}, not {want}"
        if any(got.get(name, 0) < n for name, n in want.items()):
            self.add(MISSING, note)
        if any(got.get(name, 0) > n for name, n in want.items()):
            self.add(TWICE, note)
        if set(got) - set(want):
            self.add(others, note)

    def expect(self, answer: dict[str, Any], problem: str, what: str) -> bool:
        """Notes a command that failed; returns whether it worked."""
        if "error" in answer:
            self.add(problem, f"{what}: {answer['error'][:200]}")
        return "ok" in answer


@dataclass(frozen=True)
class Bug:
    """An open bug that some orders run into. They are reported with it, not counted as wrong."""

    name: str
    issue: int
    groups: str
    """A pattern for the groups."""
    requests: str
    """A pattern for the request the process was held at."""
    problems: frozenset[str]
    """One of them shows it is this bug. Beside them, only what follows from it is explained (``CONSEQUENCES``)."""
    js: bool = False
    """Only with the JavaScript writer and the TypeScript client."""
    orders: str = ".*"
    """A pattern for the orders of the groups."""

    def __str__(self) -> str:
        return f"{self.name} (#{self.issue})"

    def shown_by(self) -> list[str]:
        """The groups that run into it."""
        return [name for name in groups() if re.fullmatch(self.groups, name)]

    def explains(self, result: Result) -> bool:
        """Whether an order ran into it."""
        return bool(
            self.problems & set(result.wrong)
            and set(result.wrong) <= self.problems | CONSEQUENCES
            and re.fullmatch(self.groups, result.group)
            and re.fullmatch(self.requests, result.request)
            and re.fullmatch(self.orders, result.order)
        )


BUGS: tuple[Bug, ...] = ()
"""Take an entry out when its bug is fixed: the test of the quick set fails until then."""


@dataclass(frozen=True)
class Life:
    """How long a table keeps old metadata."""

    many: int
    """Commits after which the metadata of the version before them is deleted, and its snapshot is gone."""
    properties: dict[str, str]


DEFAULT = Life(150, {})
SHORT = Life(40, {"timelake.max-snapshots": "5", "write.metadata.previous-versions-max": "3"})
"""The same with fewer commits: for the quick set."""


@dataclass(frozen=True)
class State:
    """The lake at some point."""

    objects: dict[str, bytes]
    rows: dict[str, int]
    version: int


@dataclass(frozen=True)
class Step:
    """A request at which a process is held, by what it does.

    Its number would be another one if the process made a request more before it, or sent two at once the other way
    round, and then it would be held at something else.
    """

    kinds: tuple[str, ...]
    """What it does (``Request.kind``): one of these."""
    nth: int = 1
    """Which of the requests that do so."""

    @override
    def __str__(self) -> str:
        return " or ".join(self.kinds) + (f" {self.nth}" if self.nth > 1 else "")

    @staticmethod
    def of(request: Request, sent: Sequence[Request], *others: str) -> Step:
        """The step that this one of the requests ``sent`` is. ``others`` are kinds that may come in its place."""
        kinds = tuple(dict.fromkeys((request.kind, *others)))
        return Step(kinds, sum(r.kind in kinds and r.number <= request.number for r in sent))

    def finder(self) -> Callable[[Request], bool]:
        """A function that is given each request, and returns whether it is this one."""
        found = count(1)
        return lambda r: r.kind in self.kinds and next(found) == self.nth


COMMIT = Step(("PUT v",))
"""The first version of a table that a process writes."""


def shared(some: Iterable[Request], sent: Sequence[Request], runs: Iterable[Sequence[Request]]) -> list[Step]:
    """The steps that ``some`` of the requests ``sent`` are, if all these runs of the same work have them."""
    steps, runs = [Step.of(r, sent) for r in some], list(runs)
    return [step for step in steps if all(any(map(step.finder(), run)) for run in runs)]


AT_ONCE = ("PUT hint", "GET head", "PUT head")
"""What a commit does in the end, side by side."""


@dataclass(frozen=True)
class Steps:
    """The requests of an append at which a writer is held."""

    tried: list[Step]
    commit: Step
    """The one that writes the table's new version."""
    last: Step
    """The last one. The hint and the head are written at once: the first of their requests, so that all are held."""
    pruned: Step | None = None
    """The one that deletes old metadata, if each of the appends does that."""

    @staticmethod
    def of(appends: Sequence[Sequence[Request]]) -> Steps | None:
        """The steps of these appends, given the requests of each; ``None`` if one writes no version."""
        sent = min(appends, key=len)
        written = [r.number for r in sent if r.kind == "PUT v"]
        if not all(any(r.kind == "PUT v" for r in append) for append in appends):
            return None
        reads = {r.number for r in sent if r.method == "GET" and not r.listing}
        tried = [r for r in sent if len(sent) <= FEW or not {r.number - 1, r.number} <= reads]
        at_once = list(takewhile(lambda r: r.kind in AT_ONCE, reversed(sent)))
        last = Step.of(at_once[-1], sent, *AT_ONCE) if at_once else Step.of(sent[-1], sent)
        pruned = [r for r in sent if r.number > written[0] and r.deletes(".metadata.json")]
        pruning = next(iter(shared(pruned[:1], sent, appends)), None)
        return Steps(shared(tried, sent, appends), COMMIT, last, pruning)

    def quick(self) -> list[Step]:
        """The ones that the quick set takes."""
        return list(dict.fromkeys(s for s in (self.tried[0], self.commit, self.pruned, self.last) if s))


def held_from(step: Step) -> Rule:
    """Holds a request, and all that follow."""
    is_it, held = step.finder(), False

    def rule(request: Request) -> Fate:
        nonlocal held
        held = held or is_it(request)
        return Fate.HOLD if held else Fate.SERVE

    return rule


def at_any(_request: Request) -> Fate:
    """Holds every request."""
    return Fate.HOLD


def at_version(request: Request) -> Fate:
    """Holds the PUT of a table's version."""
    return Fate.HOLD if request.method == "PUT" and request.version else Fate.SERVE


def only(step: Step, fate: Fate) -> Rule:
    """Does something to one request."""
    is_it = step.finder()
    return lambda r: fate if is_it(r) else Fate.SERVE


def versions(keys: Iterable[str]) -> list[int]:
    """The table versions whose metadata files are among these keys."""
    return [v for key in keys if (v := Request(0, "", key).version)]


def data_files(manifest: ManifestFile, files: FileIO) -> set[str]:
    """The locations of the data files in a manifest that are part of the table."""
    return {entry.data_file.file_path for entry in manifest.fetch_manifest_entry(files)}


def used_by(metadata_file: bytes, files: FileIO, known: dict[str, set[str]]) -> set[str]:
    """The locations of the files that a version of the table refers to. ``known``: those of a manifest list."""
    metadata = TableMetadataUtil.parse_raw(metadata_file.decode())
    found = {entry.metadata_file for entry in metadata.metadata_log}
    for snapshot in metadata.snapshots:
        if snapshot.manifest_list not in known:
            manifests = {m.manifest_path: data_files(m, files) for m in snapshot.manifests(files)}
            known[snapshot.manifest_list] = {snapshot.manifest_list, *manifests}.union(*manifests.values())
        summary = snapshot.summary.additional_properties.values() if snapshot.summary else ()
        found |= known[snapshot.manifest_list] | {value for value in summary if value.startswith("s3://")}
    return found


CLIENT = Path(__file__).parents[2] / "packages" / "timelake-client" / "src" / "index.ts"


def js_client(server: Server) -> Process:
    """The same with the JavaScript writer (``orders_process.mjs``)."""
    script, url = Path(__file__).with_name("orders_process.mjs"), server.options()["aws_endpoint"]
    return Process(["bun", str(script), str(CLIENT), url, ROOT])


def client(server: Server, engine: Path | None) -> Process:
    """A process that uses Timelake (``orders_process.py``) on a server."""
    return python(Path(__file__).with_name("orders_process.py"), [ROOT, json.dumps(server.options())], engine)


class Engine(Process):
    """Another engine (``orders_catalog.py``) with a catalog of its own. The requests of both go through a server."""

    def __init__(self, program: Path, server: Server) -> None:
        options = server.options()
        given = [part for key, value in options.items() for part in ("-o", f"{key}={value}")]
        command = [str(program), "--warehouse", ROOT, "--listen", "127.0.0.1:0", *given]
        self.catalog = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        address = self.catalog.stdout.readline() if self.catalog.stdout else ""
        if " at " not in address:
            msg = f"{program} doesn't serve: it ended with {self.catalog.wait()}"
            raise CheckError(msg)
        files = json.dumps(server.pyiceberg_properties())
        script = Path(__file__).with_name("orders_catalog.py")
        super().__init__(
            [sys.executable, str(script), address.split(" at ")[1].split()[0], files, str(self.catalog.pid)]
        )

    @override
    def kill(self) -> None:
        super().kill()
        self.catalog.kill()
        self.catalog.wait()
        if self.catalog.stdout:
            self.catalog.stdout.close()


def built_catalog() -> Path | None:
    """The catalog's program as it was built last (``cargo build -p timelake-catalog``), if it was."""
    target = Path(os.environ.get("CARGO_TARGET_DIR", Path(__file__).parents[2] / "target"))
    built = [path for kind in ("debug", "release") if (path := target / kind / "timelake-catalog").exists()]
    return max(built, key=lambda path: path.stat().st_mtime, default=None)


class Orders:
    """The server, the processes, and the states of the table that orders start from."""

    def __init__(self, options: Options) -> None:
        engine, others, js = options.engine, options.others, options.js
        self.life, self.js, self.keeps = SHORT if options.quick else DEFAULT, js, others is None
        self.catalog = options.catalog
        self.bugs = bugs(js=js)
        self.bucket, self.gate = Bucket(), Gate()
        self.engine, self.others = engine, others or engine
        self.gated, self.direct = Server(self.bucket, self.gate), Server(self.bucket)
        self.reader, self.holder, self.late, self.dropping = self.clients()
        self.writers: list[Process] = []
        self.states: dict[str, State] = {}
        self.known_steps: dict[str, Steps] = {}
        self.file_io = self.direct.file_io
        self.in_manifests: dict[str, set[str]] = {}
        self.save("fresh", None, 4)

    def clients(self) -> tuple[Process, Process, Process, Process]:
        """The processes beside the writer: one reads, one commits, one opens late, and one drops."""
        reader, holder = client(self.direct, self.engine), client(self.direct, self.others)
        late = js_client(self.direct) if self.js else client(self.direct, self.others)
        return reader, holder, late, client(self.direct, self.others) if self.js else late  # JavaScript can't drop

    def close(self) -> None:
        """Ends the processes and the servers."""
        self.gate.reset()
        for process in (self.reader, self.holder, self.late, self.dropping, *self.writers):
            process.kill()
        self.gated.close()
        self.direct.close()

    # States of the table

    def save(
        self, name: str, start: str | None, commits: int, rows: str = "old", left: dict[str, bytes] | None = None
    ) -> State:
        """Makes a state: another one, or a new table beside what is ``left`` of others, and more commits by others."""
        before = self.states[start].rows if start else {}
        if start:
            self.bucket.restore(self.states[start].objects)
            self.holder.do("open", TABLE)
        else:
            self.bucket.restore(left or {})
            self.holder.do("create", TABLE, **self.life.properties)
        done = before.get(rows, 0)
        if commits:
            self.holder.do("many", rows, done, commits)
        self.direct.gate.settle()
        total = before | ({rows: done + commits} if commits else {})
        self.states[name] = State(self.objects(), total, self.reader.do("newest", TABLE))
        return self.states[name]

    def objects(self) -> dict[str, bytes]:
        """The lake now."""
        with self.bucket.lock:
            return dict(self.bucket.objects)

    def files(self) -> set[str]:
        """The names of the table's files now."""
        return {key.removeprefix(FILES) for key in self.objects() if key.startswith(FILES)}

    def advance(self, old: str, new: str) -> None:
        """Goes from a state to a later one, as the commits of others would: what a writer uploaded since stays."""
        before, after = self.states[old].objects, self.states[new].objects
        with self.bucket.lock:
            now = {k: v for k, v in self.bucket.objects.items() if k in after or k not in before}
            now |= {k: v for k, v in after.items() if k not in now or k.endswith(MUTABLE)}
            self.bucket.objects = now

    def versions(self) -> dict[int, str]:
        """The names of the table's metadata files now, by version."""
        return {r.version: r.key for key in self.objects() if (r := Request(0, "", key)).version}

    def drop(self, **options: bool) -> None:
        """Drops the table in another process."""
        self.dropping.do("open", TABLE)
        self.dropping.do("drop", TABLE, **options)

    def kept_files(self) -> set[str]:
        """The files that the last version refers to of each table that was dropped without its files."""
        objects, versions = self.objects(), self.versions()
        kept = {v: objects[key] for v, key in versions.items() if b'"timelake-files-kept"' in objects[key]}
        # What reserves the place of a table repeats the marker below.
        dropped = [v - 1 for v, marker in kept.items() if b'"timelake-reserved-for"' not in marker]
        used = {file for v in dropped for file in used_by(objects[versions[v]], self.file_io, self.in_manifests)}
        return {versions[v] for v in dropped} | {file.removeprefix(f"s3://{BUCKET}/") for file in used}

    def compare_kept(self, result: Result, kept: AbstractSet[str], when: str) -> None:
        """Compares the files there with those that nothing may delete."""
        if gone := kept - self.objects().keys():
            result.add(LOST, f"{when}: {sorted(key.removeprefix(FILES) for key in gone)[:4]}")

    def erase(self) -> None:
        """Deletes the table's files, as a drop by Timelake 0.7.0 does: nothing says that there was one.

        By then the hint and the head of the last commit are written. The engine's tests have late ones.
        """
        self.direct.gate.settle()
        with self.bucket.lock:
            self.bucket.objects = {k: v for k, v in self.bucket.objects.items() if not k.startswith(FILES)}

    def create(self, commits: int) -> State:
        """Creates the table again, with some commits by others. Made once for each version it starts at."""
        now, before = self.objects(), self.versions()
        left = {key: now[key] for key in before.values()}
        old = {key for version, key in before.items() if version < max(before)}  # there if its files were kept
        name = f"new {commits} after {max(before, default=0)}" + (", files kept" if old else "")
        if name not in self.states:
            state = self.save(name, None, commits, "new", left)
            objects = {key: data for key, data in state.objects.items() if key not in old}
            self.states[name] = replace(state, objects=objects)
        self.bucket.restore(now | self.states[name].objects)
        self.require(self.reader.do("newest", TABLE) == self.states[name].version, "the new table isn't there")
        return self.states[name]

    def new_files(self, state: State) -> set[str]:
        """The names of the files of a table's state."""
        return {key.removeprefix(FILES) for key in state.objects if key.startswith(FILES)}

    def state(self, name: str) -> State:
        """A state that a writer or others are in, made when it is first asked for."""
        if name not in self.states:
            if name == "expiring":
                self.expiring()
            elif name == "behind":  # with the two versions after the writer's as they were before they expired
                self.save("two more", "fresh", 2)
                self.save(name, "two more", self.life.many - 2)
            else:
                self.save(name, "fresh", self.life.many)
        return self.states[name]

    def require(self, happened: object, what: str) -> None:
        """Fails the check if an order isn't in the situation it is about: it would say nothing about it."""
        if not happened:
            msg = f"not the situation to check: {what}"
            raise CheckError(msg)

    def forgotten(self, version: int) -> bool:
        """Whether a version's metadata file is deleted."""
        return f"metadata/v{version}.metadata.json" not in self.files()

    def remembers(self, batch: str) -> bool:
        """Whether the newest metadata still has the snapshot of a batch."""
        newest = max(self.versions().items())[1]
        return f'"{batch}"'.encode() in self.objects()[newest]

    def snapshot(self) -> int:
        """The id of the table's newest snapshot."""
        newest = max(self.versions().items())[1]
        return int(json.loads(self.objects()[newest])["current-snapshot-id"])

    def expiring(self) -> None:
        """Finds the commit after which old metadata is deleted, by trying."""
        self.bucket.restore(self.states["fresh"].objects)
        writer = self.writer()
        writer.do("open", TABLE)
        for number in range(1, 2 * self.life.many):
            self.gate.reset()
            writer.do("append", "old", 1000 + number)
            self.gate.settle()
            if any(r.deletes(".metadata.json") for r, _ in self.gate.served):
                break
        else:
            msg = "no commit deleted metadata"
            raise CheckError(msg)
        writer.kill()
        self.save("expiring", "fresh", number - 1)

    # One order

    def writer(self) -> Process:
        """A process whose requests go through the gate."""
        self.end_writer()
        self.writers = [self.new(self.gated)]
        return self.writers[0]

    def new(self, server: Server) -> Process:
        """A process of the kind that is checked."""
        return js_client(server) if self.js else client(server, self.engine)

    def end_writer(self) -> None:
        """Ends the last writer, and lets what it had sent arrive before anything else happens."""
        for old in self.writers:
            old.kill()
        self.gate.open()
        self.gate.settle(until=lambda: not self.gate.active)
        self.gate.reset()

    def start(self, position: str) -> tuple[Process, State]:
        """The table and its writer in a position; returns the state that others see."""
        held = self.state(position if position in {"fresh", "expiring"} else "fresh")
        now = self.state("behind") if position in {"behind", "unread"} else held
        self.end_writer()
        self.bucket.restore(held.objects)
        writer = self.writer()
        writer.do("open", TABLE)
        if position != "unread":
            writer.do("warm")
        if now is not held:
            self.advance("fresh", "behind")
            gone = self.forgotten(held.version) and self.forgotten(held.version + 1)
            self.require(gone, "the metadata of the writer's version is still there")
        return writer, now

    def requests(self, position: str) -> list[Request]:
        """The requests of an append in a position."""
        writer, _ = self.start(position)
        self.gate.reset()
        writer.call("append", "w", 0, BATCH)
        self.gate.settle()
        return sorted((r for r, _ in self.gate.served), key=lambda r: r.number)

    def steps(self, position: str) -> Steps:
        """The requests of an append at which a writer is held, for a position."""
        if position not in self.known_steps:
            steps = Steps.of([self.requests(position) for _ in range(TRIES)])
            if steps is None or (position == "expiring" and not steps.pruned):
                msg = f"an append that writes no version, or deletes no old metadata: {steps}"
                raise CheckError(msg)
            self.known_steps[position] = steps
        return self.known_steps[position]

    def rows(self) -> dict[str, Any]:
        """What a new lake reads."""
        return self.reader.call("read", TABLE)

    def go_on(self, result: Result, want: dict[str, int], *, past: int = 0) -> None:
        """Others commit past whatever was left: one that has the table open, then one that opens it now.

        With ``past``, the first one makes that many commits, and each is read: a version that a writer of a dropped
        table left matters to the new one when its own versions come to that number.
        """
        opened = self.late.call("open", TABLE)
        for number in range(past or 1):
            if not result.expect(self.holder.call("append", "holder", number), BLOCKED, "holder"):
                break
            want["holder"] = number + 1
            result.compare(self.rows(), want, f"after commit {number + 1} of others")
        answer = opened if "error" in opened else self.late.call("append", "late", 0)
        if result.expect(answer, BLOCKED, "late"):
            want["late"] = 1
        result.compare(self.rows(), want, "in the end")

    def append(self, position: str, event: str, step: Step) -> Result:
        """One append, and an event while it is held at a request."""
        result = Result(f"{position}/{event}", str(step))
        if event == "many":
            self.state("behind")
        for _ in range(TRIES):
            writer, state = self.start(position)
            fates = {"refuse": Fate.REFUSE, "lose": Fate.LOSE}
            self.gate.reset(only(step, fates[event]) if event in fates else held_from(step))
            writer.send("append", "w", 0, BATCH)
            if self.gate.reached.wait(PATIENCE):
                break
        self.require(self.gate.met and self.gate.met.kind in step.kinds, f"held at {self.gate.met}, not at {step}")
        result.request, result.committed = str(self.gate.met), self.gate.committed
        if event.startswith(("drop", "used", "left", "keep", "over")):
            self.dropped(result, writer, event)
        else:
            self.kept(result, writer, event, position, dict(state.rows))
        return result

    def kept(self, result: Result, writer: Process, event: str, position: str, want: dict[str, int]) -> None:
        """The rest of an order in which the table stays."""
        self.others_commit(event, position, want, committed=result.committed)
        if event == "kill":
            writer.kill()
        self.gate.open()
        answer = {} if event == "kill" else writer.answer()
        self.gate.settle()
        status = next((status for r, status in self.gate.served if r is self.gate.met), None)
        self.require(status, "the request never reached the store")
        self.require(event != "refuse" or status == 403, "the request wasn't refused")
        want["w"] = 1
        if "ok" in answer:
            result.compare(self.rows(), want, "after the append")
        elif answer:
            writer.call("refresh")
            result.expect(writer.call("append", "w", 0, BATCH), STUCK, f"after {answer['error'][:80]}, sent again")
        self.late.do("open", TABLE)
        result.expect(self.late.call("append", "w", 0, BATCH), STUCK, "sent again by a new process")
        self.go_on(result, want)

    def others_commit(self, event: str, position: str, want: dict[str, int], *, committed: bool) -> None:
        """What others commit while the writer is held."""
        if event == "many" and position == "fresh" and not committed:  # the same as committing now, only faster
            self.advance("fresh", "behind")
            want |= self.state("behind").rows
        self.holder.do("open", TABLE)
        newest = self.reader.do("newest", TABLE)
        if event == "one" or (event == "many" and (committed or position != "fresh")):
            commits = 1 if event == "one" else self.life.many
            self.holder.do("many", "old", 5000, commits)
            want["old"] += commits
            self.require(self.reader.do("newest", TABLE) >= newest + commits, "the others' commits aren't there")
        if event == "many":
            held = newest if committed or position != "fresh" else self.state("fresh").version + 1
            self.require(self.forgotten(held), f"the metadata of v{held} is still there")
            self.require(not committed or not self.remembers(BATCH), "the table still knows the batch")

    def dropped(self, result: Result, writer: Process, event: str) -> None:
        """The rest of an order in which the table is dropped, and created again."""
        if event.startswith(("used", "left", "over")):
            self.holder.do("open", TABLE)
            self.holder.do("many", "old", 5000, 1)
        keeps = event.startswith(("keep", "over"))
        self.drop(**{"keep_files": True} if keeps else {})
        kept = self.kept_files()
        self.require(bool(kept) == keeps, f"{len(kept)} files are kept")
        new = self.create(int(event.rsplit("-", 1)[1])) if "-" in event else None
        if event.startswith("left"):
            if not self.leave(result):
                commit = self.steps(result.group.split("/")[0]).commit
                self.require(result.order != str(commit), "no version is left behind")
                result.known.append(NOTICED)
            answer: dict[str, Any] = {}
        else:
            self.gate.open()
            answer = writer.answer()
            self.gate.settle()
        if answer.get("ok") and not result.committed:  # a compaction reports no version
            result.add(UNTRUE, f"answer: version {answer['ok']}")
        self.compare_kept(result, kept, "when the writer has ended")
        if not new:
            result.expect(self.gone(files_kept=keeps), LEFT, "the dropped table")
            new = self.create(0)
        self.holder.do("open", TABLE)
        if gone := self.new_files(new) - self.files():
            result.add(DELETED, f"deleted: {sorted(gone)[:4]}")
        want = dict(new.rows)
        result.compare(self.rows(), want, "the new table")
        if answer:
            writer.call("refresh")
            if result.expect(writer.call("append", "after", 0), STUCK, "after a refresh"):
                want["after"] = 1
        self.go_on(result, want, past=PAST)
        self.compare_kept(result, kept, "in the end")

    def gone(self, *, files_kept: bool = False) -> dict[str, Any]:
        """An error if a new lake finds the table that was dropped, or a version of it is left that wasn't kept."""
        found = self.rows()
        if "ok" in found:
            return {"error": f"a new lake reads {found['ok']}"}
        if files_kept:
            return {"ok": None}
        left = {version: self.objects()[key] for version, key in self.versions().items()}
        tables = [version for version, metadata in left.items() if b'"table-uuid"' in metadata]
        return {"error": f"the versions {sorted(tables)} are left"} if tables else {"ok": None}

    def leave(self, result: Result) -> bool:
        """Lets the writer go on until it has written its version, and ends it there; returns whether it did."""
        self.gate.open(lambda _: Fate.HOLD if self.gate.committed else Fate.SERVE)
        self.gate.settle(quiet=1, until=lambda: self.gate.committed)  # or until it gives up
        written = [r.key for r, status in self.gate.served if r.method == "PUT" and r.version and status == 200]
        self.end_writer()
        self.require(all(key in self.bucket.objects for key in written), "the writer took its version back")
        result.notes.append("its version is left behind" if written else "it wrote no version")
        return bool(written)

    # Orders with more than one held request

    def at_commit(self) -> Process:
        """A writer that has made all its checks, and is held at the PUT of its version. Others have committed one more.

        So the number of its version is free once the table is dropped.
        """
        commit = self.steps("fresh").commit
        writer, _ = self.start("fresh")
        self.gate.reset(held_from(commit))
        writer.send("append", "w", 0, BATCH)
        self.require(self.gate.reached.wait(PATIENCE), "the writer never came to its commit")
        self.holder.do("open", TABLE)
        self.holder.do("many", "old", 5000, 1)
        return writer

    def unread(self, name: str) -> list[Request]:
        """The held process's DELETEs of a file that it hasn't read since the DELETE before."""
        found, read = [], False
        for request, _ in self.gate.served:
            if request.deletes(name):
                if not read:
                    found.append(request)
                read = False
            elif request.method == "GET" and request.key.endswith(name):
                read = True
        return found

    def leftover(self, commits: int) -> dict[str, int]:
        """A new table, and in it the version that a writer of the old one wrote before it ended; returns its rows."""
        self.at_commit()
        self.drop()
        new = self.create(commits)
        self.require(self.leave(Result("", "")), "no version is left behind")
        return dict(new.rows)

    def steps_of(self, command: str, position: str | dict[str, bytes] | None = None, **options: bool) -> list[Step]:
        """The requests of a process that creates the table, or does something with it in a position.

        That can also be what is in the bucket.
        """
        runs = []
        for _ in range(TRIES):
            if isinstance(position, str):
                process, _ = self.start(position)
            else:
                self.end_writer()
                self.bucket.restore(position or {})
                process = self.writer()
            self.gate.reset()
            process.do(command, TABLE, **options)
            self.gate.settle()
            runs.append(sorted((r for r, _ in self.gate.served), key=lambda r: r.number))
        sent = min(runs, key=len)
        return shared(sent, sent, runs)

    def hold(self, process: Process, command: str, step: Step, *more: object, **options: bool) -> None:
        """Sends a command about the table to a process, and holds it at a request."""
        self.gate.reset(held_from(step))
        process.send(command, TABLE, *more, **options)
        self.require(self.gate.reached.wait(PATIENCE), f"the {command} never came to {step}")

    def dropper(self) -> Iterator[Result]:
        """The process that drops the table is held, while others do something with it."""
        return self.drops("dropper")

    def keeper(self) -> Iterator[Result]:
        """The same with a drop that keeps the files: it deletes nothing, whatever others do."""
        return self.drops("keeper", keep_files=True)

    def drops(self, group: str, **options: bool) -> Iterator[Result]:
        """The orders with a drop that is held at each of its requests."""
        self.state("behind")  # made before an order needs it, as that changes the lake
        steps = self.steps_of("drop", "fresh", **options)
        deletes = Step(("DELETE v",)) in steps
        self.require(COMMIT in steps and deletes != bool(options), f"a drop with no marker, or no delete: {steps}")
        for event in ("append", "create", "drop", *(("keep", "next") if self.keeps else ()), "many"):
            for step in steps:
                result = Result(group, f"{event} at {step}")
                process, state = self.start("fresh")
                self.holder.do("open", TABLE)
                self.hold(process, "drop", step, **options)
                result.request = str(self.gate.met)
                marked = max(self.versions()) > state.version
                if event == "many" and marked:
                    break  # others can't commit any more
                want = self.meanwhile(event, result)
                self.direct.gate.settle()
                read = any(r.method == "GET" and not r.listing for r, _ in self.gate.served)
                # The head has the same name for every table, so a drop can delete the one that the next table has just
                # written. Nobody reads the head of a dropped table, and one that is taken back does without it.
                there = {key for key in self.objects() if not key.endswith("/timelake-head")}
                self.gate.open()
                answer = process.answer()
                self.gate.settle()
                if event in {"drop", "keep"} and not read and "ok" not in self.rows():
                    want = {}  # it hadn't seen which table is there: it dropped the new one, too
                if options or (event == "next" and read):
                    self.compare_kept(result, there, "when the drop has ended")
                self.compare_dropped(result, answer, state, others=bool(want) or event == "next", **options)
                kept = set() if result.wrong else self.kept_files()
                if not want:
                    result.expect(process.call("create", TABLE), STUCK, "create")
                result.compare(self.rows(), want, "the new table")
                if "ok" in (late := self.holder.call("append", "w", 1)):
                    result.add(UNTRUE, f"the old handle wrote version {late['ok']}")
                self.holder.call("open", TABLE)
                self.go_on(result, want, past=PAST)
                self.compare_kept(result, kept, "in the end")
                yield result

    def compare_dropped(
        self, result: Result, answer: dict[str, Any], old: State, *, others: bool, keep_files: bool = False
    ) -> None:
        """Compares what a drop says of the old table's files with what is there. ``others``: there was a new one."""
        left = {key for key in old.objects if "/data/" in key} & self.objects().keys()
        error = answer.get("error", "")
        if "ok" in answer and left and not keep_files:
            result.add(LEFT, f"the drop doesn't say so: {sorted(left)}")
        elif not (others and not keep_files and (MAYBE in error or (left and KEPT in error))):
            result.expect(answer, STUCK, "drop")

    def meanwhile(self, event: str, result: Result) -> dict[str, int]:
        """What others do while a process that drops the table is held; returns the rows of the next table, if any."""
        if event == "many":
            self.advance("fresh", "behind")
        if event in {"append", "many"}:
            answer = self.holder.call("append", "w", 0, BATCH)
            self.require(event == "append" or "error" in answer or answer["ok"] > PAST, "no version has expired")
            return {}
        if event in {"drop", "next"}:
            result.expect(self.late.call("drop", TABLE), STUCK, "another drop")
        elif event == "keep":
            result.expect(self.late.call("drop", TABLE, keep_files=True), STUCK, "another drop")
        if "error" in self.late.call("create", TABLE):
            self.require(event == "create", "the table is there after a drop")
            return {}  # the old one is there still
        self.late.do("many", "new", 0, 3)
        if event == "next":
            result.expect(self.late.call("drop", TABLE, keep_files=True), STUCK, "a drop of the next table")
            return {}
        return {"new": 3}

    def compactor(self) -> Iterator[Result]:
        """The process that compacts the table is held, while others drop it and keep its files."""
        steps = self.steps_of("compact", "fresh")
        self.require(COMMIT in steps, f"a compaction that writes no version: {steps}")
        for event in ("keep", "over", "over-2"):
            for step in steps:
                result = Result("compactor", f"{event} at {step}")
                process, _ = self.start("fresh")
                self.hold(process, "compact", step)
                result.request, result.committed = str(self.gate.met), self.gate.committed
                self.dropped(result, process, event)
                yield result

    def creator(self) -> Iterator[Result]:
        """The process that creates the table is held, while others create it, append, and drop it."""
        steps = self.steps_of("create")
        self.require(COMMIT in steps, f"a create that writes no version: {steps}")
        for keeps, ends in product((False, True) if self.keeps else (False,), (False, True)):
            for step in steps:
                what = ", and ends once it has written its version" * ends + ", the files are kept" * keeps
                result = Result("creator", f"held at {step}{what}")
                self.end_writer()
                self.bucket.restore({})
                process = self.writer()
                self.hold(process, "create", step)
                result.request, result.committed = str(self.gate.met), self.gate.committed
                if result.expect(self.late.call("open" if result.committed else "create", TABLE), STUCK, "create"):
                    self.late.do("many", "old", 0, 3)
                options = {"keep_files": True} if keeps else {}
                result.expect(self.late.call("drop", TABLE, **options), STUCK, "drop")
                kept = self.kept_files()
                if ends and result.committed:
                    self.end_writer()  # its version was dropped with the others
                elif ends:
                    self.leave(result)
                else:
                    self.gate.open()
                    answer = process.answer()
                    # It has created the table, and says that this was dropped since.
                    if not (result.committed and "was dropped" in answer.get("error", "")):
                        result.expect(answer, STUCK, "the create that was held")
                    self.gate.settle()
                self.compare_kept(result, kept, "when the create has ended")
                # It is there again, if that create had not put its version before the drop, and went on from there.
                created = self.late.call("create", TABLE)
                if not created.get("error", "").startswith("FileExistsError:"):
                    result.expect(created, STUCK, "create again")
                result.compare(self.rows(), {}, "the new table")
                self.holder.call("open", TABLE)
                self.go_on(result, {}, past=PAST)
                self.compare_kept(result, kept, "in the end")
                yield result

    def stale(self) -> Iterator[Result]:
        """Two writers of the old table, and a new one."""
        for ends in (False, True):
            result = Result("stale", "the first one ends" if ends else "the first one goes on")
            second = self.new(self.direct)
            self.start("fresh")  # its writer is replaced by the next one
            second.do("open", TABLE)
            second.do("warm")
            first = self.at_commit()
            self.drop()
            want = dict(self.create(3).rows)
            self.holder.do("open", TABLE)
            self.gate.open(lambda _: Fate.HOLD if self.gate.committed else Fate.SERVE)
            self.gate.settle(until=lambda: self.gate.committed)
            result.request, result.committed = str(self.gate.met), self.gate.committed
            self.require(result.committed, "the first one wrote no version")
            answers = [second.call("append", "x", 0, "batch-x")]
            result.compare(self.rows(), want, "after the second one")
            if ends:
                self.end_writer()
            else:
                self.gate.open()
                answers.append(first.answer())
                self.gate.settle()
            for answer in answers:
                if "ok" in answer:
                    result.add(UNTRUE, f"answer: version {answer['ok']}")
            result.compare(self.rows(), want, "after both")
            for name, process in [("x2", second)] if ends else [("x2", second), ("w2", first)]:
                process.call("refresh")
                if result.expect(process.call("append", name, 0), STUCK, "after a refresh"):
                    want[name] = 1
            self.go_on(result, want, past=PAST)
            second.kill()
            yield result

    def cold(self) -> Iterator[Result]:
        """New processes beside a version of the dropped table."""
        for commits in (0, 3):
            for first in ("read", "append"):
                result = Result("cold", f"{first}, the new table has {commits} commits")
                want = self.leftover(commits)
                opened = result.expect(self.late.call("open", TABLE), STUCK, "open")
                if opened and first == "read":
                    result.compare(self.late.call("read", TABLE, new=False), want, "its first read")
                if opened and result.expect(self.late.call("append", "cold", 0), STUCK, "append"):
                    want["cold"] = 1
                result.compare(self.rows(), want, "after it")
                self.holder.call("open", TABLE)
                self.go_on(result, want, past=PAST)
                yield result

    def unmarked(self) -> Iterator[Result]:
        """A version of a table that was dropped without a marker, above those of the next one.

        That can't be told from a table that was created again. So the next one can't go on past that number: a known
        limit. But none of its files may be deleted, and once the file that the error names is gone, it goes on.
        """
        version = self.state("fresh").version
        for where, below in (("right after the newest version", 1), ("further up", 4)):
            result = Result("unmarked", f"the leftover is {where}")
            self.at_commit()
            self.erase()
            new = self.create(version - below)
            self.require(new.version == version + 1 - below, f"the new table is at v{new.version}")
            want = dict(new.rows)
            self.holder.do("open", TABLE)
            self.require(self.leave(result), "no version is left behind")
            for number in range(below - 2):
                if result.expect(self.holder.call("append", "below", number), BLOCKED, "below the leftover"):
                    want["below"] = number + 1
                result.compare(self.rows(), want, f"after commit {number + 1} below the leftover")
            left = f"metadata/v{version + 1}.metadata.json"
            error = self.holder.call("append", "last", 0).get("error", "no error")
            if left not in error:
                result.add(BLOCKED, f"the error doesn't name {left}: {error}")
            if UNKNOWN in error:
                want["last"] = 1  # its version is right below the leftover, which hides it
            if gone := self.new_files(new) - self.files():
                result.add(DELETED, f"deleted: {sorted(gone)[:4]}")
            with self.bucket.lock:
                self.bucket.objects.pop(FILES + left, None)
            result.compare(self.rows(), want, "without the leftover")
            self.go_on(result, want, past=PAST)
            result.known.append(BY_HAND)
            yield result

    def below(self) -> Iterator[Result]:
        """Versions of a dropped table lie below its marker.

        A writer with 0.7.0 leaves them: it doesn't look whether its table is still there, and the numbers after its
        version are free, as the drop has deleted the metadata files that had them.
        """
        self.bucket.restore(self.state("behind").objects)
        self.drop()
        marker = max(self.versions())
        new = self.create(self.life.many)
        for top in (marker - 1, marker - 6):
            left = self.old_versions(top - 1, top)
            newest = max(versions(left))
            self.require(newest < marker, f"the old v{newest} isn't below the marker, v{marker}")
            for first in ("append", "read"):
                yield self.beside(new, left, Result("below", f"{first}, up to v{newest} below v{marker}"), first)

    def beside(self, new: State, left: dict[str, bytes], result: Result, first: str) -> Result:
        """A new process opens a table beside versions of a dropped one, whose are the hint and the head, too.

        The JavaScript client can't list, so it goes by those two. Its first read may find no table (the version they
        name is gone) or the dropped one, whose files are still there: "After a drop, readers that can't list can miss
        the next table, or still read the old one" on the limitations page of the docs. The next commit ends that, and
        an append looks further, so nothing is allowed after one. Rows of both tables are wrong at any time.
        """
        want = dict(new.rows)
        old = {key.removeprefix(FILES) for key in left}
        kept = {key.removeprefix(FILES) for key in new.objects if key.startswith(FILES)} - old
        deleted: list[set[str]] = []
        for others in ({}, left):  # without them, to see what this append deletes anyway
            process = self.writer()
            self.bucket.restore(new.objects | others)
            result.wrong.clear()
            opened = result.expect(process.call("open", TABLE), STUCK, "open")
            if opened and first == "read":
                answer = process.call("read", TABLE, new=False)
                if self.js and others and ("error" in answer or set(answer["ok"]) == {"old"}):
                    result.known.append(BY_HINT)
                else:
                    result.compare(answer, want, "its first read")
            appended = opened and result.expect(process.call("append", "first", 0), STUCK, "append")
            self.require(others or appended, "it can't append without the old versions either")
            self.gate.settle()
            deleted.append(kept - self.files())
        want["first"] = int(appended)
        if wrongly := deleted[1] - deleted[0]:
            result.add(DELETED, f"deleted: {sorted(wrongly)[:4]}")
        result.compare(self.rows(), want, "after it")
        if result.expect(self.holder.call("open", TABLE), BLOCKED, "holder"):
            if result.expect(self.holder.call("many", "old", 5000, self.life.many), BLOCKED, "holder"):
                want["old"] = self.life.many  # enough for the new table to delete old versions
            result.compare(self.rows(), want, "after many commits of others")
        self.go_on(result, want)
        return result

    def old_versions(self, first: int, top: int) -> dict[str, bytes]:
        """What commits of a dropped table wrote from version ``first`` or before on: the drop deleted the rest.

        Up to version ``top``, or the last one before it: some commits are maintenance, and make versions too.
        """
        states = [self.save("old", None, first * 3 // 4)]
        while states[-1].version < top:
            states.append(self.save("old", "old", 1))
        after = states[-1] if states[-1].version == top else states[-2]
        before = next(s for s in reversed(states) if s.version < min(first, after.version))
        return {key: data for key, data in after.objects.items() if before.objects.get(key) != data}

    def gap(self) -> Iterator[Result]:
        """Of the newest six versions the last but one is missing, and those before them."""
        for commits in range(5, 12):  # maintenance commits too: look for three versions in a row without it
            low, top = self.save("low", None, commits), self.save("top", "low", 2)
            if top.version == low.version + 2:
                break
        else:
            msg = "maintenance after every other commit"
            raise CheckError(msg)
        kept = {top.version - n for n in (5, 4, 3, 2, 0)}
        for writer in ("a new process", "one that holds the newest version", "one that holds the last before the gap"):
            result = Result("gap", writer)
            self.bucket.restore(low.objects)
            if writer.endswith("gap"):
                self.require(self.late.do("open", TABLE) == low.version, "it holds another version")
                self.late.do("warm")
            self.advance("low", "top")
            if writer.endswith("newest version"):
                self.require(self.late.do("open", TABLE) == top.version, "it holds another version")
                self.late.do("warm")
            with self.bucket.lock:
                for key in list(self.bucket.objects):
                    if (version := Request(0, "", key).version) and version not in kept:
                        del self.bucket.objects[key]
            left = {n for n in range(1, top.version + 1) if not self.forgotten(n)}
            self.require(left == kept, f"the versions {sorted(left)}, not {sorted(kept)}")
            if writer.startswith("a new"):
                result.expect(self.late.call("open", TABLE), STUCK, "open")
            want = dict(top.rows)
            result.compare(self.rows(), want, "before")
            answer = self.late.call("append", "w", 0)
            if UNKNOWN in answer.get("error", "") and writer.endswith("gap"):
                result.notes.append("it is told that the outcome is unknown, and its row isn't there")
                answer = self.late.call("append", "w", 0)
            if result.expect(answer, STUCK, "append"):
                want["w"] = 1
            result.compare(self.rows(), want, "after the append")
            self.holder.call("open", TABLE)
            self.go_on(result, want)
            yield result

    def undeleted(self) -> Iterator[Result]:
        """The writer's version has expired, and its file isn't deleted yet, or that failed; nor are the next ones.

        With the next two there, the second one says that the first is the table's, so the writer has to know that it
        lost the race. With one, it can't: another writer that is as far behind could have put that file where the
        writer's own version was deleted.
        """
        version = self.state("fresh").version
        self.state("behind")
        before = self.states["two more"].objects  # when none of these versions had expired
        for more, left in enumerate(
            ("the next version is deleted", "the second next is deleted", "the next two are there")
        ):
            result = Result("undeleted", left)
            writer, state = self.start("behind")
            with self.bucket.lock:
                for number in range(version, version + more + 1):
                    path = f"{FILES}metadata/v{number}.metadata.json"
                    self.bucket.objects[path] = before[path]
            want = dict(state.rows)
            answer = writer.call("append", "w", 0, BATCH)
            if UNKNOWN in answer.get("error", "") and more < 2:
                result.notes.append("it is told that the outcome is unknown, and its row isn't there")
                answer = writer.call("append", "w", 0, BATCH)
            if result.expect(answer, STUCK, "append"):
                want["w"] = 1
            result.compare(self.rows(), want, "after the append")
            self.holder.call("open", TABLE)
            self.go_on(result, want)
            yield result

    def unclear(self) -> Iterator[Result]:
        """The PUT that commits gets no clear answer, or arrives twice: one commit, and the writer says so."""
        for how, fate in (
            ("503, and not stored", Fate.BUSY),
            ("503, though stored", Fate.STORED),
            ("stored, and no answer", Fate.LOSE),
            ("stored twice", Fate.TWICE),
        ):
            result = Result("unclear", how)
            writer, state = self.start("fresh")
            version = state.version + 1
            seen: list[Request] = []

            def first(request: Request, fate: Fate = fate, version: int = version, seen: list = seen) -> Fate:
                if request.version != version:
                    return Fate.SERVE
                seen.append(request)
                return fate if len(seen) == 1 else Fate.SERVE

            self.gate.reset(first)
            want = dict(state.rows)
            if result.expect(writer.call("append", "w", 0, BATCH), STUCK, "append"):
                want["w"] = 1
            self.gate.settle()
            self.require(seen and seen[0].method == "PUT", "the first request for the new version is its PUT")
            result.request = str(seen[0])
            if [r.method for r in seen[:2]] == ["PUT", "PUT"]:
                result.add(REPEATED, "without a look whether the first one arrived")
            result.compare(self.rows(), want, "after the append")
            self.holder.call("open", TABLE)
            self.go_on(result, want)
            yield result

    def again(self) -> Iterator[Result]:
        """A batch sent again when the snapshot that has its id is gone: the table knows it from its record."""
        for by in ("the same process", "a new process"):
            result = Result("again", f"by {by}")
            writer, state = self.start("fresh")
            writer.do("append", "w", 0, BATCH)
            self.gate.settle()
            self.require(self.remembers(BATCH), "the table never knew the batch")
            self.holder.do("open", TABLE)
            self.holder.do("many", "old", 5000, self.life.many)
            self.require(not self.remembers(BATCH), "the batch's snapshot is still there")
            sender = writer if by == "the same process" else self.late
            if sender is self.late:
                self.late.do("open", TABLE)
            if "error" in sender.call("append", "w", 0, BATCH):
                sender.call("refresh")
                result.expect(sender.call("append", "w", 0, BATCH), STUCK, "sent again, after a refresh")
            want = state.rows | {"w": 1, "old": state.rows["old"] + self.life.many}
            self.go_on(result, want)
            yield result

    def another_engine(self) -> None:
        """Another engine commits a snapshot of the same rows, and expires all others: it has nothing of Timelake's."""
        version, key = max(self.versions().items())
        metadata = json.loads(self.objects()[key])
        [now] = [s for s in metadata["snapshots"] if s["snapshot-id"] == metadata["current-snapshot-id"]]
        sequence = metadata["last-sequence-number"] + 1
        summary = {"operation": "append", "engine-name": "another"}
        new = now | {"snapshot-id": now["snapshot-id"] + 1, "sequence-number": sequence, "summary": summary}
        new["parent-snapshot-id"] = now["snapshot-id"]
        metadata |= {
            "last-sequence-number": sequence,
            "current-snapshot-id": new["snapshot-id"],
            "snapshots": [new],
            "refs": {"main": {"snapshot-id": new["snapshot-id"], "type": "branch"}},
            "snapshot-log": [{"snapshot-id": new["snapshot-id"], "timestamp-ms": new["timestamp-ms"]}],
        }
        with self.bucket.lock:
            name = key.replace(f"v{version}.", f"v{version + 1}.")
            self.require(name not in self.bucket.objects, "another engine's version is free")
            self.bucket.objects[name] = json.dumps(metadata).encode()

    def numbered(self) -> Iterator[Result]:
        """A batch is sent again when only its number is known: under another id, as if the first was forgotten.

        Also by a writer that was held at its commit, while another process wrote the batch. The snapshots of another
        engine don't have the number, and with it the last one that does expires.
        """
        for by in ("the same process", "a new process", "a process held at its commit"):
            for engine in (False, True):
                result = Result("numbered", f"by {by}{', after another engine' if engine else ''}")
                step = self.steps("fresh").commit
                writer, state = self.start("fresh")
                first = writer
                if by == "a process held at its commit":
                    self.gate.reset(held_from(step))
                    writer.send("append", "w", 0, "again", 1)
                    self.require(self.gate.reached.wait(PATIENCE), "the writer never came to its commit")
                    result.request = str(self.gate.met)
                    first = self.reader  # the other processes can be of a release without numbers
                    first.do("open", TABLE)
                first.do("append", "w", 0, BATCH, 1)
                self.holder.do("open", TABLE)
                self.holder.do("many", "old", 5000, self.life.many)
                if engine:
                    self.direct.gate.settle()
                    self.another_engine()
                    self.require(not self.remembers("timelake.ingest.batch-number.input"), "no snapshot has the number")
                if by == "a process held at its commit":
                    self.gate.open()
                    sent = writer.answer()
                else:
                    if by == "a new process":
                        writer = self.writer()
                        writer.do("open", TABLE)
                    sent = writer.call("append", "w", 0, "again", 1)
                if "error" in sent:
                    writer.call("refresh")
                    result.expect(writer.call("append", "w", 0, "again", 1), STUCK, "sent again, after a refresh")
                want = state.rows | {"w": 1, "old": state.rows["old"] + self.life.many}
                result.compare(self.rows(), want, "after it was sent again")
                if result.expect(writer.call("append", "next", 0, "next", 2), STUCK, "the next batch"):
                    want["next"] = 1
                self.go_on(result, want)
                yield result

    def takeback(self) -> Iterator[Result]:
        """A writer finds its version below a drop, and the new table has gone on when the writer does.

        Its DELETE is on its way until then, or was answered with 503. After that it must not come again before the
        writer has looked what is there now.
        """
        name = f"/v{self.state('fresh').version + 1}.metadata.json"
        for how in ("answered with 503", "slow"):
            result = Result("takeback", how)
            writer = self.at_commit()
            self.drop()
            want = dict(self.create(1).rows)
            seen: list[Request] = []

            def late(request: Request, how: str = how, seen: list[Request] = seen) -> Fate:
                if request.deletes(name):
                    seen.append(request)
                    return Fate.BUSY if how != "slow" and len(seen) == 1 else Fate.HOLD
                return Fate.HOLD if seen and how != "slow" else Fate.SERVE

            self.gate.open(late)
            self.gate.settle(quiet=1, until=lambda seen=seen: bool(seen))
            self.require(bool(seen), "the writer never deleted its version")
            result.request = str(seen[-1])
            self.holder.do("open", TABLE)
            self.holder.do("many", "second", 0, PAST)
            want["second"] = PAST
            before = self.files()
            self.gate.open()
            if "ok" in (answer := writer.answer()):
                result.add(UNTRUE, f"answer: version {answer['ok']}")
            self.gate.settle()
            if gone := before - self.files() - {f"metadata{name}"}:
                result.add(DELETED, f"deleted: {sorted(gone)[:4]}")
            if unread := self.unread(name):
                result.add(UNREAD, f"{name}: {', '.join(map(str, unread))}")
            result.compare(self.rows(), want, "after both")
            self.go_on(result, want, past=PAST)
            yield result

    def empty(self) -> None:
        """Deletes everything, and starts all processes again: 0.7.0 keeps what it has read of a table's old files."""
        self.end_writer()
        for process in (self.reader, self.holder, self.late, self.dropping):
            process.kill()
        self.bucket.restore({})
        self.reader, self.holder, self.late, self.dropping = self.clients()

    def held(self, rule: Rule, command: str, *args: object) -> Process:
        """A new process that is held by a rule while it does something."""
        process = self.writer()
        self.gate.reset(rule)
        process.send(command, *args)
        self.require(self.gate.reached.wait(PATIENCE), f"it never came to the request to hold: {command}")
        return process

    def compare_index(self, result: Result, table: str, when: str) -> None:
        """Compares the newest rows by the last-value index with those that the table's rows have."""
        answer = self.reader.call("latest", table)
        if result.expect(answer, UNREADABLE, when) and answer["ok"]["index"] != answer["ok"]["rows"]:
            result.add(INDEX, f"{when}: {answer['ok']}")

    def retention(self) -> Iterator[Result]:
        """A process drops partitions past the retention. A series that is new meanwhile has a row as old."""
        today = int(time.time()) // DAY * DAY - START
        at_commit = [(at_version, head, newer) for head in ("arrow", "none") for newer in (False, True)]
        for rule, head, newer in ((at_any, "arrow", False), *at_commit):
            where = "at its commit" if rule is at_version else "before it reads the table"
            late = "late and newer rows" if newer else "a late row"
            result = Result("retention", f"{where} with {late} and head {head}")
            self.empty()
            life = {"timelake.retention": "7d", "timelake.auto-maintain": "false", "timelake.head-format": head}
            self.holder.do("create", TABLE, **life)
            self.holder.do("append", "old", today - 20 * DAY)
            self.holder.do("append", "new", today)
            process = self.held(rule, "retain", TABLE)
            result.request = str(self.gate.met)
            self.holder.do("append", "late", today - 19 * DAY)
            if newer:
                self.holder.do("append", "late", today - 3 * DAY)
            self.gate.open()
            result.expect(process.answer(), STUCK, "the retention")
            self.gate.settle()
            want = {"new": 1} | ({"late": 1} if newer else {})
            rows = self.rows()
            left = want.get("late", 0) + 1  # it may leave the late row to the next retention
            result.compare(rows, want | {"late": left} if rows.get("ok", {}).get("late") == left else want, "after it")
            self.compare_index(result, TABLE, "after it")
            result.expect(self.late.call("retain", TABLE), BLOCKED, "another retention")
            result.compare(self.rows(), want, "after another one")
            self.compare_index(result, TABLE, "after another one")
            yield result

    def index(self) -> Iterator[Result]:
        """Two processes change what the last-value index is about. Afterwards it has the newest row of each series.

        A series can be missing if its only row is past the retention, or if its newest row goes and an older one stays
        or comes back. One can be left without rows, too.
        """
        states, snapshot = self.before_index()
        for (held, args), (other, others) in product(INDEX_STEPS, (*INDEX_STEPS, ("rollback", (snapshot,)))):
            if self.js and held not in INDEX_STEPS_JS:
                continue
            steps = [" ".join(map(str, step)) for step in ((other, *others), (held, *args))]
            result = Result("index", " while ".join(steps))
            self.end_writer()
            self.bucket.restore(states["index" in (held, other)])
            process, folder = self.writer(), ROLLUP_FILES if ROLLUP in args else FILES
            for appends in [p for p, step in ((process, held), (self.holder, other)) if step in ("append", "rollback")]:
                appends.do("open", TABLE)
            self.gate.reset(lambda r, folder=folder: at_version(r) if r.key.startswith(folder) else Fate.SERVE)
            process.send(held, *args)
            self.require(self.gate.reached.wait(PATIENCE), f"no version to hold: {held}")
            result.request = str(self.gate.met)
            result.expect(self.holder.call(other, *others), BLOCKED, other)
            self.direct.gate.settle()
            self.gate.open()
            result.expect(process.answer(), STUCK, held)
            self.gate.settle()
            for table in (TABLE, ROLLUP):
                self.compare_index(result, table, f"{table} after both")
                result.expect(self.late.call("retain", table), BLOCKED, "another retention")
                self.compare_index(result, table, f"{table} after another retention")
            yield result

    def before_index(self) -> tuple[dict[bool, dict[str, bytes]], int]:
        """A table and a rollup with rows past their retention: what is in the bucket, and that without an index (true).

        And a snapshot without the newest rows of the series ``taken``.
        """
        self.empty()
        life = {"timelake.auto-maintain": "false", "timelake.head-format": "none"}
        self.holder.do("create", TABLE, dedup=True, **life)
        for name, day in (("old", -70), ("new", 0), ("both", -70), ("both", 0), ("taken", -4)):
            self.holder.do("append", name, TODAY + day * DAY)
        snapshot = self.snapshot()
        self.holder.do("append", "taken", TODAY - DAY)
        self.holder.do("rollup", TABLE, ROLLUP)
        for table in (TABLE, ROLLUP):
            self.holder.do("configure", table, **{"timelake.retention": "7d"})
        self.holder.do("append", "since", TODAY - 69 * DAY)
        self.direct.gate.settle()
        objects = self.objects()
        return {False: objects, True: {key: o for key, o in objects.items() if "/lvi-" not in key}}, snapshot

    def restart(self) -> Iterator[Result]:
        """A process refreshes a rollup whose table was rolled back: it removes all buckets and computes them again.

        A refresh that began before the rollback adds a bucket with a row that was taken back. The first one doesn't
        know it, whether it commits after that or before.
        """
        for order in ("the older refresh commits first", "the older refresh commits last"):
            result = Result("restart", order)
            self.empty()
            self.holder.do("create", TABLE)
            self.holder.do("append", "first", 0)
            self.holder.do("rollup", TABLE, ROLLUP)
            snapshot = self.snapshot()
            self.holder.do("append", "known to both", 60)
            self.holder.do("recompute", ROLLUP)
            self.holder.do("append", "known to one", 120)
            older, gate = self.holder, self.direct.gate
            gate.reset(lambda r: at_version(r) if r.key.startswith(ROLLUP_FILES) else Fate.SERVE)
            older.send("recompute", ROLLUP)
            self.require(gate.reached.wait(PATIENCE), "the older refresh wrote no version")
            self.reader.do("open", TABLE)
            self.reader.do("rollback", snapshot)
            newer = self.held(at_version, "recompute", ROLLUP)
            result.request = str(self.gate.met)
            both = [(gate, older), (self.gate, newer)]
            for its, process in both if order.endswith("first") else both[::-1]:
                its.open()
                if "error" in (answer := process.answer()):
                    result.notes.append(answer["error"])  # it may give up: another refresh is as good
                its.settle()
            gate.reset()
            want = {"first": 1}
            result.compare(self.reader.call("daily", TABLE), want, "after both", TAKEN_BACK)
            self.compare_index(result, ROLLUP, "after both")
            result.expect(self.late.call("recompute", ROLLUP), BLOCKED, "another refresh")
            result.compare(self.reader.call("daily", TABLE), want, "after another refresh", TAKEN_BACK)
            result.compare(self.reader.call("read", ROLLUP), want, "in the rollup", TAKEN_BACK)
            self.compare_index(result, ROLLUP, "after another refresh")
            yield result

    def places(self) -> dict[str, dict[str, bytes]]:
        """What can be where another engine creates a table. The namespace is there in any case."""
        self.engine_at({}, self.direct).do("namespace", "iot")
        places = {"nothing": self.objects()}
        for place, options in (("a dropped table", {}), ("a table dropped without its files", {"keep_files": True})):
            self.bucket.restore(places["nothing"])
            self.holder.do("create", TABLE)
            self.holder.do("many", "old", 0, 2)
            self.direct.gate.settle()
            places["a table"] = self.objects()
            self.drop(**options)
            self.direct.gate.settle()
            places[place] = self.objects()
        return places

    def engine_at(self, objects: dict[str, bytes], server: Server) -> Engine:
        """Another engine with these objects in the bucket, instead of the last writer."""
        self.end_writer()
        self.bucket.restore(objects)
        self.require(self.catalog, "no catalog")
        engine = Engine(cast("Path", self.catalog), server)
        self.writers = [engine]
        server.gate.settle()
        return engine

    def staged(self) -> Iterator[Result]:
        """Another engine is held at what it writes, and at the listings before, while others use the name."""
        places = self.places()
        steps = {place: self.steps_of_engine(places[place]) for place in places if place != "a table"}
        whats = ("drop", "keep", "create", "create, drop", "create, keep", "keep, create")
        uses = [("nothing", use) for use in whats]
        uses += [(place, "drop") for place in steps if place != "nothing"]
        for (place, use), step in [(where, step) for where in uses for step in steps[where[0]]]:
            result = Result("staged", f"{use} at {step}, after {place}")
            engine = self.engine_at(places[place], self.gated)
            self.hold(engine, "create", step, "staged", 2)
            result.request = str(self.gate.met)
            for what in use.split(", "):
                self.use(what)
            self.direct.gate.settle()
            kept = self.kept_files()
            self.gate.open()
            answer = engine.answer()
            self.check_told(result, engine, answer)
            self.gate.settle()
            self.compare_kept(result, kept, "when the engine has ended")
            self.compare_staged(result, engine, answer)
            yield result

    def purger(self) -> Iterator[Result]:
        """A drop with the files is held, and the engine takes its steps before, beside, and after it."""
        places = self.places()
        work: list[tuple[str, list[object]]] = [("stage", [TABLE]), ("write", ["staged", 2]), ("commit", [])]

        def begin(place: str, before: int) -> Engine:
            engine = self.engine_at(places[place], self.direct)
            for command, args in work[:before]:
                engine.do(command, *args)
            self.direct.gate.settle()
            return engine

        for place, before, beside in (
            ("a table", 0, 3),
            ("a table", 0, 2),
            ("nothing", 2, 3),
            ("nothing", 2, 2),
            ("a table dropped without its files", 1, 2),
        ):
            begin(place, before)
            for step in self.steps_of("drop", self.objects()):
                engine, answer = begin(place, before), {"ok": None}
                process = self.new(self.gated)
                self.writers.append(process)
                self.hold(process, "drop", step)
                what = ", ".join(command for command, _ in work[before:beside]) or "nothing"
                result = Result("purger", f"{what} at {step}, after {place} and {before} steps of the engine")
                result.request = str(self.gate.met)
                for command, args in work[before:beside]:
                    answer = engine.call(command, *args) if "ok" in answer else answer
                self.check_told(result, engine, answer)
                self.direct.gate.settle()
                self.gate.open()
                dropped = process.answer()
                self.gate.settle()
                for command, args in work[beside:]:
                    answer = engine.call(command, *args) if "ok" in answer else answer
                self.check_told(result, engine, answer)
                self.direct.gate.settle()
                result.told("drop", dropped)
                if not any(told in dropped.get("error", "") for told in (KEPT, MAYBE, CHANGED)):
                    result.expect(dropped, STUCK, "drop")
                self.compare_staged(result, engine, answer)
                if "error" in dropped:
                    self.drop_again(result, process)
                yield result

    def drop_again(self, result: Result, process: Process) -> None:
        """A process whose drop has failed tries again: it takes the table that is there now, with all of its files."""
        again = process.call("drop", TABLE)
        result.told("drop, again", again)
        self.gate.settle()
        if result.expect(again, STUCK, "drop again"):
            objects, versions = self.objects(), self.versions()
            marker = versions[max(versions)]
            left = {key for key in objects if key.startswith(FILES)} - {marker, f"{FILES}metadata/version-hint.text"}
            if left or b'"timelake-dropped-table"' not in objects[marker]:
                result.add(LEFT, f"after another drop: {marker}, {sorted(left)[:6]}")

    def steps_of_engine(self, objects: dict[str, bytes]) -> list[Step]:
        """The requests of an engine that creates a table: those that write, and listings."""
        runs = []
        for _ in range(TRIES):
            engine = self.engine_at(objects, self.gated)
            self.gate.reset()
            engine.do("create", TABLE, "staged", 2)
            self.gate.settle()
            runs.append(sorted((r for r, _ in self.gate.served), key=lambda r: r.number))
        sent = min(runs, key=len)
        steps = shared((r for r in sent if r.listing or r.method not in {"GET", "HEAD"}), sent, runs)
        self.require(Step(("PUT v",), 2) in steps, f"no reservation, or no table: {steps}")
        return steps

    def check_told(self, result: Result, engine: Engine, answer: dict[str, Any]) -> None:
        """An error if the engine was told that there is no table, and somebody needs its files at that moment.

        A client deletes them after such an answer. So no version of any table may refer to them, but for those that a
        drop is about to delete.
        """
        error = answer.get("error", "")
        if not error or error.startswith("CommitStateUnknown"):
            return
        written, objects, needed = set(engine.call("files").get("ok", ())), self.objects(), []
        for version, key in sorted(self.versions().items()):
            if b'"timelake-dropped-ms"' in objects[key]:
                needed = needed if json.loads(objects[key]).get("timelake-files-kept") else []
            elif written & {s.manifest_list for s in TableMetadataUtil.parse_raw(objects[key].decode()).snapshots}:
                needed.append(version)
        if needed:
            result.add(FALSE, f"the versions {needed} have its files, and it was told: {error}")

    def use(self, what: str) -> None:
        """What others do with the name. There may be nothing to drop, or a table already."""
        if what == "create":
            if "ok" in self.late.call("create", TABLE):
                self.late.do("many", "new", 0, 3)
        else:
            self.late.call("drop", TABLE, **{"keep_files": True} if what == "keep" else {})

    def compare_staged(self, result: Result, engine: Engine, answer: dict[str, Any]) -> None:
        """Compares what is under the name with what the engine was told of its table, and lets others go on."""
        table = engine.call("uuid").get("ok", "none was staged")
        objects, versions = self.objects(), self.versions()
        newest = objects[versions[max(versions)]]
        found = json.loads(newest).get("table-uuid")
        error = answer.get("error", "")
        result.told("engine", answer)
        if found == table and error:
            result.add(FALSE, f"its table is there, and it was told: {error}")
        was_dropped = any(f'"timelake-dropped-table":"{table}"'.encode() in objects[key] for key in versions.values())
        if not error and found != table and not was_dropped:
            result.add(MISSING, "it was told that its table is there")
        # A drop since, or another table: a commit that failed, whose files the engine can delete. PyIceberg has no
        # error of its own for a commit that gets 404.
        gone = ("NoSuchTableError", "RESTError: NoSuchTableException")
        why = (*gone, "TableAlreadyExistsError", "CommitFailedException", "BadRequestError")
        if error and not (error.startswith(why) or (was_dropped and error.startswith("CommitStateUnknown"))):
            result.add(REFUSED, error[:200])
        want: dict[str, int] = {}
        if found:
            used = {file.removeprefix(f"s3://{BUCKET}/") for file in used_by(newest, self.file_io, self.in_manifests)}
            if lost := used - objects.keys():
                result.add(DELETED, f"deleted: {sorted(key.removeprefix(FILES) for key in lost)[:4]}")
            want = {"staged": 2} if found == table else {"new": 3}
        elif not error:
            result.expect(self.late.call("create", TABLE), STUCK, "create")
        if error and found != table:
            again = engine.call("create", TABLE, "staged", 2)
            result.told("engine, again", again)
            for server in (self.gated, self.direct):
                server.gate.settle()
            if not found and result.expect(again, STUCK, "the engine creates it again"):
                want = {"staged": 2}
            elif found and not again.get("error", "").startswith("TableAlreadyExistsError"):
                result.add(FALSE, f"another table is there, and it was told: {again}")
        result.compare(self.rows(), want, "the table")
        self.holder.call("open", TABLE)
        self.go_on(result, want)

    def group(self, name: str, *, quick: bool = False, issue: int = 0) -> list[Result]:
        """All orders of a group, or the ones around its commit. ``issue``: an open bug that counts as wrong."""
        results: list[Result] = []
        began = time.monotonic()
        try:
            for result in self.orders(name, quick=quick):
                result.seconds, began = round(time.monotonic() - began, 2), time.monotonic()
                if bug := next((b for b in self.bugs if b.issue != issue and b.explains(result)), None):
                    result.known.append(str(bug))
                    result.wrong.clear()
                results.append(result)
            least = LEAST.get(name, 2) if name in SCENARIOS else len(self.chosen(name, quick=quick))
            self.require(results and len(results) >= least, f"{len(results)} orders ran, of at least {least}")
        except CheckError as e:
            results.append(Result(name, "", wrong=[BROKEN], notes=[str(e)[:400]]))
        return results

    def chosen(self, name: str, *, quick: bool) -> list[Step]:
        """The requests at which the writer is held in the orders of ``position/event``."""
        position, event = name.split("/")
        steps = self.steps(position)
        chosen = steps.quick() if quick else steps.tried
        if event.startswith("left"):  # after the commit, the drop deletes the version the writer has written
            until = steps.tried[: steps.tried.index(steps.commit) + 1]
            chosen = [step for step in chosen if step in until]
        return chosen

    def orders(self, name: str, *, quick: bool) -> Iterator[Result]:
        """Runs the orders of a group, one after the other."""
        if name in SCENARIOS:
            scenario: Callable[[], Iterator[Result]] = getattr(self, name)
            yield from scenario()
            return
        yield from (self.order(name, step) for step in self.chosen(name, quick=quick))

    def order(self, name: str, step: Step) -> Result:
        """One order of ``position/event``. If it can't be made, the ones after it still run."""
        try:
            return self.append(*name.split("/"), step)
        except CheckError as e:
            return Result(name, str(step), str(self.gate.met or ""), wrong=[BROKEN], notes=[str(e)[:400]])


@dataclass(frozen=True)
class Options:
    """Which orders to run, and with what."""

    groups: tuple[str, ...] = ()
    """Groups, or positions for all groups of one; empty: all."""
    quick: bool = False
    """Only the quick set."""
    jobs: int = 4
    """Groups side by side, each with a server and processes of its own."""
    engine: Path | None = None
    """A folder with the ``timelake`` package to check, instead of the installed one."""
    others: Path | None = None
    """The same for the processes beside the writer."""
    js: bool = False
    """The writer, and a process that opens the table late, are JavaScript. The others stay Python."""
    issue: int = 0
    """Only the groups that run into the open bug with this issue, and it counts as wrong."""
    catalog: Path | None = field(default_factory=built_catalog)
    """The program ``timelake-catalog``, for the groups with another engine. ``None``: without them."""

    def possible(self) -> list[str]:
        """The groups that the writer can be in."""
        names = QUICK if self.quick else groups()
        without = (NOT_JS if self.js else ()) + ((*KEEPING, *STAGED) if self.others else ())
        without += () if self.catalog else STAGED
        return [name for name in names if not set(name.split("/")) & set(without)]

    def chosen(self) -> list[str]:
        """The groups to run."""
        names = self.possible()
        if self.issue:
            known = bugs(js=self.js)
            shown = {name for bug in known if bug.issue == self.issue for name in bug.shown_by()}
            if not shown:
                msg = f"no group for #{self.issue} (issues: {', '.join(str(bug.issue) for bug in known)})"
                raise ValueError(msg)
            names = [name for name in names if name in shown]
        if not names:
            msg = f"these options leave no orders for #{self.issue}"
            raise ValueError(msg)
        there = {part for name in names for part in (name, name.split("/")[0])}
        if none := [group for group in self.groups if group not in there]:
            msg = f"no orders with these options: {', '.join(none)} (groups: {', '.join(names)})"
            raise ValueError(msg)
        return [n for n in names if not self.groups or n in self.groups or n.split("/")[0] in self.groups]


@contextmanager
def started(options: Options) -> Generator[Callable[[str], list[Result]]]:
    """The server and the processes, and the function that runs a group of orders with them."""
    orders = Orders(options)
    try:
        yield partial(orders.group, quick=options.quick, issue=options.issue)
    finally:
        orders.close()


def run(options: Options) -> Iterator[tuple[str, list[Result]]]:
    """Runs groups of orders side by side; yields the results of each as it ends."""
    return side_by_side(partial(started, options), options.chosen(), options.jobs)


def table(results: Sequence[Result]) -> str:
    """What became of the rows, per group: each outcome with the orders that led to it."""
    outcomes: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
    for r in results:
        outcomes[r.group][", ".join(sorted(r.wrong + r.known)) or "right"].append(r.order)
    lines = []
    for group in groups():
        for outcome, orders in outcomes.get(group, {}).items():
            lines.append(f"{group:20} {outcome}: {'; '.join(orders)}")
    return "\n".join(lines)


def told(results: Sequence[Result]) -> str:
    """What processes were told, per group: each answer with the number of orders that led to it, and the first."""
    answers: dict[tuple[str, str], dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
    for r in results:
        for who, answer in r.answers.items():
            answers[r.group, who][re.sub(r"[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}|\d+", "N", answer)].append(r.order)
    return "\n".join(
        f"{group:20} {who}: {len(orders)} x {answer} (first: {orders[0]})"
        for (group, who), each in answers.items()
        for answer, orders in sorted(each.items(), key=lambda item: -len(item[1]))
    )


def show(group: str, done: Sequence[Result]) -> None:
    """Prints how a group went, and what was wrong."""
    wrong = [r for r in done if r.wrong]
    print(f"{group:20} {len(done):3} orders, {len(wrong)} wrong, in {sum(r.seconds for r in done):.0f} s", flush=True)
    for r in wrong:
        print(f"  {r.order} ({r.request}): {', '.join(r.wrong)}", *(f"\n    {n}" for n in r.notes))


def main(options: Options, out: Path | None = None) -> bool:
    """Runs the orders and prints them; returns whether all were right."""
    began, results = time.monotonic(), []
    print(f"engine {meta.build(meta.library(options.engine))}")
    if not (options.catalog or options.js or options.others):
        print(f"without {' and '.join(STAGED)}, which need the catalog: cargo build -p timelake-catalog")
    if options.others:
        print(f"others {meta.build(meta.library(options.others))}")
    unfinished: dict[str, str] = {}
    try:
        for group, done in run(options):
            results += done
            show(group, done)
    except UnfinishedError as e:
        unfinished = e.groups
    if out:
        out.write_text("".join(json.dumps(asdict(r)) + "\n" for r in results))
    wrong = sum(bool(r.wrong) for r in results)
    bugs = sum(str(bug) in r.known for r in results for bug in BUGS)
    ran = f"{len(results)} orders, {wrong} wrong, {bugs} with an open bug, in {time.monotonic() - began:.0f} s"
    print(f"\n{table(results)}\n\n{told(results)}\n\n{ran}")
    for group, why in unfinished.items():
        print(f"NOT FINISHED {group}: {why}")
    return not (wrong or unfinished)
