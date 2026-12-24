"""Every order of events around a commit, and what becomes of the rows.

A writer appends one row to a table on an S3 server in memory (``s3_memory``). One order after the other, it is held at
its first request, its second, and so on, while something else happens (``EVENTS``): others commit, the writer ends, an
answer is lost, the table is dropped and created again. Then all go on, and a new lake reads the table. A row whose
append reported success must be there once, those of others too, and nothing of a dropped table. The orders in
``SCENARIOS`` need more than one held request.

This is a check from outside: it uses the Python package as it is installed, or another build of it (``--engine``), also
beside processes that use an older release (``--others``).
"""

from __future__ import annotations

import json
import multiprocessing as mp
import os
import queue
import re
import subprocess
import sys
import time
from collections import defaultdict
from contextlib import suppress
from dataclasses import asdict, dataclass, field
from itertools import takewhile
from pathlib import Path
from typing import IO, TYPE_CHECKING, Any, cast

from timebench.s3_memory import BUCKET, Bucket, Fate, Gate, Request, Server

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Iterator, Sequence

    from timebench.s3_memory import Rule

TABLE = "iot.r"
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
    "many": "others commit many times: the metadata of the writer's version is deleted, and its batch id forgotten",
    "kill": "the writer ends; the request it had sent still arrives",
    "refuse": "the store answers that request with 403",
    "lose": "the store serves that request, and its answer is lost",
    "drop-0": "the table is dropped and created again",
    "drop-5": "the same, and the new table has 5 commits",
    "drop-20": "the same with 20 commits",
    "drop-same": "the same, and its newest version has the number the writer is about to write",
    "left-1": "the same with 1 commit; the writer goes on until it has written its version, and ends there",
    "left-below": "the same, and the writer's version comes right after the newest one of the new table",
}
SCENARIOS = {
    "dropper": "the process that drops the table is held at each request, while a writer appends",
    "stale": "two writers hold the old table, the new one is at the same version; one is held after its commit",
    "cold": "a new process opens the new table beside a version that a writer of the old one left",
    "below": "versions of a dropped table lie below the new one's, with its hint and head, as 0.7.0 leaves them",
    "gap": "the metadata file before the newest version is missing",
    "undeleted": "expiry has committed, but the metadata file of the writer's version is still there",
    "unclear": "the PUT that commits gets no clear answer, or arrives twice",
    "again": "a batch is sent again after many commits by others, when the table has forgotten its id",
    "removers": "two processes remove the same leftover; one goes on when the other has used its number",
}
QUICK = (
    *(f"fresh/{e}" for e in ("many", "lose", "drop-0")),
    *(f"behind/{e}" for e in ("one", "many", "kill", "drop-5")),
    "unread/one",
    "expiring/drop-5",
    *(s for s in SCENARIOS if s != "again"),
)
"""The groups of the quick set, of which it takes the first request, the commit, and the last one."""

MISSING = "row missing"
TWICE = "row twice"
KNOWN = "row twice, sent again after its snapshot expired (#48)"
UNREADABLE = "unreadable"
DROPPED = "rows of the dropped table"
DELETED = "files of the new table deleted"
UNTRUE = "reported as written, but the table was dropped"
STUCK = "the writer can't go on"
BLOCKED = "others can't go on"
REPEATED = "the client sent the PUT again by itself"
UNREAD = "a DELETE without a look at the file since the one before"
BROKEN = "the check failed"
NOTICED = "the writer noticed the drop, and left no version"
"""Not what a ``left`` order is about: it doesn't count as right, and at the commit itself it is a failure."""

BATCH = "batch-w"
"""The id of the batch that the writer appends."""
PATIENCE = 20
"""Seconds to wait for a process to come to the request it is held at."""
PAST = 8
"""Commits by others that take a new table past the version that a writer of the old one can have left (v6)."""
TRIES = 3
"""An append doesn't make the same number of requests every time: how often to try."""

CONSEQUENCES = frozenset({UNREADABLE, STUCK, BLOCKED, UNTRUE})
"""What else goes wrong with a table that can't be read."""

UNKNOWN = "commit outcome unknown"
"""What an error says when a writer can't tell whether its rows are in the table."""


def groups() -> list[str]:
    """All groups of orders. Beyond a few commits, maintenance decides which version a new table has: not ``exact``."""
    exact = {"drop-same", "left-below"}
    return [f"{p}/{e}" for p in POSITIONS for e in EVENTS if p == "fresh" or e not in exact] + list(SCENARIOS)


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
    seconds: float = 0

    def add(self, problem: str, note: str) -> None:
        """Notes a problem, once."""
        if problem not in self.wrong:
            self.wrong.append(problem)
            self.notes.append(note)

    def compare(self, answer: dict[str, Any], want: dict[str, int], when: str) -> None:
        """Compares what a lake reads with the rows that must be there."""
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
            self.add(DROPPED, note)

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
        )


BUGS = (
    Bug("a late head after a drop", 277, "(fresh|behind)/drop-.*", "(GET|PUT) head|PUT hint", frozenset({UNREADABLE})),
    Bug("a late DELETE of old metadata", 274, "expiring/drop-.*", r"POST \(many\)", frozenset({DELETED})),
    Bug("an append during a drop", 51, "dropper", r"POST \(many\)", frozenset({UNREADABLE})),
    Bug("a late DELETE of a leftover", 274, "removers", r"POST \(many\)", frozenset({DELETED, MISSING})),
)
"""Take an entry out when its bug is fixed: the test of the quick set fails until then."""


class CheckError(Exception):
    """The check itself went wrong, not Timelake."""


class Process:
    """A process that uses Timelake (``orders_process.py``)."""

    def __init__(self, server: Server, engine: Path | None) -> None:
        env = dict(os.environ)
        if engine:
            env["PYTHONPATH"] = str(engine)
        command = [sys.executable, str(Path(__file__).with_name("orders_process.py")), ROOT]
        self.process = subprocess.Popen(
            [*command, json.dumps(server.options())], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env
        )
        self.input, self.output = cast("IO[str]", self.process.stdin), cast("IO[str]", self.process.stdout)

    def send(self, name: str, *args: object, **options: object) -> None:
        """Sends a command without waiting for its answer."""
        with suppress(BrokenPipeError):  # it has ended: ``answer`` says so
            self.input.write(json.dumps([name, args, options]) + "\n")
            self.input.flush()

    def answer(self) -> dict[str, Any]:
        """The answer to the last command."""
        line = self.output.readline()
        return json.loads(line) if line else {"error": f"the process ended with {self.process.wait()}"}

    def call(self, name: str, *args: object, **options: object) -> dict[str, Any]:
        """Runs a command."""
        self.send(name, *args, **options)
        return self.answer()

    def do(self, name: str, *args: object, **options: object) -> Any:  # noqa: ANN401 (whatever the command returns)
        """Runs a command that has to work for the check to go on."""
        answer = self.call(name, *args, **options)
        if "error" in answer:
            msg = f"{name}{args}: {answer['error']}"
            raise CheckError(msg)
        return answer["ok"]

    def kill(self) -> None:
        """Ends the process at once."""
        self.process.kill()
        self.process.wait()
        for pipe in (self.input, self.output):
            with suppress(OSError):
                pipe.close()


@dataclass(frozen=True)
class Life:
    """How long a table keeps old metadata."""

    many: int
    """Commits after which the metadata of the version before them is deleted, and a batch id forgotten."""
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
class Steps:
    """The numbers of an append's requests at which a writer is held."""

    tried: list[int]
    commit: int
    """The one that writes the table's new version."""
    last: int
    """The last one. The hint and the head are written at once: the first of their requests, so that all are held."""

    @staticmethod
    def of(sent: Sequence[Request], commit: int) -> Steps:
        """The numbers for the requests an append sends."""
        reads = {r.number for r in sent if r.method == "GET" and not r.listing}
        tried = [r.number for r in sent if len(sent) <= FEW or not {r.number - 1, r.number} <= reads]
        at_once = list(takewhile(lambda r: str(r) in {"PUT hint", "GET head", "PUT head"}, reversed(sent)))
        return Steps(tried, commit, (at_once or sent)[-1].number)


def held_from(number: int) -> Rule:
    """Holds a request and all that follow."""
    return lambda r: Fate.HOLD if r.number >= number else Fate.SERVE


def only(number: int, fate: Fate) -> Rule:
    """Does something to one request."""
    return lambda r: fate if r.number == number else Fate.SERVE


def versions(keys: Iterable[str]) -> list[int]:
    """The table versions whose metadata files are among these keys."""
    return [v for key in keys if (v := Request(0, "", key).version)]


class Orders:
    """The server, the processes, and the states of the table that orders start from."""

    def __init__(self, engine: Path | None = None, others: Path | None = None, life: Life = DEFAULT) -> None:
        self.life = life
        self.bucket, self.gate = Bucket(), Gate()
        self.engine, self.gated, self.direct = engine, Server(self.bucket, self.gate), Server(self.bucket)
        self.reader = Process(self.direct, engine)
        self.holder, self.late = (Process(self.direct, others or engine) for _ in range(2))
        self.writers: list[Process] = []
        self.states: dict[str, State] = {}
        self.known_steps: dict[str, Steps] = {}
        self.save("fresh", None, 4)

    def close(self) -> None:
        """Ends the processes and the servers."""
        self.gate.reset()
        for process in (self.reader, self.holder, self.late, *self.writers):
            process.kill()
        self.gated.close()
        self.direct.close()

    # States of the table

    def save(self, name: str, start: str | None, commits: int, rows: str = "old") -> State:
        """Makes a state: another one, or a new table, and more commits by others."""
        before = self.states[start].rows if start else {}
        if start:
            self.bucket.restore(self.states[start].objects)
            self.holder.do("open", TABLE)
        else:
            self.bucket.restore({})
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

    def replacement(self, commits: int) -> State:
        """A new table with some commits by others. Made before the order that needs it."""
        name = f"new {commits}"
        return self.states.get(name) or self.save(name, None, commits, rows="new")

    def replace(self, commits: int) -> dict[str, int]:
        """Drops the table and creates it again, with some commits; returns the rows of the new one."""
        new = self.states[f"new {commits}"]
        self.late.do("open", TABLE)
        self.late.do("drop", TABLE)
        with self.bucket.lock:
            self.bucket.objects |= new.objects
        self.require(self.reader.do("newest", TABLE) == new.version, "the new table isn't there")
        return dict(new.rows)

    def state(self, name: str) -> State:
        """A state that a writer or others are in, made when it is first asked for."""
        if name not in self.states:
            if name == "expiring":
                self.expiring()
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
        newest = max((r.version, key) for key in self.objects() if (r := Request(0, "", key)).version)[1]
        return f'"{batch}"'.encode() in self.objects()[newest]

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
        self.writers = [Process(self.gated, self.engine)]
        return self.writers[0]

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
            # Not every append makes the same number: the shortest, so that others come to each of its requests, too.
            sent = min((self.requests(position) for _ in range(TRIES)), key=len)
            commit = next((r.number for r in sent if r.method == "PUT" and r.version), 0)
            self.require(commit, "an append that writes no version")
            pruned = any(r.deletes(".metadata.json") for r in sent if r.number > commit)
            self.require(pruned or position != "expiring", "an append that deletes no old metadata")
            self.known_steps[position] = Steps.of(sent, commit)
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

    def append(self, position: str, event: str, number: int) -> Result:
        """One append, and an event while it is held at a request."""
        result = Result(f"{position}/{event}", str(number))
        held = self.state("expiring" if position == "expiring" else "fresh").version
        commits = {"drop-same": held, "left-below": held - 1}.get(event)
        if event.startswith(("drop", "left")):
            commits = commits or int(event.rsplit("-", 1)[1])
            new = self.replacement(commits)
            self.require(event != "drop-same" or new.version == held + 1, f"the new table is at v{new.version}")
            self.require(event != "left-below" or new.version == held, f"the new table is at v{new.version}")
        elif event == "many":
            self.state("behind")
        for _ in range(TRIES):
            writer, state = self.start(position)
            fates = {"refuse": Fate.REFUSE, "lose": Fate.LOSE}
            self.gate.reset(only(number, fates[event]) if event in fates else held_from(number))
            writer.send("append", "w", 0, BATCH)
            if self.gate.reached.wait(PATIENCE):
                break
        self.require(self.gate.met and self.gate.met.number == number, f"the append never made request {number}")
        result.request, result.committed = str(self.gate.met), self.gate.committed
        if commits is not None:
            self.dropped(result, writer, event, commits)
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
        served = {r.number: status for r, status in self.gate.served}
        self.require(int(result.order) in served, "the request never reached the store")
        self.require(event != "refuse" or served[int(result.order)] == 403, "the request wasn't refused")
        want["w"] = 1
        if "ok" in answer:
            result.compare(self.rows(), want, "after the append")
        elif answer:
            writer.call("refresh")
            result.expect(writer.call("append", "w", 0, BATCH), STUCK, f"after {answer['error'][:80]}, sent again")
        self.late.do("open", TABLE)
        result.expect(self.late.call("append", "w", 0, BATCH), STUCK, "sent again by a new process")
        self.go_on(result, want)
        if event == "many" and result.committed and TWICE in result.wrong:
            result.wrong.remove(TWICE)
            result.known.append(KNOWN)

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

    def dropped(self, result: Result, writer: Process, event: str, commits: int) -> None:
        """The rest of an order in which the table is dropped and created again."""
        want = self.replace(commits)
        self.holder.do("open", TABLE)
        new = {key.removeprefix(FILES) for key in self.states[f"new {commits}"].objects if key.startswith(FILES)}
        if event.startswith("left"):
            if not self.leave(result):
                commit = self.steps(result.group.split("/")[0]).commit
                self.require(int(result.order) < commit, "no version is left behind")
                result.known.append(NOTICED)
            answer = {}
        else:
            self.gate.open()
            answer = writer.answer()
            self.gate.settle()
        if "ok" in answer and not result.committed:
            result.add(UNTRUE, f"answer: version {answer['ok']}")
        if gone := new - self.files():
            result.add(DELETED, f"deleted: {sorted(gone)[:4]}")
        result.compare(self.rows(), want, "the new table")
        if answer:
            writer.call("refresh")
            if result.expect(writer.call("append", "after", 0), STUCK, "after a refresh"):
                want["after"] = 1
        self.go_on(result, want, past=PAST)  # past the version left behind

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

    def replaced_at_commit(self, commits: int) -> tuple[Process, dict[str, int]]:
        """Replaces the table when a writer of the old one has made all its checks, and only its PUT is left.

        Returns the writer, still held, and the rows of the new table.
        """
        commit = self.steps("fresh").commit
        self.replacement(commits)
        writer, _ = self.start("fresh")
        self.gate.reset(held_from(commit))
        writer.send("append", "w", 0, BATCH)
        self.require(self.gate.reached.wait(PATIENCE), "the writer never came to its commit")
        return writer, self.replace(commits)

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
        _, want = self.replaced_at_commit(commits)
        self.require(self.leave(Result("", "")), "no version is left behind")
        return want

    def dropper(self) -> Iterator[Result]:
        """A writer appends while the process that drops the table is held."""
        for number in range(1, 50):
            result = Result("dropper", str(number))
            process, _ = self.start("fresh")
            self.holder.do("open", TABLE)
            self.gate.reset(held_from(number))
            process.send("drop", TABLE)
            if not self.gate.reached.wait(2):
                self.require(number > 1, "the drop made no request")
                return
            result.request = str(self.gate.met)
            answer = self.holder.call("append", "w", 0, BATCH)
            self.require(number > 2 or "ok" in answer, f"no append before the drop: {answer}")
            self.direct.gate.settle()
            self.gate.open()
            result.expect(process.answer(), STUCK, "drop")
            result.expect(process.call("create", TABLE), STUCK, "create")
            result.compare(self.rows(), {}, "the new table")
            if "ok" in (late := self.holder.call("append", "w", 1)):
                result.add(UNTRUE, f"the old handle wrote version {late['ok']}")
            self.holder.call("open", TABLE)
            self.go_on(result, {}, past=PAST)
            yield result

    def stale(self) -> Iterator[Result]:
        """Two writers of the old table, and a new one at the same version."""
        version = self.state("fresh").version
        for ends in (False, True):
            result = Result("stale", "the first one ends" if ends else "the first one goes on")
            second = Process(self.direct, self.engine)
            self.start("fresh")  # its writer is replaced by the next one
            second.do("open", TABLE)
            second.do("warm")
            first, want = self.replaced_at_commit(version - 1)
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
        for where, below in (("right after the newest version", 1), ("further up", 4)):
            for first in ("read", "append"):
                result = Result("cold", f"{first}, the leftover is {where}")
                want = self.leftover(self.state("fresh").version - below)
                opened = result.expect(self.late.call("open", TABLE), STUCK, "open")
                if opened and first == "read":
                    result.compare(self.late.call("read", TABLE, new=False), want, "its first read")
                if opened and result.expect(self.late.call("append", "cold", 0), STUCK, "append"):
                    want["cold"] = 1
                result.compare(self.rows(), want, "after it")
                self.holder.call("open", TABLE)
                self.go_on(result, want, past=PAST)
                yield result

    def below(self) -> Iterator[Result]:
        """Versions of a dropped table lie below the new one's.

        A writer with 0.7.0 leaves them: it doesn't look whether its table is still there, and the numbers after its
        version are free when the new table has deleted the metadata files that had them.
        """
        new = self.replacement(self.life.many)
        oldest = min(versions(new.objects))
        for top in (oldest - 1, oldest - 6):
            left = self.old_versions(top - 1, top)
            newest = max(versions(left))
            self.require(newest < oldest, f"the old v{newest} isn't below the new table's oldest, v{oldest}")
            for first in ("append", "read"):
                yield self.beside(new, left, Result("below", f"{first}, up to v{newest} below v{oldest}"), first)

    def beside(self, new: State, left: dict[str, bytes], result: Result, first: str) -> Result:
        """A new process opens a table beside versions of a dropped one, whose are the hint and the head, too."""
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
                result.compare(process.call("read", TABLE, new=False), want, "its first read")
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
        """The writer's version has expired, and its file isn't deleted yet, or that failed; nor is the next one."""
        version = self.state("fresh").version
        path = f"{FILES}metadata/v{{}}.metadata.json"
        following = self.save("one more", "fresh", 1).objects  # another writer's version of the number to write
        for left in ("the next version is there, too", "the next version is deleted"):
            result = Result("undeleted", left)
            writer, state = self.start("behind")
            with self.bucket.lock:
                for number in (version, version + 1)[: 2 if left.endswith("too") else 1]:
                    self.bucket.objects[path.format(number)] = following[path.format(number)]
            want = dict(state.rows)
            answer = writer.call("append", "w", 0, BATCH)
            if UNKNOWN in answer.get("error", "") and left.endswith("deleted"):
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
        """A batch sent again when the snapshot that knows its id has expired. A doubled row is the known limit."""
        for by in ("the same process", "a new process"):
            result = Result("again", f"by {by}")
            writer, state = self.start("fresh")
            writer.do("append", "w", 0, BATCH)
            self.gate.settle()
            self.require(self.remembers(BATCH), "the table never knew the batch")
            self.holder.do("open", TABLE)
            self.holder.do("many", "old", 5000, self.life.many)
            self.require(not self.remembers(BATCH), "the table still knows the batch")
            sender = writer if by == "the same process" else self.late
            if sender is self.late:
                self.late.do("open", TABLE)
            if "error" in sender.call("append", "w", 0, BATCH):
                sender.call("refresh")
                result.expect(sender.call("append", "w", 0, BATCH), STUCK, "sent again, after a refresh")
            want = state.rows | {"w": 1, "old": state.rows["old"] + self.life.many}
            if self.rows().get("ok", {}).get("w") == 2:
                result.known.append(KNOWN)
                want["w"] = 2
            self.go_on(result, want)
            yield result

    def removers(self) -> Iterator[Result]:
        """Two processes delete a leftover, and the other one has used its number when the first goes on.

        The first one's DELETE is on its way until then, or was answered with 503. After that it must not come again
        before the process has looked what is there now.
        """
        number = self.state("fresh").version + 1
        name = f"/v{number}.metadata.json"
        for how in ("answered with 503", "slow"):
            for where, below in (("right after the newest version", 1), ("further up", 3)):
                result = Result("removers", f"{how}, the leftover is {where}")
                want = self.leftover(self.state("fresh").version - below)
                seen: list[Request] = []

                def late(request: Request, how: str = how, seen: list[Request] = seen) -> Fate:
                    if request.deletes(name):
                        seen.append(request)
                        return Fate.BUSY if how != "slow" and len(seen) == 1 else Fate.HOLD
                    return Fate.HOLD if seen and how != "slow" else Fate.SERVE

                first = self.writer()
                first.call("open", TABLE)
                self.holder.call("open", TABLE)
                self.gate.reset(late)
                first.send("many", "first", 0, 4)
                self.require(self.gate.reached.wait(PATIENCE), "the first one never deleted the leftover")
                result.request = str(self.gate.met)
                version = seconds = 0
                while version < number:
                    version, seconds = self.holder.do("append", "second", seconds), seconds + 1
                self.require(version == number, f"the second one has written v{version}, not v{number}")
                before = self.files()
                self.gate.open()
                answer = first.answer()
                self.gate.settle()
                if f"metadata{name}" in before - self.files():
                    result.add(DELETED, f"the late DELETE removed {name}, written by the second one")
                if unread := self.unread(name):
                    result.add(UNREAD, f"{name}: {', '.join(map(str, unread))}")
                want["second"] = seconds
                if result.expect(answer, STUCK, "the first one"):
                    want["first"] = 4
                result.compare(self.rows(), want, "after both")
                self.go_on(result, want, past=PAST)
                yield result

    def group(self, name: str, *, quick: bool = False, issue: int = 0) -> list[Result]:
        """All orders of a group, or the ones around its commit. ``issue``: an open bug that counts as wrong."""
        results: list[Result] = []
        began = time.monotonic()
        try:
            for result in self.orders(name, quick=quick):
                result.seconds, began = round(time.monotonic() - began, 2), time.monotonic()
                if bug := next((b for b in BUGS if b.issue != issue and b.explains(result)), None):
                    result.known.append(str(bug))
                    result.wrong.clear()
                results.append(result)
        except CheckError as e:
            results.append(Result(name, "", wrong=[BROKEN], notes=[str(e)[:400]]))
        return results

    def orders(self, name: str, *, quick: bool) -> Iterator[Result]:
        """Runs the orders of a group, one after the other."""
        if name in SCENARIOS:
            scenario: Callable[[], Iterator[Result]] = getattr(self, name)
            yield from scenario()
            return
        position, event = name.split("/")
        steps = self.steps(position)
        for number in steps.tried:
            if quick and number not in {1, steps.commit, steps.last}:
                continue
            if number > steps.commit and event.startswith("left"):
                continue  # the drop deletes the version the writer has written
            try:
                yield self.append(position, event, number)
            except CheckError as e:
                yield Result(name, str(number), str(self.gate.met or ""), wrong=[BROKEN], notes=[str(e)[:400]])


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
    issue: int = 0
    """Only the groups that run into the open bug with this issue, and it counts as wrong."""

    def chosen(self) -> list[str]:
        """The groups to run."""
        names = list(QUICK) if self.quick else groups()
        if self.issue:
            shown = {name for bug in BUGS if bug.issue == self.issue for name in bug.shown_by()}
            if not shown:
                msg = f"no group for #{self.issue} (issues: {', '.join(str(bug.issue) for bug in BUGS)})"
                raise ValueError(msg)
            names = [name for name in names if name in shown]
        if unknown := [g for g in self.groups if g not in names and g not in POSITIONS]:
            msg = f"unknown groups: {', '.join(unknown)} (groups: {', '.join(names)})"
            raise ValueError(msg)
        return [n for n in names if not self.groups or n in self.groups or n.split("/")[0] in self.groups]


def _work(options: Options, todo: mp.Queue[str | None], done: mp.Queue[tuple[str, list[Result]]]) -> None:
    """Runs groups from a queue until it ends, in a process of its own."""
    orders = Orders(options.engine, options.others, SHORT if options.quick else DEFAULT)
    for group in iter(todo.get, None):
        done.put((group, orders.group(group, quick=options.quick, issue=options.issue)))
    orders.close()


def run(options: Options) -> Iterator[tuple[str, list[Result]]]:
    """Runs groups of orders side by side; yields the results of each as it ends."""
    waiting = options.chosen()
    spawn = mp.get_context("spawn")
    todo, done = spawn.Queue(), spawn.Queue()
    workers = [spawn.Process(target=_work, args=(options, todo, done)) for _ in range(min(options.jobs, len(waiting)))]
    for group in [*waiting, *(None for _ in workers)]:
        todo.put(group)
    for worker in workers:
        worker.start()
    while waiting:
        try:
            group, results = done.get(timeout=1)
        except queue.Empty:
            if any(worker.exitcode for worker in workers):
                msg = f"a process of the check failed; not finished: {', '.join(waiting)}"
                raise RuntimeError(msg) from None
            continue
        waiting.remove(group)
        yield group, results
    for worker in workers:
        worker.join()


def table(results: Sequence[Result]) -> str:
    """What became of the rows, per group: each outcome with the orders that led to it."""
    outcomes: dict[str, dict[str, list[str]]] = defaultdict(lambda: defaultdict(list))
    for r in results:
        outcomes[r.group][", ".join(sorted(r.wrong + r.known)) or "right"].append(r.order)
    lines = []
    for group in groups():
        for outcome, orders in outcomes.get(group, {}).items():
            lines.append(f"{group:20} {outcome}: {', '.join(orders)}")
    return "\n".join(lines)


def main(options: Options, out: Path | None = None) -> bool:
    """Runs the orders and prints them; returns whether all were right."""
    began, results = time.monotonic(), []
    for group, done in run(options):
        results += done
        wrong = [r for r in done if r.wrong]
        print(
            f"{group:20} {len(done):3} orders, {len(wrong)} wrong, in {sum(r.seconds for r in done):.0f} s", flush=True
        )
        for r in wrong:
            print(f"  {r.order} ({r.request}): {', '.join(r.wrong)}", *(f"\n    {n}" for n in r.notes))
    if out:
        out.write_text("".join(json.dumps(asdict(r)) + "\n" for r in results))
    wrong = sum(bool(r.wrong) for r in results)
    bugs = sum(str(bug) in r.known for r in results for bug in BUGS)
    ran = f"{len(results)} orders, {wrong} wrong, {bugs} with an open bug, in {time.monotonic() - began:.0f} s"
    print(f"\n{table(results)}\n\n{ran}")
    return not wrong
