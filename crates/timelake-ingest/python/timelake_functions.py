"""Functions on incoming data: how a program defines them, and the process that runs them.

    import timelake_functions as tl

    @tl.function(per=["room"], reads=["temperature"], state={"level": float})
    def too_high(rows, state, out):
        for temperature in rows["temperature"].tolist():
            state.level = temperature if state.level is None else 0.9 * state.level + 0.1 * temperature
        out.incident(state.level > 30, value=state.level)

`timelake-ingest` starts this file with the program's as its argument, and talks to it over its standard input and
output. It needs `pyarrow` and `numpy`.
"""

from __future__ import annotations

import importlib.util
import json
import os
import re
import struct
import sys
import time
import traceback
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, BinaryIO, cast

import numpy as np
import pyarrow as pa

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Mapping, Sequence
    from types import FunctionType

#: Of the messages between this process and the one that started it.
PROTOCOL = 1

TIME = pa.timestamp("us", tz="UTC")
TYPES: dict[type, str] = {float: "double", int: "long", bool: "boolean", str: "string", datetime: "timestamptz"}
ARROW = {
    "double": pa.float64(),
    "long": pa.int64(),
    "boolean": pa.bool_(),
    "string": pa.string(),
    "timestamptz": TIME,
}
SECONDS = {"ms": 0.001, "s": 1, "m": 60, "h": 3600, "d": 86400}

#: The columns that every state has besides its own: when to call again, and since when an incident is open.
WAKE, OPEN = "_wake", "_open"

EVENT = pa.schema(
    [
        ("group", pa.int32()),
        ("clock", pa.int64()),
        ("state", pa.string()),
        ("time", pa.int64()),
        ("raised_at", pa.int64()),
        ("since", pa.int64()),
        ("until", pa.int64()),
        ("rows", pa.int64()),
        ("value", pa.float64()),
        ("severity", pa.string()),
        ("message", pa.string()),
        ("target", pa.string()),
        ("params", pa.string()),
        ("expires", pa.int64()),
    ]
)


def micros(span: str | timedelta | None) -> int | None:
    """`"5m"` or a `timedelta` in microseconds."""
    if span is None:
        return None
    if isinstance(span, timedelta):
        return span // timedelta(microseconds=1)
    found = re.fullmatch(r"(\d+(?:\.\d+)?)(ms|s|m|h|d)", span)
    if found is None:
        raise ValueError(f"{span!r} isn't a span such as 30s, 5m, or 1h")
    return round(float(found[1]) * SECONDS[found[2]] * 1_000_000)


def types(columns: Mapping[str, type | str] | None) -> dict[str, str]:
    """The names of the types, for a table and for Arrow."""
    named = {name: TYPES.get(kind, "") if isinstance(kind, type) else kind for name, kind in (columns or {}).items()}
    for name, kind in named.items():
        if kind not in ARROW:
            raise ValueError(f"column {name!r}: a type is one of {', '.join(ARROW)}")
        if name.startswith("_"):
            raise ValueError(f"column {name!r}: names that begin with _ are taken")
    return named


@dataclass
class Definition:
    """A function, and what it needs."""

    name: str
    code: FunctionType
    kind: str
    per: list[str]
    reads: list[str]
    state: dict[str, str]
    rows: dict[str, str]
    recent: int | None
    max_age: int | None

    def told(self) -> dict[str, Any]:
        """What the other process has to know."""
        return {
            "name": self.name,
            "kind": self.kind,
            "per": self.per,
            "reads": self.reads,
            "state": list(self.state.items()),
            "rows": list(self.rows.items()),
            "recent": self.recent,
            "max_age": self.max_age,
        }


DEFINED: dict[str, Definition] = {}


def _define(code: FunctionType, kind: str, columns: Mapping[str, Any], times: Mapping[str, Any]) -> FunctionType:
    name = code.__name__
    if name in DEFINED:
        raise ValueError(f"there are two functions {name!r}")
    DEFINED[name] = Definition(
        name=name,
        code=code,
        kind=kind,
        per=list(columns["per"]),
        reads=list(columns["reads"]),
        state=types(columns.get("state")),
        rows=types(columns.get("rows")),
        recent=micros(times.get("recent")),
        max_age=micros(times.get("max_age")),
    )
    return code


def function(  # noqa: PLR0913 - settings, each by its name
    *,
    per: Sequence[str],
    reads: Sequence[str],
    state: Mapping[str, type | str] | None = None,
    rows: Mapping[str, type | str] | None = None,
    recent: str | timedelta | None = None,
    max_age: str | timedelta | None = "10m",
) -> Callable[[FunctionType], FunctionType]:
    """A function that is called with the new rows of a series, or of a group of them, in the order they arrived.

    It is called once for all rows of the series that arrived together, `code(rows, state, out)`.

    - `per`: the columns whose values name the series or group.
    - `reads`: the columns that it needs besides these and the time.
    - `state`: what it remembers from one call to the next. Every value is `None` at first.
    - `rows`: the columns of the rows that it returns, besides those of `per` and the time.
    - `recent`: how far `rows.recent` goes back before the newest row.
    - `max_age`: rows that were older than this when they arrived aren't shown to it. `None` shows all.
    """
    columns = {"per": per, "reads": reads, "state": state, "rows": rows}
    return lambda code: _define(code, "function", columns, {"recent": recent, "max_age": max_age})


def metric(
    *, per: Sequence[str], reads: Sequence[str], rows: Mapping[str, type | str], lookback: str | timedelta
) -> Callable[[FunctionType], FunctionType]:
    """A function whose results depend on nothing but the rows of the last `lookback` before each.

    So a late or corrected row makes it compute the results again that it changes. It is called with `code(rows, out)`,
    where `rows.new` are the places that need a result, and the rows are in the order of their times.
    """
    columns = {"per": per, "reads": reads, "rows": rows}
    return lambda code: _define(code, "metric", columns, {"recent": lookback})


class Rows:
    """Rows of one series or group. Columns are NumPy arrays."""

    __slots__ = ("_all", "_first", "_last", "_new", "key")

    def __init__(self, columns: Columns, first: int, new: int, last: int, key: tuple[Any, ...]) -> None:
        self._all, self._first, self._new, self._last = columns, first, new, last
        #: The values of the columns `per`.
        self.key = key

    def __len__(self) -> int:
        return self._last - self._first

    def __getitem__(self, column: str) -> np.ndarray:
        return self._all[column][self._first : self._last]

    @property
    def time(self) -> np.ndarray:
        """The times of the rows, as `datetime64[us]`."""
        return self["time"]

    @property
    def new(self) -> range:
        """The places of the rows that are new, or need a result."""
        return range(self._new - self._first, self._last - self._first)

    @property
    def recent(self) -> Rows:
        """These rows and those before them, in the order of their times, as far as `recent` goes back."""
        return self._all.recent(self)


class Columns:
    """The rows of one call, by column."""

    def __init__(self, rows: pa.RecordBatch, recent: int | None) -> None:
        self._rows, self._recent = rows, recent
        self._arrays: dict[str, np.ndarray] = {}
        self.first = 0

    def __getitem__(self, name: str) -> np.ndarray:
        found = self._arrays.get(name)
        if found is None:
            column = self._rows.column(name)
            if pa.types.is_dictionary(column.type):
                column = column.dictionary_decode()
            found = column.to_numpy(zero_copy_only=False)
            self._arrays[name] = found
        return found

    def recent(self, rows: Rows) -> Rows:
        """The rows of the group up to the last one of `rows`, by time."""
        first, last = self.first, rows._last
        times = self["time"][first:last]
        since = times.max() - np.timedelta64(self._recent or 0, "us")
        if (times[1:] >= times[:-1]).all():
            begin = first + int(np.searchsorted(times, since, side="right"))
            return Rows(self, begin, max(begin, rows._first), last, rows.key)
        order = np.argsort(times, kind="stable")
        order = first + order[times[order] > since]
        taken = Columns(self._rows.take(pa.array(order)), self._recent)
        return Rows(taken, 0, len(order), len(order), rows.key)


class State:
    """What a function remembers of one series: an attribute for each of its names."""

    if TYPE_CHECKING:

        def __getattr__(self, name: str) -> Any: ...  # noqa: ANN401 - as the function's `state` says

        def __setattr__(self, name: str, value: object) -> None: ...

    def __init__(self, values: dict[str, Any]) -> None:
        self.__dict__.update(values)


@dataclass
class Out:
    """What the function returns for one series."""

    _rows: list[tuple[Any, ...]]
    _events: list[tuple[Any, ...]]
    _names: tuple[str, ...]
    _group: int = 0
    _seen: tuple[int, int, int] = (0, 0, 0)
    _wake: int | None = None
    _open: int | None = None
    #: The time by which the function has to go: when these rows arrived, or when it asked to be called.
    now: np.datetime64 = field(default_factory=lambda: np.datetime64(0, "us"))

    def row(self, time: object, **values: object) -> None:
        """Adds a row to the function's table."""
        if values.keys() - set(self._names):
            raise TypeError(f"rows have the columns {', '.join(self._names)}, not {', '.join(values)}")
        self._rows.append((self._group, _micros(time), *(values.get(name) for name in self._names)))

    def wake(self, at: object) -> None:
        """Calls the function at this time, unless it asks for another one before. `None`: never."""
        self._wake = None if at is None else _micros(at)

    def incident(self, is_open: object, *, time: object = None, value: float | None = None, **about: object) -> None:
        """Says whether something is the case. An event is stored when that changes."""
        if bool(is_open) == (self._open is not None):
            return
        at = _micros(self.now) if time is None else _micros(time)
        raised_at = at if self._open is None else self._open
        self._event("raised" if is_open else "cleared", at, raised_at, value, about)
        self._open = at if is_open else None

    def event(self, *, time: object = None, value: float | None = None, **about: object) -> None:
        """An event that has no end."""
        at = _micros(self.now) if time is None else _micros(time)
        self._event("fired", at, at, value, about)

    def request(self, target: str, *, valid_for: str | timedelta, **params: object) -> None:
        """Asks the application for an action, which it must not carry out after `valid_for`."""
        until = _micros(self.now) + cast("int", micros(valid_for))
        at = _micros(self.now)
        self._event("fired", at, at, None, {"target": target, "params": params, "expires": until})

    def _event(self, state: str, at: int, raised_at: int, value: float | None, about: Mapping[str, Any]) -> None:
        unknown = about.keys() - {"since", "severity", "message", "target", "params", "expires"}
        if unknown:
            raise TypeError(f"an event has no {', '.join(unknown)}")
        since, until, rows = self._seen
        params = about.get("params")
        since = _micros(about["since"]) if "since" in about else since
        self._events.append(
            (
                self._group,
                _micros(self.now),
                state,
                at,
                raised_at,
                since,
                max(until, since + 1),
                rows,
                None if value is None else float(value),
                about.get("severity"),
                about.get("message"),
                about.get("target"),
                None if params is None else json.dumps(params, sort_keys=True),
                about.get("expires"),
            )
        )


def _micros(at: object) -> int:
    """A time in microseconds."""
    if isinstance(at, int | np.integer):
        return int(at)
    if isinstance(at, datetime):
        if at.tzinfo is None:
            raise ValueError("a time needs a time zone")
        return (at - datetime(1970, 1, 1, tzinfo=at.tzinfo)) // timedelta(microseconds=1)
    return int(np.datetime64(cast("Any", at), "us").astype(np.int64))


def _column(values: Sequence[Any], kind: pa.DataType) -> pa.Array:
    if pa.types.is_timestamp(kind):
        return pa.array([None if v is None else _micros(v) for v in values], pa.int64()).cast(kind)
    return pa.array([v.item() if isinstance(v, np.generic) else v for v in values], kind)


def _batch(rows: Sequence[tuple[Any, ...]], schema: pa.Schema) -> pa.RecordBatch:
    columns: Sequence[Sequence[Any]] = list(zip(*rows, strict=True)) if rows else [()] * len(schema)
    return pa.record_batch([_column(c, f.type) for c, f in zip(columns, schema, strict=True)], schema=schema)


@dataclass
class Answer:
    """What a call came to."""

    state: pa.RecordBatch
    rows: pa.RecordBatch
    events: pa.RecordBatch
    #: The group and the error of each that failed. Nothing of it is in the others.
    failed: list[tuple[int, str]]


def _calls(clock: np.ndarray, new: int, last: int) -> Iterator[tuple[int, int]]:
    """The rows from `new` to `last`, cut where the time of their arrival changes."""
    while new < last:
        end = new + 1
        while end < last and clock[end] == clock[new]:
            end += 1
        yield new, end
        new = end


class Runner:
    """Runs one function."""

    def __init__(self, definition: Definition) -> None:
        self.of = definition
        self.state = pa.schema(
            [(n, ARROW[t]) for n, t in definition.state.items()] + [(WAKE, pa.int64()), (OPEN, pa.int64())]
        )
        named = [(n, ARROW[t]) for n, t in definition.rows.items()]
        self.rows = pa.schema([("group", pa.int32()), ("time", pa.int64()), *named])

    def run(self, groups: pa.RecordBatch, rows: pa.RecordBatch) -> Answer:
        """Calls the function for each group."""
        columns = Columns(rows, self.of.recent)
        out = Out([], [], tuple(self.of.rows))
        names, failed, states = self.state.names, [], []
        keys = [()] * groups.num_rows
        if self.of.per:
            keys = list(zip(*(groups.column(name).to_pylist() for name in self.of.per), strict=True))
        bounds = zip(*(groups.column(name).to_pylist() for name in ("_first", "_new", "_last", "_until")), strict=True)
        before = zip(*(_values(groups.column(name)) for name in names), strict=True)
        for group, (key, (first, new, last, until), values) in enumerate(zip(keys, bounds, before, strict=True)):
            state = State(dict(zip(names, values, strict=True)))
            out._group, columns.first = group, first
            kept = len(out._rows), len(out._events)
            try:
                if self.of.kind == "metric":
                    self.of.code(Rows(columns, first, new, last, key), out)
                else:
                    self._in_order(columns, (new, last, until), (state, out), key)
                states.append(tuple(state.__dict__[name] for name in names))
            except Exception:  # noqa: BLE001
                # What it did for this group before counts as little as what comes after.
                del out._rows[kept[0] :], out._events[kept[1] :]
                failed.append((group, traceback.format_exc(limit=-3)))
                states.append(values)
        return Answer(_batch(states, self.state), _batch(out._rows, self.rows), _batch(out._events, EVENT), failed)

    def _in_order(
        self, columns: Columns, bounds: tuple[int, int, int | None], to: tuple[State, Out], key: tuple[Any, ...]
    ) -> None:
        """A call for each arrival, and in between those that the function has asked for."""
        (new, last, until), (state, out) = bounds, to
        clock, times = columns["_clock"], columns["time"]
        values = state.__dict__
        out._wake, out._open = values[WAKE], values[OPEN]
        code = self.of.code
        for begin, end in _calls(clock, new, last):
            arrived = int(clock[begin])
            while out._wake is not None and out._wake < arrived:
                self._wake(columns, begin, (state, out), key)
            out.now = np.datetime64(arrived, "us")
            some = times[begin:end]
            out._seen = _micros(some.min()), _micros(some.max()) + 1, end - begin
            code(Rows(columns, begin, begin, end, key), state, out)
        while until is not None and out._wake is not None and out._wake <= until:
            self._wake(columns, last, (state, out), key)
        values[WAKE], values[OPEN] = out._wake, out._open

    def _wake(self, columns: Columns, at: int, to: tuple[State, Out], key: tuple[Any, ...]) -> None:
        state, out = to
        due, out._wake = cast("int", out._wake), None
        out.now, out._seen = np.datetime64(due, "us"), (due, due + 1, 0)
        self.of.code(Rows(columns, at, at, at, key), state, out)
        if out._wake is not None and out._wake <= due:
            raise ValueError("wake: the next time has to be later than this one")


def _values(column: pa.Array) -> list[Any]:
    if pa.types.is_timestamp(column.type):
        return [None if v is None else np.datetime64(v, "us") for v in column.cast(pa.int64()).to_pylist()]
    return column.to_pylist()


def _read(source: BinaryIO, size: int) -> bytes:
    found = source.read(size)
    if len(found) < size:
        # The process that started this one has ended.
        raise EOFError
    return found


def receive(source: BinaryIO) -> tuple[dict[str, Any], list[pa.RecordBatch]]:
    """A message: its length and JSON, and then its batches, each an Arrow IPC stream with one batch."""
    header = json.loads(_read(source, *struct.unpack("<Q", _read(source, 8))))
    batches = []
    for size in header.pop("batches"):
        with pa.ipc.open_stream(_read(source, size)) as stream:
            batches.append(stream.read_next_batch())
    return header, batches


def send(to: BinaryIO, header: Mapping[str, Any], batches: Sequence[pa.RecordBatch] = ()) -> None:
    """Writes a message as `receive` reads it."""
    encoded = []
    for batch in batches:
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, batch.schema) as stream:
            stream.write_batch(batch)
        encoded.append(sink.getvalue())
    head = json.dumps({**header, "batches": [len(e) for e in encoded]}).encode()
    to.write(struct.pack("<Q", len(head)) + head)
    for batch in encoded:
        to.write(batch)
    to.flush()


def serve(program: Path, source: BinaryIO, to: BinaryIO) -> None:
    """Loads the program, says what it defines, and answers calls until the input ends."""
    # The program imports this module by its name, and has to find its definitions here.
    sys.modules["timelake_functions"] = sys.modules[__name__]
    sys.path.insert(0, str(program.parent))
    spec = importlib.util.spec_from_file_location("functions_of_the_pipeline", program)
    if spec is None or spec.loader is None:
        raise ImportError(f"{program} isn't a Python file")
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    send(to, {"protocol": PROTOCOL, "functions": [definition.told() for definition in DEFINED.values()]})
    runners = {name: Runner(definition) for name, definition in DEFINED.items()}
    while True:
        try:
            header, (groups, rows) = receive(source)
        except EOFError:
            return
        began = time.perf_counter()
        answer = runners[header["function"]].run(groups, rows)
        head = {"call": header["call"], "failed": answer.failed, "seconds": time.perf_counter() - began}
        send(to, head, [answer.state, answer.rows, answer.events])


def main() -> None:
    """Serves the program that is named on the command line."""
    # What the program prints goes to the log: the standard output is for the answers.
    to = os.fdopen(os.dup(1), "wb")
    os.dup2(2, 1)
    serve(Path(sys.argv[1]).resolve(), sys.stdin.buffer, to)


if __name__ == "__main__":
    main()
