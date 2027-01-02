"""Apache Cassandra, written by its Java driver (``CassandraTables.java``) and read by its Python driver.

``infra/servers.sh up cassandra`` starts a server from the project's archive, and ``cassandra-defaults`` one with the
settings that it ships; ``BENCH_CASSANDRA`` and ``BENCH_CASSANDRA_DEFAULTS`` name others.

* default: as an IoT platform keeps any device's data: a row for each value, in partitions by device, measurement, and
  month.
* tuned: a row for each reading, in partitions by device and day, the newest first, with time-window compaction, and
  the server with ``cassandra_latest.yaml``, which the project ships for evaluating the newest version.

Cassandra has no joins, and it groups only within a partition, so an application asks for what it needs of each
partition and does the rest. A ``[cassandra]`` query is such a plan (``Plan``): what to fetch, and then SQL over what
came, which DuckDB runs in the client's process. All of it is the query's time.
"""

from __future__ import annotations

import datetime as dt
import re
import threading
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, override

import numpy as np
import pyarrow as pa

from timebench.systems import (
    UNKNOWN,
    Runner,
    database_name,
    duckdb_connection,
    package_versions,
    server_storage,
    server_versions,
)
from timebench.systems.jvm import JvmSystem
from timebench.targets import Tuning

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator

    from cassandra.cluster import Session

    from timebench.targets import Place, StorageStats
    from timebench.workloads import TableSpec

IN_FLIGHT = 256
"""The requests that the reader has at the server at a time."""
PAGE_ROWS = 5000
"""The driver's default."""
WIDTHS = {"bigint": ">i8", "timestamp": ">i8", "double": ">f8", "int": ">i4", "boolean": "?"}
"""The types whose values all take the same bytes, as the protocol has them."""
ARROW = {
    "bigint": pa.int64(),
    "timestamp": pa.int64(),
    "double": pa.float64(),
    "int": pa.int32(),
    "boolean": pa.bool_(),
    "text": pa.string(),
}
VALUE_COLUMNS = {"bigint": "long_v", "int": "long_v", "double": "dbl_v", "boolean": "bool_v", "text": "str_v"}
"""The default layout's column for the values of a type."""
UNITS = {"m": 60_000, "h": 3_600_000, "d": 86_400_000}
FETCH = re.compile(
    r"(?P<how>FETCH|LATEST) (?P<name>\w+) = (?P<columns>.+?) FROM (?P<table>\w+)"
    r"(?: FOR \((?P<series>.+?)\))?(?: WHERE (?P<where>.+?))?(?: SINCE (?P<since>.+?))?(?: UNTIL (?P<until>.+?))?"
    r"(?: EVERY (?P<every>\d+[mhd]))?(?: NEWEST (?P<newest>\d+))?$"
)
COLUMN = re.compile(r"(?:(?P<function>\w+)\((?P<of>\w+)\)|(?P<raw>\w+)) AS (?P<name>\w+)|(?P<plain>\w+)")


@dataclass(frozen=True)
class Want:
    """A column that a fetch asks for: a measurement, or a function of it over a partition or the time buckets."""

    of: str
    name: str
    function: str | None = None


@dataclass(frozen=True)
class Fetch:
    """What Cassandra answers: a table of series, time, and the wanted columns.

    ``FETCH r = avg(speed) AS v FROM readings FOR (SELECT id FROM tags) WHERE speed > 1 SINCE … UNTIL … EVERY 1h``: one
    request for each partition of each series. ``count(time)`` counts the rows of a tuned table, null or not. Without
    ``EVERY``, a function is over a whole partition, whose start is the row's time, and the SQL after it puts the
    partitions together. ``NEWEST 10`` reads a series' partitions from the newest until it has as many rows. ``LATEST``
    reads the table of newest values. ``FOR`` is SQL over the table of devices; without it, all are read.
    """

    name: str
    table: str
    wants: list[Want]
    latest: bool = False
    series: str | None = None
    where: str | None = None
    since: int | None = None
    until: int | None = None
    every: str | None = None
    newest: int | None = None


@dataclass(frozen=True)
class Plan:
    """A query's fetches, and the SQL that makes the answer from them."""

    fetches: list[Fetch]
    sql: str

    @classmethod
    def parse(cls, text: str) -> Plan:
        """Reads ``FETCH …; LATEST …; SELECT …``."""
        fetches, rest = [], text.strip().rstrip(";")
        while rest.startswith(("FETCH ", "LATEST ")):
            statement, _, rest = rest.partition(";")
            rest = rest.strip()
            fetches.append(fetch(" ".join(statement.split())))
        return cls(fetches, rest)


def fetch(statement: str) -> Fetch:
    """One statement of a plan."""
    found = FETCH.match(statement)
    if not found:
        msg = f"not a fetch: {statement}"
        raise ValueError(msg)
    part = found.groupdict()
    wants = [
        Want(c["plain"] or c["raw"] or c["of"], c["plain"] or c["name"], c["function"])
        for c in COLUMN.finditer(part["columns"])
    ]
    return Fetch(
        part["name"],
        part["table"],
        wants,
        latest=part["how"] == "LATEST",
        series=part["series"],
        where=part["where"],
        since=milliseconds(part["since"]),
        until=milliseconds(part["until"]),
        every=part["every"],
        newest=int(part["newest"]) if part["newest"] else None,
    )


def milliseconds(literal: str | None) -> int | None:
    """A timestamp literal of DuckDB's as epoch milliseconds."""
    if literal is None:
        return None
    time = dt.datetime.fromisoformat(literal.split("'")[1])
    return int((time if time.tzinfo else time.replace(tzinfo=dt.timezone.utc)).timestamp() * 1000)


def part_start(time: int, *, tuned: bool) -> int:
    """The start of the partition that a time is in: a day's, or a month's. Milliseconds."""
    at = dt.datetime.fromtimestamp(time // 1000, dt.timezone.utc)
    start = at.replace(hour=0, minute=0, second=0) if tuned else at.replace(day=1, hour=0, minute=0, second=0)
    return int(start.timestamp() * 1000)


def parts_between(since: int, until: int, *, tuned: bool) -> list[int]:
    """The partitions that have times from ``since`` and before ``until``."""
    parts = [part_start(until - 1, tuned=tuned)]
    while parts[-1] > since:
        parts.append(part_start(parts[-1] - 1, tuned=tuned))
    return parts


@dataclass(frozen=True)
class Page:
    """The rows of a page as the server sent them: each value after its length in 4 bytes."""

    rows: int
    data: bytes

    def columns(self, types: list[str]) -> list[Any]:
        """The values of each column: an array of numbers, or a list."""
        if all(t in WIDTHS for t in types):
            fields = [f for i, t in enumerate(types) for f in ((f"size{i}", ">i4"), (f"value{i}", WIDTHS[t]))]
            row = np.dtype(fields)
            if len(self.data) == self.rows * row.itemsize:
                rows = np.frombuffer(self.data, row)
                if all((rows[f"size{i}"] == row[f"value{i}"].itemsize).all() for i in range(len(types))):
                    return [rows[f"value{i}"].astype(row[f"value{i}"].newbyteorder("=")) for i in range(len(types))]
        return self.with_nulls_or_texts(types)

    def with_nulls_or_texts(self, types: list[str]) -> list[list[Any]]:
        """The same value by value."""
        columns: list[list[Any]] = [[] for _ in types]
        at = 0
        for _ in range(self.rows):
            for column, kind in zip(columns, types, strict=True):
                size = int.from_bytes(self.data[at : at + 4], signed=True)
                value = self.data[at + 4 : at + 4 + max(size, 0)]
                at += 4 + len(value)
                if size < 0:
                    column.append(None)
                elif kind == "text":
                    column.append(value.decode())
                else:
                    column.append(np.frombuffer(value, WIDTHS[kind])[0].item())
        return columns


def protocol() -> Any:  # noqa: ANN401 (the driver has no types)
    """The driver's protocol, but rows stay as the server sent them (``Page``)."""
    from cassandra.protocol import ResultMessage, _ProtocolHandler, read_int

    class Rows(ResultMessage):
        def recv_results_rows(
            self,
            f: Any,  # noqa: ANN401
            protocol_version: int,  # noqa: ARG002 (the driver's method)
            user_type_map: Any,  # noqa: ANN401
            result_metadata: Any,  # noqa: ANN401, ARG002
            column_encryption_policy: Any,  # noqa: ANN401, ARG002
        ) -> None:
            self.recv_results_metadata(f, user_type_map)
            self.column_names = [c[2] for c in self.column_metadata or []]
            self.column_types = [c[3] for c in self.column_metadata or []]
            self.parsed_rows = Page(read_int(f), f.read())

    class Protocol(_ProtocolHandler):
        message_types_by_opcode = {**_ProtocolHandler.message_types_by_opcode, Rows.opcode: Rows}  # noqa: RUF012

    return Protocol


def close(session: Session) -> None:
    """Ends a session."""
    if session.cluster:
        session.cluster.shutdown()


def connect(address: str) -> Session:
    """A session with a server."""
    from cassandra.cluster import EXEC_PROFILE_DEFAULT, Cluster, ExecutionProfile
    from cassandra.policies import DCAwareRoundRobinPolicy, TokenAwarePolicy

    host, _, port = address.rpartition(":")
    profile = ExecutionProfile(
        TokenAwarePolicy(DCAwareRoundRobinPolicy("datacenter1")),
        request_timeout=None,  # the harness has its own limit
        row_factory=lambda _, rows: rows,
    )
    session = Cluster([host], int(port), execution_profiles={EXEC_PROFILE_DEFAULT: profile}).connect()
    session.client_protocol_handler = protocol()
    session.default_fetch_size = PAGE_ROWS
    return session


class Reader:
    """Runs plans: an application's process with a session."""

    def __init__(self, address: str, keyspace: str, tables: dict[str, dict[str, str]], *, tuned: bool) -> None:
        """``tables``: the columns of each table and their types, without the series and the time."""
        self.session = connect(address)
        self.session.set_keyspace(keyspace)
        self.tuned = tuned
        self.tables = {
            n: columns if "" in columns else {**columns, "time": "timestamp"} for n, columns in tables.items()
        }
        self.con = duckdb_connection(None)
        self.prepared: dict[str, Any] = {}

    def __call__(self, text: str) -> pa.Table:
        """The answer of a plan."""
        plan = Plan.parse(text)
        for name, columns in self.tables.items():
            if "" in columns and re.search(rf"\b{name}\b", text):
                self.con.register(name, self.devices(name))
        for step in plan.fetches:
            series = [str(s) for (s,) in self.con.sql(step.series).fetchall()] if step.series else None
            self.con.register(step.name, self.latest(step, series) if step.latest else self.fetched(step, series))
        return self.con.sql(plan.sql).to_arrow_table()

    def ask(self, requests: Iterable[tuple[str, tuple[Any, ...]]]) -> list[list[Page]]:
        """The pages of each request, which are sent without waiting for each other."""
        room, pages, errors = threading.Semaphore(IN_FLIGHT), [], []

        def send(cql: str, values: tuple[Any, ...]) -> None:
            if cql not in self.prepared:
                self.prepared[cql] = self.session.prepare(cql)
            got: list[Page] = []
            pages.append(got)
            room.acquire()
            future = self.session.execute_async(self.prepared[cql], values)

            def page(rows: Page) -> None:
                got.append(rows)
                if future.has_more_pages:
                    future.start_fetching_next_page()
                else:
                    room.release()

            def error(problem: Exception) -> None:
                errors.append(problem)
                room.release()

            future.add_callbacks(page, error)

        for cql, values in requests:
            send(cql, values)
            if errors:
                break
        for _ in range(IN_FLIGHT):
            room.acquire()
        if errors:
            raise errors[0]
        return pages

    def devices(self, table: str) -> pa.Table:
        """A table of devices."""
        columns = {name: kind for name, kind in self.tables[table].items() if name}
        [pages] = self.ask([(f"SELECT {', '.join(map(quoted, columns))} FROM {table}", ())])
        return arrow([p.columns(list(columns.values())) for p in pages], list(columns), list(columns.values()))

    def latest(self, step: Fetch, series: list[str] | None) -> pa.Table:
        """The newest reading of series, one row each: in the default layout, the values that have the newest time."""
        kinds = {w.of: self.tables[step.table][w.of] for w in step.wants}
        keys = ["series"] if self.tuned else ["series", "key"]
        values = [quoted(c) for c in kinds] if self.tuned else sorted({VALUE_COLUMNS[k] for k in kinds.values()})
        types = {quoted(c): k for c, k in kinds.items()} if self.tuned else COLUMN_TYPES
        cql = f"SELECT {', '.join([*keys, 'time', *values])} FROM {step.table}_latest"
        requests = [(cql, ())] if series is None else [(f"{cql} WHERE series = ?", (s,)) for s in series]
        selected = ["text"] * len(keys) + ["timestamp"] + [types[c] for c in values]
        rows: dict[str, dict[str, Any]] = {}
        for page in (p for pages in self.ask(requests) for p in pages):
            for name, *more in zip(*page.columns(selected), strict=True):
                if self.tuned:
                    rows[name] = dict(zip(["time", *kinds], more, strict=True))
                    continue
                key, time, *found = more
                row = rows.get(name, {"time": time})
                if time > row["time"]:
                    row = {"time": time}  # a measurement that the newest reading doesn't have has no value
                if time == row["time"] and key in kinds:
                    row[key] = found[values.index(VALUE_COLUMNS[kinds[key]])]
                rows[name] = row
        columns = [list(rows), *([r.get(c) for r in rows.values()] for c in ("time", *kinds))]
        names = ["series", "time", *(w.name for w in step.wants)]
        return timed(arrow([columns], names, ["text", "timestamp", *kinds.values()]))

    def fetched(self, step: Fetch, series: list[str] | None) -> pa.Table:
        """What the partitions of series have, as one table."""
        if series is None:
            devices = next(name for name, columns in self.tables.items() if "" in columns)
            series = [str(s) for s in self.devices(devices).column(0).to_pylist()]
        if self.tuned:
            return self.column_set(step, series, step.wants, None)
        measurements = list(dict.fromkeys(w.of for w in step.wants))
        parts = [self.column_set(step, series, [w for w in step.wants if w.of == m], m) for m in measurements]
        if len(parts) == 1:
            return parts[0]
        for i, part in enumerate(parts):
            self.con.register(f"part{i}", part)
        joins = " ".join(f"FULL JOIN part{i} USING (series, time)" for i in range(1, len(parts)))
        return self.con.sql(f"SELECT * FROM part0 {joins}").to_arrow_table()

    def column_set(self, step: Fetch, series: list[str], wants: list[Want], key: str | None) -> pa.Table:
        """What one table has of some columns: all of them, or those of a measurement (``key``) in the default."""
        types = self.tables[step.table]
        stored = {w.of: quoted(w.of) if key is None else VALUE_COLUMNS[types[w.of]] for w in wants}
        cql, kinds = self.select(step, wants, stored, key)
        prefix = [()] if key is None else [(key,)]
        if step.newest:
            rows = [(s, page) for s in series for page in self.newest(cql, step, (s, *prefix[0]))]
        else:
            asked = [(s, part) for s, parts in self.parts(step, series, prefix[0]) for part in parts]
            bounds = tuple(b for b in (step.since, step.until) if b is not None)
            answers = self.ask((cql, (s, *prefix[0], part, *bounds)) for s, part in asked)
            rows = [(s, page) for (s, _), pages in zip(asked, answers, strict=True) for page in pages]
        rows = [(s, page) for s, page in rows if page.rows]
        table = arrow([page.columns(kinds) for _, page in rows], ["time", *(w.name for w in wants)], kinds)
        names = {s: i for i, s in enumerate(dict.fromkeys(s for s, _ in rows))}
        codes = np.repeat(np.array([names[s] for s, _ in rows], np.int32), [page.rows for _, page in rows])
        column = pa.DictionaryArray.from_arrays(pa.array(codes, pa.int32()), pa.array(list(names), pa.string()))
        return timed(table.add_column(0, "series", column))

    def select(self, step: Fetch, wants: list[Want], stored: dict[str, str], key: str | None) -> tuple[str, list[str]]:
        """The statement that reads one partition, and the types of its columns."""
        types = {
            w.of: "bigint" if key and self.tables[step.table][w.of] == "int" else self.tables[step.table][w.of]
            for w in wants
        }
        grouped = any(w.function for w in wants)
        time = f"floor(time, {step.every})" if step.every else "part" if grouped else "time"
        columns, kinds = [f"{time} AS at"], ["timestamp"]
        for w in wants:
            kind, column = types[w.of], stored[w.of]
            if w.function == "avg" and kind != "double":
                column = f"cast({column} AS double)"
            columns.append(f"{w.function}({column}) AS {w.name}" if w.function else f"{column} AS {w.name}")
            kinds.append({"avg": "double", "count": "bigint"}.get(w.function or "", kind))
        keys = ["series", *(["key"] if key else []), "part"]
        conditions = [f"{k} = ?" for k in keys]
        conditions += ["time >= ?"] * (step.since is not None) + ["time < ?"] * (step.until is not None)
        if step.where:
            conditions.append(re.sub(r"\b(\w+)\b", lambda m: stored.get(m[1], m[1]), step.where))
        cql = f"SELECT {', '.join(columns)} FROM {step.table} WHERE {' AND '.join(conditions)}"
        if grouped:
            cql += f" GROUP BY {', '.join([*keys, *([time] if step.every else [])])}"
        if step.newest:
            cql += f" ORDER BY time DESC LIMIT {step.newest}"
        return cql + (" ALLOW FILTERING" if step.where else ""), kinds

    def parts(self, step: Fetch, series: list[str], key: tuple[str, ...]) -> Iterator[tuple[str, list[int]]]:
        """The partitions of each series, the newest first: from the times if both ends are given, else looked up."""
        if step.since is not None and step.until is not None:
            between = parts_between(step.since, step.until, tuned=self.tuned)
            yield from ((s, between) for s in series)
            return
        where = " AND ".join(f"{k} = ?" for k in (["series", "key"] if key else ["series"]))
        cql = f"SELECT part FROM {step.table}_parts WHERE {where}"
        first = None if step.since is None else part_start(step.since, tuned=self.tuned)
        for s, pages in zip(series, self.ask((cql, (s, *key)) for s in series), strict=True):
            parts = [int(p) for page in pages for p in page.columns(["timestamp"])[0]]
            yield s, sorted((p for p in parts if first is None or p >= first), reverse=True)

    def newest(self, cql: str, step: Fetch, key: tuple[str, ...]) -> Iterator[Page]:
        """The newest rows of a series: partition after partition, until there are enough."""
        [(_, parts)] = self.parts(step, [key[0]], key[1:])
        missing = step.newest or 0
        for part in parts:
            [[page]] = self.ask([(cql, (*key, part))])
            yield page
            missing -= page.rows
            if missing <= 0:
                return


COLUMN_TYPES = {"long_v": "bigint", "dbl_v": "double", "bool_v": "boolean", "str_v": "text"}
"""The default layout's columns of values."""


def quoted(name: str) -> str:
    """A name as CQL has it."""
    return f'"{name}"'


def arrow(pages: list[list[Any]], names: list[str], types: list[str]) -> pa.Table:
    """Pages of columns as one table."""
    columns = [pa.chunked_array([pa.array(p[i], ARROW[t]) for p in pages], ARROW[t]) for i, t in enumerate(types)]
    return pa.Table.from_arrays(columns, names=names)


def timed(table: pa.Table) -> pa.Table:
    """The same with its ``time``, which is in milliseconds, as a timestamp."""
    at = table.schema.get_field_index("time")
    return table.set_column(at, "time", table["time"].cast(pa.timestamp("ms", tz="UTC")))


def cql_type(kind: pa.DataType) -> str:
    """The type that the writer gives a column."""
    if pa.types.is_boolean(kind):
        return "boolean"
    if pa.types.is_integer(kind):
        return "bigint" if kind == pa.int64() else "int"
    return "double" if pa.types.is_floating(kind) else "text"


class Cassandra(JvmSystem):
    """Apache Cassandra."""

    name = "cassandra"
    title = "Apache Cassandra"
    readers = ("cassandra",)
    libraries = (
        "cassandra.cluster",
        "cassandra.policies",
        "cassandra.protocol",
        "duckdb",
        "encodings.idna",
        "pyarrow.pandas_compat",
        "pyarrow.vendored.version",
    )
    server = True
    tunings = (Tuning.TUNED, Tuning.DEFAULT)

    def __init__(self, place: Place, namespace: str) -> None:
        super().__init__(place, namespace)
        self.columns: dict[str, dict[str, str]] = {}

    @staticmethod
    def address(place: Place) -> str:
        """The server of the place's tuning."""
        config = place.config
        return config.cassandra if place.tuning == Tuning.TUNED else config.cassandra_defaults

    @override
    def server_name(self) -> str:
        return self.name if self.tuned else f"{self.name}-defaults"

    @override
    def options(self) -> dict[str, str]:
        address = self.address(self.place)
        host, _, port = address.rpartition(":")
        jmx = f"{host}:{int(port) - 1843}"  # as servers.sh places it, and as the server's own ports are apart
        return {"address": address, "jmx": jmx, "keyspace": database_name(self.place)}

    @override
    def reset(self) -> None:
        self.place.clear()
        session = connect(self.address(self.place))
        session.execute(f"DROP KEYSPACE IF EXISTS {database_name(self.place)}", timeout=120)
        close(session)
        super().reset()

    @override
    def create(self, spec: TableSpec, schema: pa.Schema) -> None:
        super().create(spec, schema)
        columns = {f.name: cql_type(f.type) for f in schema if f.name not in (*spec.series_key, spec.time_column)}
        self.columns[spec.name] = columns if spec.time_column else {**columns, "": ""}  # "": a table of devices

    @override
    def state(self) -> dict[str, Any]:
        tables = self.columns or self.place.load_state().get("tables", {})
        return {"keyspace": database_name(self.place), "tables": tables}

    @override
    def stats(self) -> StorageStats:
        session = connect(self.address(self.place))
        cql = "SELECT mebibytes FROM system_views.disk_usage WHERE keyspace_name = '{}' ALLOW FILTERING"
        [page] = session.execute(cql.format(database_name(self.place))).current_rows
        close(session)
        return server_storage(sum(int(size) for size in page.columns(["bigint"])[0]) * 2**20)

    @override
    @classmethod
    def version(cls, place: Place) -> dict[str, str]:
        from cassandra.cluster import NoHostAvailable

        def ask() -> dict[str, str]:
            session = connect(cls.address(place))
            [page] = session.execute("SELECT release_version FROM system.local").current_rows
            close(session)
            return {"cassandra": page.columns(["text"])[0][0]}

        packages = package_versions("cassandra-driver", "duckdb")
        return {**packages, **server_versions(ask, ("cassandra",), (NoHostAvailable,))}

    @override
    @classmethod
    def open_reader(cls, reader: str, place: Place, state: dict[str, Any]) -> Runner:
        return Reader(cls.address(place), state["keyspace"], state["tables"], tuned=place.tuning == Tuning.TUNED)


__all__ = ["UNKNOWN", "Cassandra", "Fetch", "Page", "Plan", "Want"]
