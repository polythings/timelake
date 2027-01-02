"""Random questions about the newest rows give what DuckDB gives, from the last-value index and without it.

The questions are those that older rows of a series don't change, and others that look much like them: joins of two
tables, bounds on the times of both, other names, and subqueries in subqueries. The tables have late rows, copies, and
series without a key. PyIceberg reads the rows that DuckDB gets from the tables' files.
"""

from __future__ import annotations

import datetime as dt
import random
from dataclasses import dataclass
from typing import TYPE_CHECKING

import duckdb
import pyarrow as pa
import pytest

import timelake
from timebench import compat_changes
from timebench.s3_memory import BUCKET, Bucket, Server

if TYPE_CHECKING:
    from collections.abc import Callable

HOUR = 3600
DAYS = 6
QUERIES = 100
INGESTED = "_ingest_ts"
Readers = tuple[timelake.Lake, timelake.Lake]
SETTING = "timelake.last_value_index_queries"


@dataclass(frozen=True)
class Names:
    """A table or a subquery in a query, and its columns."""

    table: str
    keys: tuple[str, ...]
    time: str
    value: str

    def under(self, alias: str) -> Names:
        """The same with the alias before each column."""
        keys = tuple(f"{alias}.{key}" for key in self.keys)
        return Names(alias, keys, f"{alias}.{self.time}", f"{alias}.{self.value}")


TABLES = (Names("x.a", ("device",), "time", "value"), Names("x.b", ("line", "machine"), "at", "reading"))
OTHER_VALUES = (Names("x.a", ("device",), "time", "line"), Names("x.b", ("line", "machine"), "at", "time"))
"""The same tables after another program renamed the columns that say nothing of a series."""
OTHER_KEYS = (Names("x.a", ("value",), "seen", "device"), Names("x.b", ("machine", "line"), "moment", "reading"))
"""The same after it also renamed the keys and times, some to the names of others. Then the index doesn't count."""


class Lakes:
    """The two tables in a warehouse in memory, and how they came to be."""

    def __init__(self) -> None:
        self.server = Server(bucket := Bucket())
        self.bucket = bucket
        midnight = dt.datetime.now(dt.UTC).replace(hour=0, minute=0, second=0, microsecond=0)
        self.start = int(midnight.timestamp()) - DAYS * 24 * HOUR
        self.rng = random.Random(5)  # noqa: S311 - the same rows each time, no secret
        self.names: tuple[Names, ...] = TABLES
        self.writer = self.open()
        for names in TABLES:
            columns = [(key, pa.int64()) for key in names.keys]
            schema = pa.schema([(names.time, pa.timestamp("us", "UTC")), *columns, (names.value, pa.int64())])
            self.writer.create_table(names.table, schema, time_column=names.time, series_key=list(names.keys))

    def open(self, **settings: str) -> timelake.Lake:
        options = {"timelake.version_check_interval": "0s", "datafusion.execution.target_partitions": "4"}
        return timelake.Lake(f"s3://{BUCKET}", self.server.options(), {**options, **settings})

    def readers(self, interval: str = "0s") -> Readers:
        """One that reads the index where it can, and one that doesn't."""
        every = {"timelake.version_check_interval": interval}
        return self.open(**every), self.open(**every, **{SETTING: "false"})

    def append(self, batches: int) -> None:
        """Rows of some of the series. Each batch is mostly newer than the one before, and has copies and late rows."""
        for number in range(batches):
            for names in TABLES:
                table = self.writer.table(names.table)
                table.append(self.rows(names, table.schema, number * DAYS * 24 // batches))

    def rows(self, names: Names, schema: pa.Schema, hour: int) -> pa.Table:
        rows = {}
        for _ in range(14):
            late = self.rng.choice([0, 0, 0, 1, 30])
            time = self.start + max(0, hour - late + self.rng.randrange(6)) * HOUR
            keys = tuple(self.rng.choice([None, *range(6)]) for _ in names.keys)
            rows[time, keys] = (time * 1_000_000, *keys, self.rng.randrange(9))
        columns = [pa.array(column) for column in zip(*rows.values(), strict=True)]
        fields = [schema.field(name) for name in (names.time, *names.keys, names.value)]
        return pa.table([c.cast(f.type) for c, f in zip(columns, fields, strict=True)], schema=pa.schema(fields))

    def folder(self, names: Names) -> str:
        return names.table.replace(".", "/")

    def stored(self, names: Names) -> pa.Table:
        """What the table has to have, by its files: of each series and time, the row that was written last."""
        rows = compat_changes.read(self.server, self.bucket, self.folder(names))
        rows.sort(key=lambda row: (row[INGESTED], row[compat_changes.SEQUENCE]))
        last = {(row[names.time], *(row[key] for key in names.keys)): row for row in rows}
        columns = {
            name: pa.array([row[name] for row in last.values()], pa.int64()) for name in (*names.keys, names.value)
        }
        times = [int(row[names.time]) * 1_000_000 for row in last.values()]
        return pa.table({names.time: pa.array(times, pa.timestamp("us")), **columns})


def appended(lakes: Lakes) -> Readers:
    """Nothing but appends."""
    lakes.append(8)
    return lakes.readers()


def after_retention(lakes: Lakes) -> Readers:
    """Days were dropped, and with them all rows of some series. Late rows came after that."""
    lakes.append(8)
    for names in TABLES:
        table = lakes.writer.table(names.table)
        table.append(lakes.rows(names, table.schema, 0))
        table.set_properties({"timelake.retention": "3d"})
        assert table.maintain(compact=False)["rows_dropped"] > 0
    return lakes.readers()


def after_other_values(lakes: Lakes) -> Readers:
    return renamed(lakes, OTHER_VALUES)


def after_other_keys(lakes: Lakes) -> Readers:
    return renamed(lakes, OTHER_KEYS)


def renamed(lakes: Lakes, names: tuple[Names, ...]) -> Readers:
    """Another program gave the columns these names."""
    lakes.append(8)
    timelake.flush()
    for old, new in zip(TABLES, names, strict=True):
        change = {a: b for a, b in zip(columns(old), columns(new), strict=True) if a != b}
        compat_changes.commit(lakes.bucket, lakes.folder(old), compat_changes.Change(change).edit)
    lakes.names = names
    return lakes.readers()


def after_deletes(lakes: Lakes) -> Readers:
    """Another program deleted the newest rows, and the index was built again."""
    lakes.append(8)
    timelake.flush()
    for names in TABLES:
        end = dt.datetime.fromtimestamp(lakes.start + DAYS * 20 * HOUR, dt.UTC).isoformat()
        folder = compat_changes.Folder(lakes.server, lakes.bucket, lakes.folder(names))
        folder.table().delete(f"{names.time} >= '{end}'")
        table = lakes.open().table(names.table)
        assert table.maintain(compact=False)["index_built"]
    return lakes.readers()


def after_a_rollback(lakes: Lakes) -> Readers:
    """The newest rows were taken back, and others were appended after that."""
    lakes.append(5)
    timelake.flush()
    before = [compat_changes.snapshot(lakes.server, lakes.bucket, lakes.folder(names)) for names in TABLES]
    lakes.append(8)
    for names, snapshot in zip(TABLES, before, strict=True):
        table = lakes.writer.table(names.table)
        table.rollback(snapshot)
        table.append(lakes.rows(names, table.schema, 60))
    return lakes.readers()


def at_an_older_version(lakes: Lakes) -> Readers:
    """Rows were appended that the reader doesn't know of yet."""
    lakes.append(5)
    readers = lakes.readers("1h")
    for reader in readers:
        for names in TABLES:
            reader.sql(f"SELECT count(*) AS n FROM {names.table}")
    return readers


FROM_INDEX = (appended, after_retention, after_other_values, after_a_rollback, at_an_older_version)
HISTORIES = {made.__name__: made for made in (*FROM_INDEX, after_other_keys, after_deletes)}
"""What came before the questions. After the first ones, the index answers some that it didn't before decision 87."""


def columns(names: Names) -> tuple[str, ...]:
    return (names.time, *names.keys, names.value)


class Question:
    """A random question, the same for the same seed."""

    def __init__(self, seed: int, tables: tuple[Names, ...], start: int) -> None:
        self.rng = random.Random(seed * 7919 + 17)  # noqa: S311 - the same question each time, no secret
        self.tables, self.start = tables, start
        self.aliases = 0

    def sql(self) -> str:
        forms: list[Callable[[], str]] = [self.of_one, self.of_one, self.any_row, self.join, self.join, self.found]
        return self.rng.choice([*forms, self.found, self.scalar, self.union])()

    def likely(self, share: float) -> bool:
        return self.rng.random() < share

    def alias(self) -> str:
        self.aliases += 1
        return f"s{self.aliases}"

    def moment(self) -> str:
        """A time, mostly near the end."""
        hour = self.rng.choice([self.rng.randrange(DAYS * 24), self.rng.randrange(DAYS * 24 - 40, DAYS * 24 + 6)])
        return f"TIMESTAMP '{dt.datetime.fromtimestamp(self.start + hour * HOUR, dt.UTC):%Y-%m-%d %H:%M:%S}'"

    def conditions(self, names: Names) -> list[str]:
        """Bounds on the time, and now and then a condition on a key or on a value."""
        found = []
        if self.likely(0.6):
            found.append(f"{names.time} {self.rng.choice(['>', '>='])} {self.moment()}")
        if self.likely(0.35):
            found.append(f"{names.time} {self.rng.choice(['<', '<='])} {self.moment()}")
        if self.likely(0.1):
            found.append(f"{names.time} BETWEEN {self.moment()} AND {self.moment()}")
        if self.likely(0.25):
            kinds = ["= 2", "IS NULL", "IS NOT NULL", "IN (1, 3, 9)", "> 1"]
            found.append(f"{self.rng.choice(names.keys)} {self.rng.choice(kinds)}")
        if self.likely(0.1):
            found.append(f"{names.value} < {self.rng.randrange(9)}")
        self.rng.shuffle(found)
        return found

    def where(self, *conditions: str) -> str:
        return f" WHERE {' AND '.join(conditions)}" if conditions else ""

    def source(self, depth: int = 0) -> tuple[str, Names]:
        """A table, or a subquery that gives its columns other names."""
        alias = self.alias()
        if depth > 2 or self.likely(0.55):
            names = self.rng.choice(self.tables)
            return f"{names.table} {alias}", names.under(alias)
        below, names = self.source(depth + 1)
        where = self.where(*self.conditions(names))
        key, other = self.rng.choice(names.keys), self.rng.choice(names.keys)
        new = Names("", ("k", "j"), *self.rng.choice([("t", "v"), ("value", "time"), ("at", "device")]))
        kind = self.rng.random()
        rest = f"AS {new.value} FROM {below}{where}"
        series = f"{key} AS k, {other} AS j"
        if kind < 0.2:
            inner = f"SELECT {series}, max({names.time}) AS {new.time}, count(*) {rest} GROUP BY {key}, {other}"
        else:
            distinct, value = ("DISTINCT ", "1") if kind < 0.3 else ("", names.value)
            inner = f"SELECT {distinct}{series}, {names.time} AS {new.time}, {value} {rest}"
        return f"({inner}) {alias}", new.under(alias)

    def answer(self, source: str, sides: list[Names], conditions: list[str]) -> str:
        """What is asked of the rows: times, series, or how many there are."""
        where = self.where(*conditions)
        keys = [key for side in sides for key in side.keys]
        key, others = self.rng.choice(keys), ", ".join(dict.fromkeys(self.rng.choices(keys, k=2)))
        times = ", ".join(f"max({side.time}) AS m{i}" for i, side in enumerate(sides))
        one = self.rng.choice(sides)
        asked = [times, times, f"{times}, count(DISTINCT {key}) AS n", f"min({one.time}) AS m, max({one.time}) AS n"]
        asked += [f"count(DISTINCT {key}) AS n", f"max({one.value}) AS m", f"count(*) AS n, {times}"]
        kind = self.rng.random()
        if kind < 0.4:
            return f"SELECT {self.rng.choice(asked)} FROM {source}{where}"
        if kind < 0.75:
            having = f" HAVING max({one.time}) > {self.moment()}" if self.likely(0.3) else ""
            return f"SELECT {key} AS g, {self.rng.choice(asked)} FROM {source}{where} GROUP BY {key}{having}"
        if kind < 0.9:
            return f"SELECT DISTINCT {others} FROM {source}{where}"
        return f"SELECT {one.time} AS o FROM {source}{where} ORDER BY {one.time} DESC NULLS LAST LIMIT 1"

    def of_one(self) -> str:
        source, names = self.source()
        return self.answer(source, [names], self.conditions(names))

    def any_row(self) -> str:
        """Whether there is a row. Which one it is can differ, so only its number counts."""
        source, names = self.source()
        where = self.where(*self.conditions(names))
        if self.likely(0.5):
            return f"SELECT EXISTS (SELECT 1 FROM {source}{where}) AS found"
        offset = " OFFSET 1" if self.likely(0.1) else ""
        return f"SELECT count(*) AS n FROM (SELECT {names.time} FROM {source}{where} LIMIT 1{offset}) o"

    def join(self) -> str:
        (left, a), (right, b) = self.source(), self.source()
        kind = self.rng.choice(["JOIN", "JOIN", "JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", "SEMI", "ANTI"])
        on = [f"{self.rng.choice(a.keys)} = {self.rng.choice(b.keys)}"]
        if self.likely(0.3):
            on.append(f"{a.time} {self.rng.choice(['<', '<=', '=', '>', '>='])} {b.time}")
        if self.likely(0.3):
            on += self.conditions(self.rng.choice([a, b]))
        conditions, sides = self.conditions(a), [a]
        if kind not in ("SEMI", "ANTI"):
            conditions, sides = conditions + self.conditions(b), [a, b]
        else:
            kind = f"LEFT {kind} JOIN"
        return self.answer(f"{left} {kind} {right} ON {' AND '.join(on)}", sides, conditions)

    def found(self, depth: int = 0) -> str:
        """Rows that others are there for, or aren't."""
        source, names = self.source()
        return self.answer(source, [names], [*self.conditions(names), self.looked_for(names, depth)])

    def looked_for(self, names: Names, depth: int) -> str:
        inside, other = self.source()
        conditions, no = self.conditions(other), self.rng.choice(["", "NOT "])
        if depth < 2 and self.likely(0.25):
            conditions.append(self.looked_for(other, depth + 1))
        key, same = self.rng.choice(names.keys), self.rng.choice(other.keys)
        if self.likely(0.5):
            return f"{key} {no}IN (SELECT {same} FROM {inside}{self.where(*conditions)})"
        conditions.append(f"{same} = {key}")
        if self.likely(0.3):
            conditions.append(f"{other.time} {self.rng.choice(['>', '>=', '<'])} {names.time}")
        return f"{no}EXISTS (SELECT 1 FROM {inside}{self.where(*conditions)})"

    def scalar(self) -> str:
        """A time that is compared with the newest one of a table."""
        (source, names), (inside, other) = self.source(), self.source()
        newest = f"(SELECT max({other.time}) FROM {inside}{self.where(*self.conditions(other))})"
        ago = f"{names.time} >= {newest} - INTERVAL '{self.rng.randrange(30)} hours'"
        return self.answer(source, [names], [*self.conditions(names), ago])

    def union(self) -> str:
        every = self.rng.choice(["UNION", "UNION ALL"])
        parts = []
        for _ in range(2):
            source, names = self.source()
            where = self.where(*self.conditions(names))
            parts.append(f"SELECT {names.keys[0]} AS k, {names.time} AS t FROM {source}{where}")
        return f"SELECT k, max(t) AS m FROM ({f' {every} '.join(parts)}) u GROUP BY k"


def rows(answer: pa.Table) -> list[tuple[int | None, ...]]:
    """The rows in an order, with times in microseconds."""
    numbers = [c.cast(pa.int64()).to_pylist() for c in answer.columns]
    return sorted(zip(*numbers, strict=True), key=lambda row: [(value is None, value or 0) for value in row])


class Comparison:
    """The tables after one of ``HISTORIES``, in Timelake and in DuckDB."""

    def __init__(self, history: str) -> None:
        self.lakes = lakes = Lakes()
        self.reader, self.by_scan = HISTORIES[history](lakes)
        timelake.flush()
        self.duck = duckdb.connect()
        self.duck.execute("SET threads = 1; CREATE SCHEMA x")
        for names in lakes.names:
            self.duck.register("data", lakes.stored(names))
            self.duck.execute(f"CREATE TABLE {names.table} AS FROM data")
        if history == at_an_older_version.__name__:
            lakes.append(8)

    def question(self, seed: int) -> str:
        return Question(seed, self.lakes.names, self.lakes.start).sql()

    def expected(self, sql: str) -> list[tuple[int | None, ...]]:
        sql = sql.replace("LEFT SEMI", "SEMI").replace("LEFT ANTI", "ANTI")
        return rows(self.duck.sql(sql).to_arrow_table())

    def answer(self, sql: str, reader: timelake.Lake) -> tuple[list[tuple[int | None, ...]] | str, bool]:
        """The rows or the error, and whether no data file was considered."""
        try:
            found, stats = reader.sql_with_stats(sql)
        except (ValueError, RuntimeError) as error:
            return str(error), False
        return rows(pa.table(found)), not stats["scan"]["files"]

    def close(self) -> None:
        self.duck.close()
        self.lakes.server.close()


@pytest.mark.parametrize("history", HISTORIES)
def test_questions_about_the_newest_rows_give_what_duckdb_gives(history: str) -> None:
    comparison = Comparison(history)
    wrong, errors, from_index = [], [], 0
    for seed in range(QUERIES):
        sql = comparison.question(seed)
        found, by_index = comparison.answer(sql, comparison.reader)
        by_scan, without = comparison.answer(sql, comparison.by_scan)
        from_index += by_index and not without
        if isinstance(found, str) or isinstance(by_scan, str):
            errors.append(f"{found}, and by scan {by_scan}: {sql}")
        elif not found == by_scan == comparison.expected(sql):
            wrong.append(sql)
    comparison.close()
    assert not wrong, "\n".join(wrong)
    assert not errors, "\n".join(errors)
    assert from_index > QUERIES / 10 or HISTORIES[history] not in FROM_INDEX
