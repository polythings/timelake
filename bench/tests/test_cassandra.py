"""Cassandra's reader: the plans of its queries, the statements that they become in both layouts, and the answers.

The server is a stand-in that answers the statements of the tests, so no test needs one.
"""

from __future__ import annotations

import datetime as dt
import struct
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Self

import duckdb
import pytest

from timebench.queries import raw_queries
from timebench.systems import cassandra
from timebench.systems.cassandra import Fetch, Page, Plan, Want
from timebench.targets import Tuning
from timebench.workloads import suite_queries, workloads

if TYPE_CHECKING:
    from collections.abc import Callable

DAY = 86_400_000
JAN_3 = 1_767_398_400_000
TABLES = {"tags": {"tag": "text", "area": "text", "": ""}, "readings": {"value": "double", "quality": "int"}}


def page(types: str, *rows: tuple[Any, ...]) -> Page:
    """Rows in the protocol's form; ``types`` are those of ``struct``, and ``s`` for a text."""
    data = b""
    for row in rows:
        for kind, value in zip(types, row, strict=True):
            raw = b"" if value is None else value.encode() if kind == "s" else struct.pack(f">{kind}", value)
            data += struct.pack(">i", -1 if value is None else len(raw)) + raw
    return Page(len(rows), data)


class Server:
    """Answers statements with what it was given for them, in pages, and notes what it was asked."""

    def __init__(self, answers: dict[str, Callable[..., list[Page]]]) -> None:
        self.answers = answers
        self.asked: list[tuple[str, tuple[Any, ...]]] = []

    def set_keyspace(self, _: str) -> None:
        pass

    def prepare(self, cql: str) -> str:
        return cql

    def execute_async(self, cql: str, values: tuple[Any, ...]) -> Answer:
        self.asked.append((cql, values))
        table = cql.partition(" FROM ")[2].split()[0]
        return Answer(self.answers[table](cql, *values))


class Answer:
    """A request's pages, one after the other."""

    def __init__(self, pages: list[Page]) -> None:
        self.pages = pages

    @property
    def has_more_pages(self) -> bool:
        return bool(self.pages)

    def add_callbacks(self, done: Callable[[Page], None], _: object) -> Self:
        self.done = done
        self.start_fetching_next_page()
        return self

    def start_fetching_next_page(self) -> None:
        self.done(self.pages.pop(0))


def reader(
    monkeypatch: pytest.MonkeyPatch, *, tuned: bool, **answers: Callable[..., list[Page]]
) -> tuple[cassandra.Reader, Server]:
    server = Server({"tags": lambda *_: [page("ss", ("a", "north"), ("b", "south"))], **answers})
    monkeypatch.setattr(cassandra, "connect", lambda _: server)
    return cassandra.Reader("nowhere:1", "bench", TABLES, tuned=tuned), server


def test_a_plan_is_read() -> None:
    plan = Plan.parse("""
        FETCH r = avg(value) AS mean, quality FROM readings FOR (SELECT tag FROM tags WHERE (area = 'x'))
        WHERE value > 1 SINCE TIMESTAMP '2026-01-03 00:00:00' UNTIL TIMESTAMPTZ '2026-01-03 01:00:00+00' EVERY 10m;
        LATEST l = value FROM readings;
        SELECT * FROM r JOIN l USING (series);
    """)
    series, until = "SELECT tag FROM tags WHERE (area = 'x')", JAN_3 + 3_600_000
    wants = [Want("value", "mean", "avg"), Want("quality", "quality")]
    first = Fetch("r", "readings", wants, False, series, "value > 1", JAN_3, until, "10m")
    assert plan.fetches == [first, Fetch("l", "readings", [Want("value", "value")], latest=True)]
    assert plan.sql == "SELECT * FROM r JOIN l USING (series)"
    with pytest.raises(ValueError, match="not a fetch"):
        Plan.parse("FETCH all; SELECT 1")


@pytest.mark.parametrize("name", ["tsbs-iot", "iiot"])
def test_cassandra_has_a_plan_for_every_query(name: str) -> None:
    workload = workloads()[name]()
    now = workload.stages()[-1].now
    freshness = workload.freshness_query()
    assert freshness is not None
    for query in [freshness, *workload.queries(), *suite_queries(workload.reads_suite or "")]:
        assert "cassandra" in query.variants, query.name
        for tuning in Tuning:
            plan = Plan.parse(query.sql_for("cassandra", tuning, now))
            assert plan.fetches, query.name
            assert "@B1" not in plan.sql
            assert "@EPOCH" not in plan.sql
    said = [sql for suite in ("iiot", "tsbs_iot") for n, sql in raw_queries(suite) if n.endswith("[cassandra]")]
    assert said


def test_a_mean_of_no_values_is_null() -> None:
    query = next(q for q in suite_queries("iot_point") if q.name == "fleet-last-hour-avg")
    plan = Plan.parse(query.sql_for("cassandra", Tuning.TUNED))
    con = duckdb.connect()
    con.execute("CREATE TABLE r AS FROM (VALUES ('1', 0.0, 0), ('2', 3.0, 2)) AS t (series, total, n)")
    assert sorted(con.execute(plan.sql).fetchall()) == [(1, None), (2, 1.5)]


def test_pages_are_read_with_nulls_and_texts() -> None:
    numbers = page("qdi?", (1, 1.5, 2, True), (2, 2.5, 3, False)).columns(["timestamp", "double", "int", "boolean"])
    assert [column.tolist() for column in numbers] == [[1, 2], [1.5, 2.5], [2, 3], [True, False]]
    mixed = page("qsd", (1, "ä", None), (2, None, 2.5)).columns(["bigint", "text", "double"])
    assert mixed == [[1, 2], ["ä", None], [None, 2.5]]
    # As long as rows without nulls, but not such rows.
    assert page("si", ("four", None)).columns(["int", "int"])[1] == [None]


def test_partitions_follow_the_layout() -> None:
    assert cassandra.parts_between(JAN_3 - 1, JAN_3 + 1, tuned=True) == [JAN_3, JAN_3 - DAY]
    assert cassandra.parts_between(JAN_3 - DAY, JAN_3, tuned=True) == [JAN_3 - DAY]
    january, december = JAN_3 - 2 * DAY, JAN_3 - 33 * DAY
    assert cassandra.parts_between(JAN_3 - 3 * DAY, JAN_3, tuned=False) == [january, december]


def test_a_tuned_reader_asks_each_day_of_each_series(monkeypatch: pytest.MonkeyPatch) -> None:
    def rows(_: str, series: str, part: int, *__: int) -> list[Page]:
        if series == "b":
            return [page("qd")]
        return [page("qd", (part + 1000, 1.0)), page("qd", (part, 3.0))]

    plans, server = reader(monkeypatch, tuned=True, readings=rows)
    answer = plans(
        "FETCH r = value FROM readings SINCE '2026-01-02' UNTIL '2026-01-04';"
        "SELECT series, count(*) AS n, sum(value) AS total, max(time) AS last FROM r GROUP BY series"
    )
    last = dt.datetime(2026, 1, 3, 0, 0, 1, tzinfo=dt.timezone.utc)
    assert answer.to_pylist() == [{"series": "a", "n": 4, "total": 8.0, "last": last}]
    asked = [values for cql, values in server.asked if "readings" in cql]
    bounds = (JAN_3 - DAY, JAN_3 + DAY)
    assert asked == [(s, part, *bounds) for s in "ab" for part in (JAN_3, JAN_3 - DAY)]
    assert server.asked[-1][0] == (
        'SELECT time AS at, "value" AS value FROM readings WHERE series = ? AND part = ? AND time >= ? AND time < ?'
    )


def test_a_default_reader_puts_the_values_of_a_time_together(monkeypatch: pytest.MonkeyPatch) -> None:
    def rows(cql: str, _: str, key: str, part: int) -> list[Page]:
        if key == "value":
            return [page("qd", (part, 1.5), (part + DAY, 2.5))]
        assert "long_v AS quality" in cql
        return [page("qq", (part, 7))]

    plans, server = reader(monkeypatch, tuned=False, readings=rows, readings_parts=lambda *_: [page("q", (JAN_3,))])
    answer = plans(
        "FETCH r = value, quality FROM readings FOR (SELECT tag FROM tags WHERE area = 'north');"
        "SELECT value, quality FROM r ORDER BY time"
    )
    assert answer.to_pylist() == [{"value": 1.5, "quality": 7}, {"value": 2.5, "quality": None}]
    keys = [(cql, values) for cql, values in server.asked if "_parts" in cql]
    where = "SELECT part FROM readings_parts WHERE series = ? AND key = ?"
    assert keys == [(where, ("a", "value")), (where, ("a", "quality"))]


@pytest.mark.parametrize("tuned", [True, False])
def test_functions_are_asked_by_bucket_and_partition(monkeypatch: pytest.MonkeyPatch, *, tuned: bool) -> None:
    plans, _ = reader(monkeypatch, tuned=tuned)
    step = Plan.parse("FETCH r = avg(quality) AS q FROM readings WHERE quality > 1 EVERY 1h; SELECT 1").fetches[0]
    stored = {"quality": '"quality"' if tuned else "long_v"}
    cql, kinds = plans.select(step, step.wants, stored, None if tuned else "quality")
    key, column = ("", '"quality"') if tuned else (" AND key = ?", "long_v")
    assert cql == (
        f"SELECT floor(time, 1h) AS at, avg(cast({column} AS double)) AS q FROM readings"
        f" WHERE series = ?{key} AND part = ? AND {column} > 1"
        f" GROUP BY series,{' key,' if key else ''} part, floor(time, 1h) ALLOW FILTERING"
    )
    assert kinds == ["timestamp", "double"]


@pytest.mark.parametrize("tuned", [True, False])
def test_the_newest_values_are_one_row_a_series(monkeypatch: pytest.MonkeyPatch, *, tuned: bool) -> None:
    def rows(cql: str, *series: str) -> list[Page]:
        assert ("WHERE series = ?" in cql) == bool(series)
        if tuned:
            return [page("sqdi", ("a", JAN_3, 1.5, 7))]
        older = [("b", "value", JAN_3 - 1, 2.5, None), ("b", "quality", JAN_3, None, 8)]
        return [page("ssqdq", ("a", "value", JAN_3, 1.5, None), ("a", "quality", JAN_3, None, 7), *older)]

    plans, _ = reader(monkeypatch, tuned=tuned, readings_latest=rows)
    time = dt.datetime(2026, 1, 3, tzinfo=dt.timezone.utc)
    for series in ("", " FOR (SELECT 'a')"):
        answer = plans(f"LATEST r = value, quality FROM readings{series}; SELECT * FROM r")
        first, *others = answer.to_pylist()
        assert first == {"series": "a", "time": time, "value": 1.5, "quality": 7}
        newest = {"series": "b", "time": time, "value": None, "quality": 8}
        assert others == ([] if tuned else [newest]), "a value from before the newest reading isn't its value"


def test_the_newest_rows_are_read_until_there_are_enough(monkeypatch: pytest.MonkeyPatch) -> None:
    found = {JAN_3: 1, JAN_3 - DAY: 2, JAN_3 - 2 * DAY: 2}

    def rows(_: str, __: str, part: int) -> list[Page]:
        return [page("qd", *((part + i, 1.0) for i in range(found[part])))]

    parts = [page("q", *((part,) for part in sorted(found)))]
    plans, server = reader(monkeypatch, tuned=True, readings=rows, readings_parts=lambda *_: list(parts))
    answer = plans("FETCH r = value FROM readings FOR (SELECT 'a') WHERE value = 1 NEWEST 3; SELECT * FROM r")
    assert answer.num_rows == 3
    assert [values[1] for cql, values in server.asked if "LIMIT 3" in cql] == [JAN_3, JAN_3 - DAY]


def test_an_error_of_the_server_ends_the_query(monkeypatch: pytest.MonkeyPatch) -> None:
    plans, server = reader(monkeypatch, tuned=True)
    failing = SimpleNamespace(add_callbacks=lambda _, error: error(TimeoutError("too slow")))
    vars(server)["execute_async"] = lambda *_: failing
    with pytest.raises(TimeoutError, match="too slow"):
        plans("LATEST r = value FROM readings; SELECT * FROM r")
