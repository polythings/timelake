"""Random queries with joins give the rows that DuckDB gives.

Small tables whose columns have the same names, with NULLs, in joins of all kinds, derived tables, common table
expressions, and subqueries. `joins.rs` in the engine compares plain joins with nested loops.
"""

from __future__ import annotations

import random
from string import Template
from typing import TYPE_CHECKING

import duckdb
import pyarrow as pa
import pytest

import timelake

if TYPE_CHECKING:
    from pathlib import Path

COLUMNS = ("id", "k", "v")
SIZES = (9, 14, 24, 6)
"""The rows of `x.t0` to `x.t3`."""
QUERIES = 300
FOUND_WRONG = (217, 2899)
"""Queries that were wrong with the first version of the engine's rules (#731)."""
ONLY_LEFT = ("LEFT SEMI JOIN", "LEFT ANTI JOIN")
GROUPED = 300
CONDITIONS = 300
AROUND = (
    "SELECT DISTINCT $key FROM d",
    "SELECT $key, count(*) AS n, sum(v) AS s FROM d GROUP BY $key",
    "SELECT $key FROM d GROUP BY $key",
    "SELECT count(DISTINCT id) AS n, count(*) AS a, sum(DISTINCT k) AS s FROM d",
    "SELECT $key FROM d ORDER BY $key",
    "SELECT $key FROM d ORDER BY $key DESC NULLS LAST LIMIT 4",
    "SELECT $key, sum(v) OVER (ORDER BY $key) AS s, rank() OVER (ORDER BY id) AS r FROM d",
    "SELECT id, count(*) OVER (PARTITION BY id ORDER BY k) AS s FROM d",
    "SELECT $counted AS n FROM $table t $kind d ON t.$column = d.id",
    "SELECT t.id AS a, t.v AS b FROM $table t $kind d ON t.$column = d.id",
    "SELECT a.id, count(*) AS n FROM d a $kind d b ON a.id = b.id GROUP BY a.id",
    "SELECT count(*) AS n FROM $table t WHERE t.$column IN (SELECT id FROM d)",
    "SELECT id, max(k) AS k FROM (SELECT DISTINCT id, k FROM d) e GROUP BY id",
    "SELECT count(*) AS n FROM (SELECT id FROM d UNION SELECT k FROM d) e",
    "SELECT * FROM d WHERE d.id IN (SELECT $column FROM $table)",
    "SELECT id, k, sum(v) AS v FROM d GROUP BY $sets ORDER BY id, k, v",
    "SELECT id, count(*) OVER (ORDER BY id) AS n FROM (SELECT id, k FROM d GROUP BY $sets) e",
    "SELECT e.id, s.v FROM $ordered ORDER BY e.id, s.v",
    "SELECT s.v, e.id FROM $ordered ORDER BY s.v, e.id",
    "SELECT e.id, s.v, rank() OVER (ORDER BY e.id, s.v) AS n FROM $ordered",
    "SELECT id, k, string_agg(CAST(v AS varchar), ',' ORDER BY v) AS l FROM d GROUP BY $sets",
    "SELECT $key, string_agg(CAST(v AS varchar), ',' ORDER BY v DESC) AS l FROM d GROUP BY $key",
)
"""What stands around a grouping `d`."""


def tables() -> list[pa.Table]:
    """Tables with few distinct values, so that joins find rows, and with NULLs."""
    rng = random.Random(7)  # noqa: S311 - the same rows each time, no secret

    def value(below: int) -> int | None:
        return rng.choice([None] + list(range(below)) * 2)

    def rows(table: int) -> list[tuple[int | None, ...]]:
        return [(i if table % 2 else value(12), value(5), value(7)) for i in range(SIZES[table])]

    schema = pa.schema([(name, pa.int64()) for name in COLUMNS])
    data = [rows(table) for table in range(len(SIZES))]
    return [pa.table(dict(zip(COLUMNS, zip(*r, strict=True), strict=True)), schema=schema) for r in data]


def select(columns: str, source: str, *rest: str) -> str:
    """`SELECT columns FROM source`, and what comes after it."""
    return " ".join(["SELECT", columns, "FROM", source, *filter(None, rest)])


class Query:
    """A random query, the same for the same seed."""

    def __init__(self, seed: int) -> None:
        self.rng = random.Random(seed * 7919 + 13)  # noqa: S311 - the same query each time, no secret
        self.aliases = 0
        self.common: list[tuple[str, str]] = []

    def alias(self) -> str:
        self.aliases += 1
        return f"a{self.aliases}"

    def value(self, columns: list[str]) -> str:
        column = self.rng.choice(columns)
        return column if self.rng.random() < 0.75 else f"({column} + {self.rng.choice(columns)})"

    def between(self, left: list[str], right: list[str]) -> str:
        """A condition on columns of both sides."""
        operator = self.rng.choice(["="] * 5 + ["IS NOT DISTINCT FROM", "<"])
        a, b = self.rng.choice(left), self.value(right)
        if self.rng.random() < 0.5 and operator != "<":
            a, b = b, a
        return f"({a} {operator} {b})"

    def on_one(self, columns: list[str]) -> str:
        """A condition on one column."""
        column, choice = self.rng.choice(columns), self.rng.choice
        return choice(
            [
                f"({column} = {self.rng.randrange(6)})",
                f"({column} < {self.rng.randrange(2, 9)})",
                f"({column} IS NOT NULL)",
                f"(coalesce({column}, 3) < 5)",
            ]
        )

    def condition(self, columns: list[str]) -> str:
        kind, table = self.rng.random(), f"x.t{self.rng.randrange(len(SIZES))}"
        column, alias = self.rng.choice(columns), self.alias()
        if kind < 0.4:
            return self.on_one(columns)
        if kind < 0.6 and len(columns) > 3:
            return self.between(columns[:3], columns[3:])
        if kind < 0.8:
            operator, found = self.rng.choice(["IN", "IN", "NOT IN"]), self.rng.choice(COLUMNS)
            where = self.on_one([f"{alias}.{name}" for name in COLUMNS])
            return f"{column} {operator} ({select(f'{alias}.{found}', f'{table} {alias}', 'WHERE', where)})"
        is_there, same = self.rng.choice(["", "NOT "]), f"{alias}.{self.rng.choice(COLUMNS)} = {column}"
        return f"{is_there}EXISTS ({select('1', f'{table} {alias}', 'WHERE', same)})"

    def where(self, columns: list[str], likely: float) -> str:
        conditions = []
        while self.rng.random() < likely:
            conditions.append(self.condition(columns))
        return "WHERE " + " AND ".join(conditions) if conditions else ""

    def source(self, depth: int) -> tuple[str, list[str]]:
        """A table, a common table expression, or a derived table, and its columns."""
        alias, kind = self.alias(), self.rng.random()
        columns = [f"{alias}.{name}" for name in COLUMNS]
        if self.common and kind < 0.25:
            return f"{self.rng.choice(self.common)[0]} {alias}", columns
        if kind < 0.55 or depth > 1:
            return f"x.t{self.rng.randrange(len(SIZES))} {alias}", columns
        return f"({self.derived(depth + 1)}) {alias}", columns

    def derived(self, depth: int) -> str:
        """A query whose columns have the names of the tables' columns, mostly for other values."""
        source, columns = self.join(depth, self.rng.choice([1, 1, 2, 3]))
        where = self.where(columns, 0.3)
        if self.rng.random() < 0.3:
            key, greatest = self.rng.choice(columns), self.rng.choice(columns)
            return select(f"{key} AS id, max({greatest}) AS k, count(*) AS v", source, where, "GROUP BY", key)
        distinct = "DISTINCT " if self.rng.random() < 0.15 else ""
        return select(distinct + ", ".join(f"{self.value(columns)} AS {name}" for name in COLUMNS), source, where)

    def join(self, depth: int, tables: int) -> tuple[str, list[str]]:
        if tables == 1:
            return self.source(depth)
        on_the_left = self.rng.randrange(1, tables)
        left, of_left = self.join(depth, on_the_left)
        right, of_right = self.join(depth, tables - on_the_left)
        outer = ["LEFT JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"]
        kind = self.rng.choice(["JOIN"] * 5 + outer + list(ONLY_LEFT))
        if len(of_left) == len(of_right) == len(COLUMNS) and self.rng.random() < 0.2:
            on = f"USING ({self.rng.choice(COLUMNS)})"
        else:
            on = "ON " + " AND ".join(self.between(of_left, of_right) for _ in range(self.rng.choice([1, 1, 2])))
        return f"({left} {kind} {right} {on})", of_left if kind in ONLY_LEFT else of_left + of_right

    def sql(self) -> str:
        for i in range(self.rng.choice([0, 0, 1, 2])):
            self.common.append((f"c{i}", self.derived(1)))
        source, columns = self.join(0, self.rng.choice([2, 3, 3, 4, 5]))
        where = self.where(columns, 0.4)
        if self.rng.random() < 0.2:
            key, added = self.rng.choice(columns), self.rng.choice(columns)
            query = select(f"{key} AS g, count(*) AS n, sum({added}) AS s", source, where, "GROUP BY", key)
        else:
            query = select(", ".join(f"{column} AS o{i}" for i, column in enumerate(columns)), source, where)
        common = ", ".join(f"{name} AS ({body})" for name, body in self.common)
        return f"WITH {common} {query}" if common else query


class Grouped(Query):
    """A random query over rows that have a key of a table below them several times (#747)."""

    def by_key(self) -> str:
        """A grouping by one column, which is a key of its rows, at times with constants beside it (#764)."""
        source, columns = self.source(1)
        key, other = self.rng.choice(columns), self.rng.choice(columns)
        if self.rng.random() < 0.15:
            return select(f"DISTINCT {key} AS id, 1 AS k, 2 AS v", source)
        return select(f"{key} AS id, max({other}) AS k, count(*) AS v", source, "GROUP BY", key)

    def several(self, depth: int = 0) -> str:
        """Rows of a join with such a grouping, grouped by its key and others, or several made of each by `unnest`."""
        keyed, other = self.alias(), self.alias()
        left = self.several(depth + 1) if depth < 1 and self.rng.random() < 0.25 else self.by_key()
        if self.rng.random() < 0.15:
            return select("id, k, unnest([v, 1, v]) AS v", f"({left}) {keyed}")
        right = self.by_key() if self.rng.random() < 0.3 else select("*", f"x.t{self.rng.randrange(len(SIZES))}")
        columns = [f"{side}.{name}" for side in (keyed, other) for name in COLUMNS]
        kind = self.rng.choice(["JOIN", "JOIN", "JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN"])
        sides = [f"({left}) {keyed}", f"({right}) {other}"]
        self.rng.shuffle(sides)
        source = f"{sides[0]} {kind} {sides[1]} ON {keyed}.id = {self.rng.choice(columns[3:])}"
        by = [f"{keyed}.id", *self.rng.sample(columns[1:], self.rng.choice([1, 1, 2]))]
        if self.rng.random() < 0.2:
            by[-1] = f"({by[-1]} + {self.rng.choice(columns)})"
        where, groups = self.where(columns, 0.15), ", ".join(by)
        if len(by) == len(COLUMNS):
            names = ", ".join(f"{column} AS {name}" for column, name in zip(by, COLUMNS, strict=True))
            if self.rng.random() < 0.5:
                return select(f"DISTINCT {names}", source, where)
            return select(names, source, where, "GROUP BY", groups)
        added = self.rng.choice(columns)
        total = self.rng.choice(["count(*)", f"sum({added})", f"sum(DISTINCT {added})", f"count(DISTINCT {added})"])
        return select(f"{by[0]} AS id, {by[1]} AS k, {total} AS v", source, where, "GROUP BY", groups)

    def sql(self) -> str:
        table, column = f"x.t{self.rng.randrange(len(SIZES))}", self.rng.choice(COLUMNS)
        # Two sides with an order of their own (#809). The limit keeps it, and is above the number of rows.
        sides = [
            f"({select('*', 'd', 'ORDER BY id LIMIT 99999')}) e",
            f"({select('*', table, 'ORDER BY v LIMIT 99999')}) s",
        ]
        self.rng.shuffle(sides)
        join = f" {self.rng.choice(['JOIN', 'LEFT JOIN', 'RIGHT JOIN'])} ".join(sides)
        around = Template(self.rng.choice(AROUND)).substitute(
            table=table,
            column=column,
            ordered=f"{join} ON e.{self.rng.choice(COLUMNS)} = s.{column}",
            kind=self.rng.choice(["JOIN", "LEFT JOIN", "RIGHT JOIN", "FULL JOIN", *ONLY_LEFT]),
            counted=self.rng.choice(["count(*)", "sum(t.v)", "min(t.id)"]),
            key=self.rng.choice(["id", "id", "id", "k", "id, k", "id, v"]),
            sets=self.rng.choice(["ROLLUP (id, k)", "ROLLUP (k, id)", "CUBE (id, k)", "GROUPING SETS ((id), (k), ())"]),
        )
        return f"WITH d AS ({self.several()}) {around}"


class Conditions(Query):
    """A random query whose conditions have no brackets, except around some parts of them (#810)."""

    def part(self, columns: list[str], depth: int) -> str:
        """An answer of yes, no, or NULL."""
        kind, column, other = self.rng.random(), *self.rng.sample(columns, 2)
        if kind < 0.3:
            return self.rng.choice(["a.p", "a.q", "b.p", "b.q", "true", "false"])
        if kind < 0.6:
            return f"{column} {self.rng.choice(['=', '<', '<>'])} {self.rng.choice([other, f'{other} + 1', '3'])}"
        if kind < 0.75 and depth < 2:
            return f"({self.chain(columns, depth + 1)})"
        operator = self.rng.choice(["IS DISTINCT FROM", "IS NOT DISTINCT FROM"])
        return f"({column} {operator} {self.rng.choice([other, f'{other} + 1', '3', 'NULL'])})"

    def chain(self, columns: list[str], depth: int = 0) -> str:
        """Answers with `NOT`, `AND`, `OR`, and `IS [NOT] DISTINCT FROM` between them."""
        term = self.part(columns, depth)
        if self.rng.random() < 0.6:
            term += f" {self.rng.choice(['IS DISTINCT FROM', 'IS NOT DISTINCT FROM'])} {self.part(columns, depth)}"
            term += self.rng.choice(["", "", "", " IS NULL"])
        if self.rng.random() < 0.3:
            term = f"NOT {term}"
        if self.rng.random() < 0.6:
            term += f" {self.rng.choice(['AND', 'OR'])} {self.chain(columns, depth)}"
        return term

    def sql(self) -> str:
        sides = [
            f"({select('*, k < 3 AS p, v < 4 AS q', f'x.t{self.rng.randrange(len(SIZES))}')}) {alias}" for alias in "ab"
        ]
        columns = [f"{alias}.{name}" for alias in "ab" for name in COLUMNS]
        source = f" {self.rng.choice(['JOIN', 'LEFT JOIN'])} ".join(sides)
        found = f"a.id AS x, b.id AS y, {self.chain(columns)} AS z"
        return select(found, source, "ON a.id = b.id AND", self.chain(columns), "WHERE", self.chain(columns))


def is_sorted(sql: str) -> bool:
    """Whether the whole query has an `ORDER BY`, and not only a part in parentheses."""
    return " ORDER BY " in sql.rpartition(")")[2]


def in_order(rows: list[tuple[int | None, ...]]) -> list[tuple[int | None, ...]]:
    return sorted(rows, key=lambda row: [(value is None, value or 0) for value in row])


@pytest.mark.parametrize("filters", ["true", "false"])
def test_joins_give_the_rows_that_duckdb_gives(tmp_path: Path, filters: str):
    duck = duckdb.connect()
    duck.execute("CREATE SCHEMA x")
    warehouse = str(tmp_path / "warehouse")
    lake = timelake.Lake(warehouse)
    for i, data in enumerate(tables()):
        duck.register("data", data)
        duck.execute(f"CREATE TABLE x.t{i} AS FROM data")
        table = lake.create_table(f"x.t{i}", data.schema)
        for start in range(0, len(data), 5):  # several files, so that several threads read them
            table.append(data.slice(start, 5))
    settings = {
        "datafusion.execution.target_partitions": "4",
        "datafusion.optimizer.enable_join_dynamic_filter_pushdown": filters,
    }
    lake = timelake.Lake(warehouse, settings=settings)
    wrong = []
    queries: list[Query] = [Query(seed) for seed in (*range(QUERIES), *FOUND_WRONG)]
    queries += [Grouped(seed) for seed in range(GROUPED)] + [Conditions(seed) for seed in range(CONDITIONS)]
    for query in queries:
        sql = query.sql()
        expected = duck.execute(sql.replace("LEFT SEMI", "SEMI").replace("LEFT ANTI", "ANTI")).fetchall()
        rows = [tuple(row.values()) for row in pa.table(lake.sql(sql)).to_pylist()]
        # A query is sorted by all of its columns, or by none.
        if not is_sorted(sql):
            rows, expected = in_order(rows), in_order(expected)
        if rows != expected:
            wrong.append(f"{len(rows)} rows, not {len(expected)}: {sql}")
    assert not wrong, "\n".join(wrong)


def test_conditions_mean_what_they_mean_with_brackets(tmp_path: Path):
    """Conditions whose answer is another one with other brackets (#810). DuckDB has no `IS NULL IN` without them."""
    lake = timelake.Lake(str(tmp_path))
    for sql, brackets in (
        ("true IS DISTINCT FROM true OR true", "(true IS DISTINCT FROM true) OR true"),
        ("false IS NOT DISTINCT FROM true AND false", "(false IS NOT DISTINCT FROM true) AND false"),
        ("1 IS DISTINCT FROM 2 OR 3 IS DISTINCT FROM 3", "(1 IS DISTINCT FROM 2) OR (3 IS DISTINCT FROM 3)"),
        ("false IS DISTINCT FROM NULL IS NULL IN (false)", "((false IS DISTINCT FROM NULL) IS NULL) IN (false)"),
        (
            "true IS DISTINCT FROM NULL IS DISTINCT FROM false IS NULL IN (true) OR true",
            "((((true IS DISTINCT FROM NULL) IS DISTINCT FROM false) IS NULL) IN (true)) OR true",
        ),
    ):
        (expected,) = duckdb.execute(f"SELECT {brackets}").fetchall()
        assert tuple(pa.table(lake.sql(f"SELECT {sql} AS x")).to_pylist()[0].values()) == expected, sql
    # Not supported, so an error and no other answer.
    with pytest.raises(Exception, match="Collate"):
        lake.sql("SELECT 'a' IS DISTINCT FROM 'b' COLLATE \"C\" OR true")
