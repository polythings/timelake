"""Random queries with joins give the rows that DuckDB gives.

Small tables whose columns have the same names, with NULLs, in joins of all kinds, derived tables, common table
expressions, and subqueries. `joins.rs` in the engine compares plain joins with nested loops.
"""

from __future__ import annotations

import random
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
    for seed in (*range(QUERIES), *FOUND_WRONG):
        sql = Query(seed).sql()
        expected = in_order(duck.execute(sql.replace("LEFT SEMI", "SEMI").replace("LEFT ANTI", "ANTI")).fetchall())
        rows = in_order([tuple(row.values()) for row in pa.table(lake.sql(sql)).to_pylist()])
        if rows != expected:
            wrong.append(f"{seed}: {len(rows)} rows, not {len(expected)}: {sql}")
    assert not wrong, "\n".join(wrong)
