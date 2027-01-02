"""DuckDB on a Timelake warehouse, through the catalog.

DuckDB's extensions for it aren't part of its package. `INSTALL httpfs; INSTALL avro; INSTALL iceberg` downloads them
once; the tests only load what is installed, so they run offline, and are skipped without it.
"""

from __future__ import annotations

import os
from typing import TYPE_CHECKING

import duckdb
import pytest
from conftest import TOKEN
from pyiceberg.catalog.rest import RestCatalog

if TYPE_CHECKING:
    from collections.abc import Iterator

    from conftest import Warehouse

COUNTS = "SELECT device, count(*) AS n, sum(value) AS total FROM iot.readings GROUP BY device ORDER BY device"
# For a connection that does nothing but add rows.
REBASE = ", EXTRA_HTTP_HEADERS MAP {'Timelake-Rebase-Appends': 'true'}"


@pytest.fixture
def duck() -> Iterator[duckdb.DuckDBPyConnection]:
    """DuckDB with its extensions loaded; skips the test without them, except in CI, which installs them."""
    with duckdb.connect(config={"autoinstall_known_extensions": "false"}) as connection:
        try:
            connection.execute("LOAD httpfs; LOAD avro; LOAD iceberg")
        except duckdb.Error as error:
            message = f"DuckDB's extensions aren't installed: {error}"
            if os.environ.get("CI"):
                pytest.fail(message)
            pytest.skip(message)
        connection.execute("SET TimeZone = 'UTC'")
        yield connection


def attach(duck: duckdb.DuckDBPyConnection, catalog: str, options: str = "") -> None:
    """Attaches the warehouse as `lake`."""
    duck.execute(f"ATTACH '' AS lake (TYPE iceberg, URI '{catalog}', AUTHORIZATION_TYPE 'none'{options})")


def text(rows: list[tuple[object, ...]]) -> list[tuple[str, ...]]:
    return [tuple(str(value) for value in row) for row in rows]


def test_reads_what_timelake_reads(duck: duckdb.DuckDBPyConnection, catalog: str, warehouse: Warehouse) -> None:
    attach(duck, catalog)
    assert duck.execute("SELECT table_schema, table_name FROM information_schema.tables").fetchall() == [
        ("iot", "readings")
    ]
    query = COUNTS.replace("iot.", "lake.iot.")
    assert text(duck.execute(query).fetchall()) == warehouse.rows(COUNTS)
    warehouse.append("iot.readings", "time,device,value\n2026-01-01T00:00:00Z,4,1.0\n")
    assert text(duck.execute(query).fetchall()) == warehouse.rows(COUNTS)


def test_asks_for_a_table_again_only_if_it_changed(
    duck: duckdb.DuckDBPyConnection, catalog: str, warehouse: Warehouse
) -> None:
    attach(duck, catalog)
    query = COUNTS.replace("iot.", "lake.iot.")
    before = warehouse.rows(COUNTS)
    assert text(duck.execute(query).fetchall()) == before
    duck.execute("CALL enable_logging('HTTP')")
    assert text(duck.execute(query).fetchall()) == before
    warehouse.append("iot.readings", "time,device,value\n2026-01-01T00:00:00Z,4,1.0\n")
    after = warehouse.rows(COUNTS)
    assert after != before
    assert text(duck.execute(query).fetchall()) == after
    duck.execute("CALL disable_logging()")
    loads = duck.execute(
        "SELECT response.status::VARCHAR FROM duckdb_logs_parsed('HTTP')"
        " WHERE request.type = 'GET' AND request.url LIKE '%/tables/readings' ORDER BY timestamp"
    ).fetchall()
    assert [status for (status,) in loads] == ["NotModified_304", "OK_200"]


def test_sends_the_token(duck: duckdb.DuckDBPyConnection, guarded: str) -> None:
    duck.execute(f"CREATE SECRET catalog (TYPE iceberg, TOKEN '{TOKEN}')")
    duck.execute(f"ATTACH '' AS lake (TYPE iceberg, URI '{guarded}', SECRET catalog)")
    assert duck.execute("SELECT count(*) FROM lake.iot.readings").fetchone() == (4,)


def test_inserts(duck: duckdb.DuckDBPyConnection, catalog: str, warehouse: Warehouse) -> None:
    attach(duck, catalog)
    duck.execute("INSERT INTO lake.iot.readings VALUES (TIMESTAMPTZ '2026-01-01 00:02:00+00', 1, 4.0)")
    assert warehouse.rows(COUNTS) == [("1", "3", "8.0"), ("2", "2", "21.0")]
    # A later version of a row wins, whoever wrote it.
    duck.execute("INSERT INTO lake.iot.readings VALUES (TIMESTAMPTZ '2026-01-01 00:02:00+00', 1, 5.0)")
    assert warehouse.rows(COUNTS) == [("1", "3", "9.0"), ("2", "2", "21.0")]
    warehouse.timelake("maintain", "iot.readings")
    assert text(duck.execute(COUNTS.replace("iot.", "lake.iot.")).fetchall()) == warehouse.rows(COUNTS)


@pytest.mark.parametrize("asks", [False, True])
def test_inserts_after_another_commit(
    duck: duckdb.DuckDBPyConnection, rebasing: str, warehouse: Warehouse, asks: bool
) -> None:
    """It makes its snapshot of the version that it saw first. After a 409 it makes another one, unless it has asked the
    catalog to put it on top.
    """
    attach(duck, rebasing, REBASE if asks else "")
    duck.execute("CALL enable_logging('HTTP')")
    duck.execute("BEGIN")
    assert duck.execute("SELECT count(*) FROM lake.iot.readings").fetchone() == (4,)
    warehouse.append("iot.readings", "time,device,value\n2026-01-01T00:00:00Z,4,1.0\n")
    duck.execute("INSERT INTO lake.iot.readings VALUES (TIMESTAMPTZ '2026-01-01 00:00:00+00', 5, 4.0)")
    duck.execute("COMMIT")
    assert warehouse.rows("SELECT device FROM iot.readings WHERE device > 2 ORDER BY device") == [("4",), ("5",)]
    assert duck.execute("SELECT count(*) FROM lake.iot.readings").fetchone() == (6,)
    duck.execute("CALL disable_logging()")
    commits = "SELECT response.status::VARCHAR FROM duckdb_logs_parsed('HTTP') WHERE request.type = 'POST'"
    told = [status for (status,) in duck.execute(commits).fetchall()]
    assert told[:1] == (["NoContent_204"] if asks else ["Conflict_409"])


MERGE = """MERGE INTO lake.{table} AS old USING (VALUES ({at}, 5, 4.0)) AS new (time, device, value)
ON old.device = new.device WHEN NOT MATCHED THEN INSERT VALUES (new.time, new.device, new.value)"""


def test_doesnt_merge_again_itself(duck: duckdb.DuckDBPyConnection, rebasing: str, warehouse: Warehouse) -> None:
    """A `MERGE` that finds its row missing only inserts it, and commits the same as an `INSERT`. If somebody else
    inserts it first, that has to be an error, whatever the setting: of both, DuckDB says what columns it saw.
    """
    attach(duck, rebasing)
    merge = MERGE.format(table="iot.readings", at="TIMESTAMPTZ '2026-01-01 00:07:00+00'")
    duck.execute("BEGIN")
    duck.execute(merge)
    warehouse.append("iot.readings", "time,device,value\n2026-01-01T00:00:00Z,5,1.0\n")
    with pytest.raises(duckdb.TransactionException, match="Conflict_409"):
        duck.execute("COMMIT")
    assert warehouse.rows("SELECT value FROM iot.readings WHERE device = 5") == [("1.0",)]
    duck.execute(merge)
    assert warehouse.rows("SELECT value FROM iot.readings WHERE device = 5") == [("1.0",)]


def test_a_merge_is_put_on_top_if_it_asks(duck: duckdb.DuckDBPyConnection, catalog: str, warehouse: Warehouse) -> None:
    """Nobody looks whether the row is there by now. So a connection that merges doesn't have the header."""
    attach(duck, catalog, REBASE)
    duck.execute("BEGIN")
    duck.execute(MERGE.format(table="iot.readings", at="TIMESTAMPTZ '2026-01-01 00:07:00+00'"))
    warehouse.append("iot.readings", "time,device,value\n2026-01-01T00:00:00Z,5,1.0\n")
    duck.execute("COMMIT")
    assert warehouse.rows("SELECT value FROM iot.readings WHERE device = 5 ORDER BY time") == [("1.0",), ("4.0",)]


@pytest.mark.parametrize(("setting", "expected"), [("catalog", ["1.0"]), ("rebasing_all", ["1.0", "4.0"])])
def test_merges_into_an_empty_table(
    duck: duckdb.DuckDBPyConnection,
    warehouse: Warehouse,
    request: pytest.FixtureRequest,
    setting: str,
    expected: list[str],
) -> None:
    """Of an empty table it doesn't say what columns it saw. With `--rebase-appends all` the row is there twice."""
    layout = ["--time-column", "time", "--series-key", "device", "--no-ingest-time"]
    warehouse.timelake("create", "iot.empty", "--schema", "time:timestamptz,device:long,value:double", *layout)
    attach(duck, request.getfixturevalue(setting))
    duck.execute("BEGIN")
    duck.execute(MERGE.format(table="iot.empty", at="TIMESTAMPTZ '2026-01-01 00:07:00+00'"))
    warehouse.append("iot.empty", "time,device,value\n2026-01-01T00:00:00Z,5,1.0\n")
    if setting == "catalog":
        with pytest.raises(duckdb.TransactionException, match="Conflict_409"):
            duck.execute("COMMIT")
    else:
        duck.execute("COMMIT")
    assert [value for (value,) in warehouse.rows("SELECT value FROM iot.empty ORDER BY time")] == expected


@pytest.mark.parametrize("options", ["", ", STAGE_CREATE_TABLES false"], ids=["staged", "at once"])
def test_creates_tables(duck: duckdb.DuckDBPyConnection, catalog: str, warehouse: Warehouse, options: str) -> None:
    attach(duck, catalog, options)
    duck.execute("CREATE SCHEMA lake.lab")
    settings = "'timelake.time-column' = 'time', 'timelake.series-key' = 'device'"
    duck.execute(f"CREATE TABLE lake.lab.samples (time TIMESTAMPTZ, device BIGINT, value DOUBLE) WITH ({settings})")
    duck.execute("INSERT INTO lake.lab.samples VALUES (TIMESTAMPTZ '2026-01-01 00:00:00+00', 1, 1.0)")
    warehouse.append("lab.samples", "time,device,value\n2026-01-01T00:00:00Z,1,2.0\n")
    assert warehouse.rows("SELECT value FROM lab.samples") == [("2.0",)]
    warehouse.timelake("maintain", "lab.samples")
    assert duck.execute("SELECT value FROM lake.lab.samples").fetchall() == [(2.0,)]

    duck.execute("CREATE TABLE lake.lab.copied AS SELECT * FROM lake.iot.readings")
    assert warehouse.rows(COUNTS.replace("iot.readings", "lab.copied")) == warehouse.rows(COUNTS)
    # A Timelake table with its first rows, in one statement. DuckDB 2.0 stops with an internal error if the catalog
    # partitions the table and the statement doesn't say so.
    create = "CREATE TABLE lake.lab.keyed PARTITIONED BY (day(time)) WITH (SETTINGS) AS SELECT * FROM lake.iot.readings"
    duck.execute(create.replace("SETTINGS", settings))
    warehouse.append("lab.keyed", "time,device,value\n2026-01-01T00:00:00Z,1,100.0\n")
    warehouse.append("iot.readings", "time,device,value\n2026-01-01T00:00:00Z,1,100.0\n")
    assert warehouse.rows(COUNTS.replace("iot.readings", "lab.keyed")) == warehouse.rows(COUNTS)
    duck.execute("DROP TABLE lake.lab.keyed")
    duck.execute("DROP TABLE lake.lab.copied")
    duck.execute("DROP TABLE lake.lab.samples")
    duck.execute("DROP SCHEMA lake.lab")


def test_a_create_that_is_rolled_back(duck: duckdb.DuckDBPyConnection, catalog: str, warehouse: Warehouse) -> None:
    attach(duck, catalog)
    for end in ("ROLLBACK", "COMMIT"):
        duck.execute("BEGIN")
        duck.execute("CREATE TABLE lake.iot.copied AS SELECT * FROM lake.iot.readings")
        duck.execute("INSERT INTO lake.iot.copied SELECT * FROM lake.iot.readings")
        assert "copied" not in warehouse.timelake("ls")
        duck.execute(end)
    assert warehouse.rows("SELECT count(*) FROM iot.copied") == [("8",)]


def test_row_level_deletes_are_refused(duck: duckdb.DuckDBPyConnection, catalog: str, warehouse: Warehouse) -> None:
    attach(duck, catalog)
    before = warehouse.rows(COUNTS)
    with pytest.raises(duckdb.Error, match="marks rows as deleted"):
        duck.execute("DELETE FROM lake.iot.readings WHERE value = 1.5")
    assert warehouse.rows(COUNTS) == before


def test_the_next_table_reads_none_of_the_files_that_a_drop_keeps(
    duck: duckdb.DuckDBPyConnection, catalog: str, warehouse: Warehouse
) -> None:
    attach(duck, catalog)
    before = warehouse.files()
    duck.execute("DROP TABLE lake.iot.readings")
    kept = warehouse.files()
    assert before < kept
    with pytest.raises(duckdb.Error, match="does not exist"):
        duck.execute("SELECT * FROM lake.iot.readings")

    warehouse.create_readings()
    warehouse.append("iot.readings", "time,device,value\n2026-01-01T00:00:00Z,7,7.5\n")
    warehouse.append("iot.readings", "time,device,value\n2026-01-01T00:01:00Z,7,8.5\n")
    warehouse.timelake("maintain", "iot.readings")
    expected = [("7", "2", "16.0")]
    assert warehouse.rows(COUNTS) == expected
    folder = f"iceberg_scan('{warehouse.path / 'iot' / 'readings'}')"
    for table in ("lake.iot.readings", folder):
        assert text(duck.execute(COUNTS.replace("iot.readings", table)).fetchall()) == expected, table
    assert RestCatalog("timelake", uri=catalog).load_table("iot.readings").scan().to_arrow()["value"].to_pylist() == [
        7.5,
        8.5,
    ]
    assert kept < warehouse.files()

    # With this option DuckDB asks for the files to be deleted: all that are there.
    options = f"TYPE iceberg, ENDPOINT '{catalog}', AUTHORIZATION_TYPE 'none', PURGE_REQUESTED true"
    duck.execute(f"ATTACH '' AS purging ({options})")
    duck.execute("DROP TABLE purging.iot.readings")
    assert len(warehouse.files()) == 1
