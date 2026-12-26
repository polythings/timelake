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


def test_a_created_table_rounds_what_timelake_writes(
    duck: duckdb.DuckDBPyConnection, catalog: str, warehouse: Warehouse
) -> None:
    """The setting is for Timelake's writers. DuckDB rounds the double times 100, which is 100.49999999999999."""
    attach(duck, catalog)
    settings = "'timelake.time-column' = 'time', 'timelake.round-decimals' = 'true'"
    duck.execute(f"CREATE TABLE lake.iot.prices (time TIMESTAMPTZ, price DECIMAL(10,2)) WITH ({settings})")
    duck.execute("INSERT INTO lake.iot.prices VALUES (TIMESTAMPTZ '2026-01-01 00:00:00+00', 1.005::DOUBLE)")
    warehouse.append("iot.prices", "time,price\n2026-01-01T00:01:00Z,1.005\n")
    query = "SELECT price FROM iot.prices ORDER BY time"
    assert warehouse.rows(query) == [("1.00",), ("1.01",)]
    assert text(duck.execute(query.replace("iot.", "lake.iot.")).fetchall()) == [("1.00",), ("1.01",)]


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
