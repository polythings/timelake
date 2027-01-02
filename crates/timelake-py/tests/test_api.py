"""The Python API end to end on a local warehouse."""

import datetime as dt
import json
import sys
import warnings
from pathlib import Path
from types import MappingProxyType
from typing import Any, Literal
from urllib.parse import quote, urlparse

import duckdb
import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from conftest import SCHEMA, START, readings

import timelake


def test_lake_location_is_a_url(lake: timelake.Lake) -> None:
    assert lake.location.startswith("file://")


@pytest.mark.parametrize("name", ["my lake", "a%20b", "100% #1?", "{ü}"])
def test_a_lake_is_in_the_folder_that_was_named(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    monkeypatch.chdir(tmp_path)
    folder = tmp_path.resolve() / name
    for location in [name, str(folder), f"file://{quote(str(folder))}"]:
        lake = timelake.Lake(location)
        assert lake.location == f"file://{folder}"
        table = lake.create_table("iot.readings", SCHEMA, time_column="time", series_key=["device"])
        table.append(readings())
        assert lake.sql("SELECT count(*) AS n FROM iot.readings").to_pylist() == [{"n": 300}]
        assert (folder / f"iot/readings/metadata/v{table.version}.metadata.json").exists()
        lake.drop_table("iot.readings")
    assert [entry.name for entry in tmp_path.iterdir()] == [name]


def test_a_lake_in_the_folder_of_an_older_version_is_found(tmp_path: Path) -> None:
    timelake.Lake(str(tmp_path / "my%20lake")).create_table("iot.readings", SCHEMA)
    with pytest.warns(UserWarning, match="the tables are in .*/my%20lake, not in .*/my lake"):
        lake = timelake.Lake(str(tmp_path / "my lake"))
    assert lake.tables() == ["iot.readings"]


def test_lake_repr_shows_location(lake: timelake.Lake) -> None:
    assert repr(lake) == f"Lake({lake.location!r})"


def test_new_table_is_at_version_one(table: timelake.Table) -> None:
    assert table.version == 1


def test_table_name_is_qualified(table: timelake.Table) -> None:
    assert table.name == "iot.readings"


def test_unqualified_table_goes_to_default_namespace(lake: timelake.Lake) -> None:
    assert lake.create_table("devices", SCHEMA).name == "default.devices"


def test_table_schema_round_trips(table: timelake.Table) -> None:
    assert table.schema.names == [*SCHEMA.names, "_ingest_ts"], "a time-series table records insertion times"


def test_ingest_time_can_be_left_out(lake: timelake.Lake) -> None:
    table = lake.create_table("iot.plain", SCHEMA, time_column="time", ingest_time=False)
    assert table.schema.names == SCHEMA.names
    assert table.info()["ingest_time_column"] is None


def test_table_location_is_under_the_lake(lake: timelake.Lake, table: timelake.Table) -> None:
    assert table.location.startswith(lake.location)


def test_table_repr_shows_name_and_version(table: timelake.Table) -> None:
    assert repr(table) == "Table(iot.readings, v1)"


def test_create_table_accepts_an_object_with_a_schema(lake: timelake.Lake) -> None:
    copy = lake.create_table("iot.copy", readings(), time_column="time", ingest_time=False)
    assert copy.schema.names == SCHEMA.names


@pytest.mark.usefixtures("table")
def test_tables_lists_qualified_names(lake: timelake.Lake) -> None:
    lake.create_table("other.devices", SCHEMA)
    assert sorted(lake.tables()) == ["iot.readings", "other.devices"]


def test_drop_table_removes_it(lake: timelake.Lake, table: timelake.Table) -> None:
    lake.drop_table(table.name)
    assert lake.tables() == []


def test_drop_table_can_keep_the_files(lake: timelake.Lake, table: timelake.Table, tmp_path: Path) -> None:
    table.append(readings())
    folder = tmp_path / "warehouse" / "iot" / "readings"
    files = {file: file.read_bytes() for file in folder.rglob("*.parquet")}
    lake.drop_table(table.name, keep_files=True)
    assert lake.tables() == []
    lake.drop_table(table.name, keep_files=True)  # there is none any more
    new = lake.create_table(table.name, SCHEMA, time_column="time", series_key=["device"])
    assert lake.sql("SELECT count(*) AS n FROM iot.readings").to_pylist() == [{"n": 0}]
    assert files
    assert {file: file.read_bytes() for file in files} == files
    lake.drop_table(new.name)
    assert not list(folder.rglob("*.parquet"))


def test_files_of_another_program_are_not_dropped(lake: timelake.Lake, tmp_path: Path) -> None:
    file = tmp_path / "warehouse" / "iot" / "exports" / "readings.parquet"
    file.parent.mkdir(parents=True)
    pq.write_table(readings(), file)
    with pytest.raises(ValueError, match=r"files of another program, which stay, such as .*readings\.parquet"):
        lake.drop_table("iot.exports")
    with pytest.raises(ValueError, match="another program's files are where the table would be"):
        lake.create_table("iot.exports", SCHEMA)
    assert pq.read_table(file) == readings()


def test_table_opens_latest_version(lake: timelake.Lake, table: timelake.Table) -> None:
    table.append(readings())
    assert lake.table("iot.readings").version == table.version


def test_append_reports_rows(table: timelake.Table) -> None:
    assert table.append(readings())["rows"] == 300


def test_append_reports_new_version(table: timelake.Table) -> None:
    assert table.append(readings())["version"] == table.version


def test_append_advances_the_handle(table: timelake.Table) -> None:
    before = table.version
    table.append(readings())
    assert table.version == before + 1


def test_append_result_has_documented_keys(table: timelake.Table) -> None:
    result = table.append(readings(), maintain=False)
    assert set(result) == {"rows", "files", "bytes", "version", "commit_ms", "attempts", "duplicate", "index_deleted"}


def test_append_with_new_batch_id_is_not_duplicate(table: timelake.Table) -> None:
    assert table.append(readings(), batch_id="b1")["duplicate"] is False


def test_append_with_repeated_batch_id_is_duplicate(table: timelake.Table) -> None:
    table.append(readings(), batch_id="b1")
    assert table.append(readings(), batch_id="b1")["duplicate"] is True


def test_duplicate_append_writes_nothing(lake: timelake.Lake, table: timelake.Table) -> None:
    table.append(readings(), batch_id="b1")
    table.append(readings(), batch_id="b1")
    assert lake.sql("SELECT count(*) AS n FROM iot.readings").to_pylist() == [{"n": 300}]


def test_append_of_several_batches(lake: timelake.Lake, table: timelake.Table) -> None:
    assert table.append(readings(), batch_ids=["b1", "b2"])["duplicate"] is False
    for known in (["b2"], ["b2", "b1"]):
        assert table.append(readings(), batch_ids=known)["duplicate"] is True
    version = table.version
    with pytest.raises(timelake.BatchesKnownError, match="b2") as error:
        table.append(readings(), batch_ids=["b2", "b3"])
    assert error.value.known == ["b2"]
    assert table.version == version
    assert lake.sql("SELECT count(*) AS n FROM iot.readings").to_pylist() == [{"n": 300}]
    assert table.append(readings(), batch_id="b3")["duplicate"] is False


def test_a_batch_is_known_by_its_number(lake: timelake.Lake) -> None:
    settings = {"max-snapshots": "1", "min-snapshots": "1", "batch-id-retention": "off"}
    properties = {f"timelake.{name}": value for name, value in settings.items()}
    table = lake.create_table("iot.readings", SCHEMA, time_column="time", properties=properties)
    assert table.batch_number("line 1") is None
    for number in (1, 3):
        table.append(readings(), batch_id=f"b{number}", batch_number=("line 1", number), maintain=False)
    table.append(readings(), maintain=False)
    assert table.maintain()["snapshots_expired"] > 0
    assert table.append(readings(), batch_id="b1")["duplicate"] is False, "the id alone is forgotten"
    table = timelake.Lake(lake.location).table("iot.readings")
    for number, duplicate in ((1, True), (2, True), (3, True), (4, False)):
        result = table.append(readings(), batch_id="again", batch_number=("line 1", number))
        assert result["duplicate"] is duplicate
        assert table.batch_number("line 1") == max(number, 3)
    with pytest.raises(ValueError, match="batch_id"):
        table.append(readings(), batch_number=("line 1", 5))


def test_a_batch_is_known_after_its_snapshot_expired(lake: timelake.Lake) -> None:
    settings = {"timelake.max-snapshots": "1", "timelake.min-snapshots": "1"}
    table = lake.create_table("iot.readings", SCHEMA, time_column="time", properties=settings)
    table.append(readings(), batch_ids=["b1", "b2"], maintain=False)
    table.append(readings(), batch_id="b3", maintain=False)
    assert table.maintain()["snapshots_expired"] > 0
    for ids in (["b1"], ["b2", "b3"]):
        assert timelake.Lake(lake.location).table("iot.readings").append(readings(), batch_ids=ids)["duplicate"] is True


def test_append_accepts_polars(lake: timelake.Lake, table: timelake.Table) -> None:
    table.append(pl.from_arrow(readings()))
    assert lake.sql("SELECT count(*) AS n FROM iot.readings").to_pylist() == [{"n": 300}]


def test_append_accepts_record_batch(table: timelake.Table) -> None:
    assert table.append(readings().to_batches()[0])["rows"] == 300


def test_append_accepts_record_batch_reader(table: timelake.Table) -> None:
    data = readings()
    reader = pa.RecordBatchReader.from_batches(data.schema, data.to_batches())
    assert table.append(reader)["rows"] == 300


def test_append_casts_to_table_types(lake: timelake.Lake, table: timelake.Table) -> None:
    data = readings(minutes=1, devices=1).set_column(1, "device", pa.array([7], pa.int64()))
    table.append(data)
    assert lake.sql("SELECT device FROM iot.readings").column("device").type == pa.int32()


def test_append_rejects_values_that_dont_fit(table: timelake.Table) -> None:
    too_big = readings(minutes=1, devices=1).set_column(1, "device", pa.array([2**40], pa.int64()))
    with pytest.raises(ValueError, match="device"):
        table.append(too_big)
    fraction = readings(minutes=1, devices=1).set_column(1, "device", pa.array([1.5], pa.float64()))
    with pytest.raises(ValueError, match="not exactly"):
        table.append(fraction)
    text = readings(minutes=1, devices=1).set_column(1, "device", pa.array(["1.5"]))
    with pytest.raises(ValueError, match=r'"1\.5" can\'t be stored as Int32'):
        table.append(text)
    assert table.version == 1


def test_append_fills_missing_nullable_column(lake: timelake.Lake, table: timelake.Table) -> None:
    table.append(readings(minutes=1, devices=1).drop_columns("value"))
    assert lake.sql("SELECT value FROM iot.readings").to_pylist() == [{"value": None}]


def test_refresh_sees_other_writers(lake: timelake.Lake, table: timelake.Table) -> None:
    other = lake.table("iot.readings")
    other.append(readings())
    table.refresh()
    assert table.version == other.version


@pytest.mark.parametrize("appends", [0, 3, 8])
def test_refresh_follows_a_recreated_table(lake: timelake.Lake, table: timelake.Table, appends: int) -> None:
    """A handle doesn't write into a table created in the place of its own until it is refreshed.

    The new table has fewer versions than the handle's, as many, or more.
    """
    for minute in range(3):
        table.append(readings(START + dt.timedelta(minutes=minute), minutes=1, devices=1))
    other = timelake.Lake(lake.location)
    other.drop_table(table.name)
    new = other.create_table(table.name, SCHEMA, time_column="time", series_key=["device"])
    for minute in range(appends):
        new.append(readings(START + dt.timedelta(hours=1, minutes=minute), minutes=1, devices=1))

    with pytest.raises(timelake.ConflictError, match="dropped and created again"):
        table.append(readings(minutes=1, devices=1))
    table.refresh()
    assert table.version == new.version
    table.append(readings(START + dt.timedelta(hours=2), minutes=1, devices=1))
    new.refresh()
    assert new.version == table.version
    assert lake.sql("SELECT count(*) AS n FROM iot.readings").to_pylist() == [{"n": appends + 1}]


def test_a_handle_goes_on_from_the_newest_version_after_an_unknown_outcome(tmp_path: Path) -> None:
    """A handle at version 1 commits version 2 once more, whose metadata file expiry has deleted.

    Nothing in the table tells whether that commit is in it, but the next one has to work.
    """
    lake = timelake.Lake(str(tmp_path))
    settings = {
        "timelake.max-snapshots": "3",
        "timelake.min-snapshots": "1",
        "write.metadata.previous-versions-max": "4",
    }
    table = lake.create_table("iot.readings", SCHEMA, time_column="time", properties=settings)
    other = timelake.Lake(lake.location).table(table.name)
    first = tmp_path / "iot/readings/metadata/v1.metadata.json"
    metadata = first.read_bytes()
    for minute in range(12):
        other.append(readings(START + dt.timedelta(minutes=minute), minutes=1, devices=1))
    other.maintain()
    assert not first.exists()
    first.write_bytes(metadata)  # as if the delete hadn't arrived yet
    batch = readings(START + dt.timedelta(hours=1), minutes=1, devices=1)
    with pytest.raises(RuntimeError, match="commit outcome unknown"):
        table.append(batch, batch_id="one")
    assert table.version == other.version
    assert table.append(batch, batch_id="one")["version"] > other.version
    assert lake.sql("SELECT count(*) AS n FROM iot.readings").to_pylist() == [{"n": 13}]


def test_sql_resolves_unqualified_names_in_namespace(lake: timelake.Lake, table: timelake.Table) -> None:
    table.append(readings())
    assert lake.sql("SELECT count(*) AS n FROM readings", namespace="iot").to_pylist() == [{"n": 300}]


def test_sql_time_bucket(lake: timelake.Lake, table: timelake.Table) -> None:
    table.append(readings(minutes=120))
    hourly = lake.sql("SELECT time_bucket(INTERVAL '1 hour', time) AS h FROM iot.readings GROUP BY 1")
    assert hourly.num_rows == 2


def test_sql_returns_a_pyarrow_table(lake: timelake.Lake) -> None:
    assert isinstance(lake.sql("SELECT 1 AS one"), pa.Table)


def test_latest_has_one_row_per_series(lake: timelake.Lake, table: timelake.Table) -> None:
    table.append(readings())
    assert lake.latest("iot.readings").num_rows == 5


def test_latest_has_the_newest_values(lake: timelake.Lake, table: timelake.Table) -> None:
    table.append(readings())
    table.append(readings(START - dt.timedelta(days=1), minutes=10, value=-1.0))  # late data
    assert set(lake.latest("iot.readings").column("value").to_pylist()) == {60.0}


def test_maintain_compacts_partitions(table: timelake.Table) -> None:
    table.append(readings(), maintain=False)
    table.append(readings(START + dt.timedelta(hours=1)), maintain=False)
    assert table.maintain(expire=False)["partitions_compacted"] == 1


def test_maintain_starts_from_the_newest_version(lake: timelake.Lake, table: timelake.Table) -> None:
    """A handle that others have left behind maintains the table as it is now, and moves there."""
    table.append(readings(), maintain=False)
    table.append(readings(START + dt.timedelta(hours=1)), maintain=False)
    other = timelake.Lake(lake.location).table("iot.readings")
    assert other.maintain()["files_rewritten"] == 2
    other.append(readings(START + dt.timedelta(hours=2)), maintain=False)
    assert table.maintain()["files_rewritten"] == 2
    assert table.version > other.version


@pytest.mark.parametrize("limit", [{"max_refresh_values": 1}, {"max_refresh_time": "0s"}])
def test_a_refresh_goes_on_with_the_next_run(lake: timelake.Lake, table: timelake.Table, limit: dict[str, Any]) -> None:
    table.append(readings(START + dt.timedelta(days=9)), maintain=False)
    lake.sql(
        "CREATE MATERIALIZED ROLLUP iot.daily AS SELECT device, time_bucket(INTERVAL '1 day', time) AS day, "
        "max(value) AS peak FROM iot.readings GROUP BY device, day"
    )
    for day in range(4):
        table.append(readings(START + dt.timedelta(days=day)), maintain=False)
    in_steps = timelake.Lake(lake.location, storage_options={"timelake_refresh_rows": "1"})
    first = in_steps.table("iot.readings").maintain(compact=False, **limit)
    assert first["more_to_refresh"] is True
    assert first["rollup_rows"] > 0
    assert table.maintain()["more_to_refresh"] is False
    assert lake.sql("SELECT count(*) AS n FROM iot.daily").to_pylist() == [{"n": 25}]
    with pytest.raises(ValueError, match="soon"):
        table.maintain(max_refresh_time="soon")


def test_maintain_report_has_documented_keys(table: timelake.Table) -> None:
    assert set(table.maintain()) == set(timelake.MaintainReport.__annotations__)
    assert "more_to_compact" in timelake.MaintainReport.__annotations__


def test_a_deleted_index_is_reported_and_built(lake: timelake.Lake, table: timelake.Table, tmp_path: Path) -> None:
    """Iceberg's metadata doesn't name the last-value index and the head, so programs that clean up delete them."""
    assert table.append(readings())["index_deleted"] is False
    assert table.info()["warnings"] == []
    # The head comes after the append has returned, and would be there again otherwise.
    timelake.flush()
    metadata = tmp_path / "warehouse" / "iot" / "readings" / "metadata"
    for file in [*metadata.glob("lvi-*"), metadata / "timelake-head"]:
        file.unlink()

    table = timelake.Lake(lake.location).table("iot.readings")
    assert table.append(readings(START + dt.timedelta(hours=1)))["index_deleted"] is True
    assert len(table.info()["warnings"]) == 1
    assert table.maintain(index=False)["index_built"] is False
    report = table.maintain()
    assert report["index_built"] is True
    assert report["index_bytes_read"] > 0
    assert table.info()["warnings"] == []
    assert table.maintain()["index_built"] is False


def as_written_by_timelake_0_2(lake: timelake.Lake, table: timelake.Table) -> timelake.Table:
    """Commits the table's metadata again without ``timelake.format-version``, as Timelake 0.2 wrote it.

    Timelake never removes the property itself, so the test edits the metadata files directly.
    """
    metadata = Path(urlparse(table.location).path) / "metadata"
    current = metadata / f"v{table.version}.metadata.json"
    doc = json.loads(current.read_text())
    del doc["properties"]["timelake.format-version"]
    doc.setdefault("metadata-log", []).append(
        {"metadata-file": current.as_uri(), "timestamp-ms": doc["last-updated-ms"]}
    )
    (metadata / f"v{table.version + 1}.metadata.json").write_text(json.dumps(doc))
    (metadata / "version-hint.text").write_text(str(table.version + 1))
    return lake.table(table.name)


def test_upgrade_and_rollback(lake: timelake.Lake) -> None:
    # A table in the format Timelake 0.2 wrote, with two small files.
    table = lake.create_table("iot.old", SCHEMA, time_column="time", series_key=["device"])
    table = as_written_by_timelake_0_2(lake, table)
    table.append(readings(), maintain=False)
    table.append(readings(START + dt.timedelta(hours=1)), maintain=False)
    version = table.info()["version"]

    plan = table.upgrade(dry_run=True)
    assert plan["steps"][0] == "set table format 0.1.0 → 0.3.1"
    assert table.info()["version"] == version
    report = table.upgrade()
    assert report["steps"] == plan["steps"]
    assert report["keep_snapshots_until_ms"] is not None
    assert table.info()["files"] == 1
    assert table.upgrade()["steps"] == []

    assert report["snapshot_before"] is not None
    table.rollback(report["snapshot_before"])
    assert table.info()["files"] == 2
    with pytest.raises(KeyError):
        table.rollback(12345)


def test_set_properties_changes_settings(lake: timelake.Lake, table: timelake.Table) -> None:
    table.set_properties({"read_dedup": "false", "timelake.retention": "30d"})
    assert table.version == 2
    table.append(readings(), maintain=False)
    table.append(readings(), maintain=False)
    assert lake.sql("SELECT count(*) AS n FROM iot.readings").to_pylist() == [{"n": 600}]
    table.set_properties({"read-dedup": None})
    assert lake.sql("SELECT count(*) AS n FROM iot.readings").to_pylist() == [{"n": 300}]


def test_lake_settings_apply_to_every_session(tmp_path: Path) -> None:
    lake = timelake.Lake(str(tmp_path / "warehouse"), settings={"read-dedup": "false"})
    table = lake.create_table("iot.readings", SCHEMA, time_column="time", series_key=["device"])
    table.append(readings(), maintain=False)
    table.append(readings(), maintain=False)
    assert lake.sql("SELECT count(*) AS n FROM iot.readings").to_pylist() == [{"n": 600}]
    assert lake.sql("SHOW timelake.read_dedup").to_pylist() == [{"name": "timelake.read_dedup", "value": "false"}]


def test_settings_and_properties_take_any_mapping(tmp_path: Path) -> None:
    lake = timelake.Lake(
        str(tmp_path / "warehouse"),
        storage_options=MappingProxyType({}),
        settings=MappingProxyType({"read-dedup": "false"}),
    )
    table = lake.create_table(
        "iot.readings", SCHEMA, time_column="time", properties=MappingProxyType({"retention": "30d"})
    )
    table.set_properties(MappingProxyType({"retention": None}))
    assert table.version == 2
    assert lake.sql("SHOW timelake.read_dedup").to_pylist() == [{"name": "timelake.read_dedup", "value": "false"}]


def test_version_check_interval_trades_freshness_for_requests(tmp_path: Path) -> None:
    location = str(tmp_path / "warehouse")
    table = timelake.Lake(location).create_table("iot.readings", SCHEMA, time_column="time", series_key=["device"])
    table.append(readings(), maintain=False)
    trusting = timelake.Lake(location, settings={"version_check_interval": "1h"})
    checking = timelake.Lake(location, settings={"version_check_interval": "0s"})
    count = "SELECT count(*) AS n FROM iot.readings"
    assert trusting.sql(count).to_pylist() == checking.sql(count).to_pylist() == [{"n": 300}]
    table.append(readings(START + dt.timedelta(days=1)), maintain=False)
    assert trusting.sql(count).to_pylist() == [{"n": 300}]
    assert checking.sql(count).to_pylist() == [{"n": 600}]


def test_inline_maintenance_is_reported(lake: timelake.Lake) -> None:
    table = lake.create_table("iot.busy", SCHEMA, time_column="time", properties={"timelake.compact-min-files": "2"})
    results = [table.append(readings(START + dt.timedelta(hours=1), minutes=1)) for _ in range(4)]
    assert any("maintenance" in r for r in results)


def test_info_describes_contract(table: timelake.Table) -> None:
    info = table.info()
    assert (info["time_column"], info["series_key"], info["chunk"], info["dedup"]) == ("time", ["device"], "day", True)


def test_info_counts_rows_and_files(table: timelake.Table) -> None:
    table.append(readings())
    table.append(readings(START - dt.timedelta(days=1), minutes=10))
    info = table.info()
    assert (info["rows"], info["files"], info["snapshot_count"]) == (350, 2, 2)
    assert [(p["partition"], p["rows"]) for p in info["partitions"]] == [("2026-01-01", 300), ("2025-12-31", 50)]
    assert [s["total_records"] for s in info["snapshots"]] == [350, 300]
    assert info["current_snapshot"] == info["snapshots"][0]["id"]


def test_info_of_plain_table_has_no_contract(lake: timelake.Lake) -> None:
    info = lake.create_table("iot.devices", SCHEMA).info()
    assert (info["time_column"], info["chunk"]) == (None, None)


def test_info_has_documented_keys(table: timelake.Table) -> None:
    table.append(readings())
    info = table.info()
    assert set(info) == timelake.TableInfo.__required_keys__
    assert set(info["schema"][0]) == timelake.ColumnInfo.__required_keys__
    assert set(info["partitions"][0]) == timelake.PartitionInfo.__required_keys__
    assert set(info["snapshots"][0]) == timelake.SnapshotInfo.__required_keys__


@pytest.mark.network  # DuckDB downloads its iceberg extension on first use
@pytest.mark.parametrize("name", ["warehouse", "my lake", "a%20b", "100% #1", "{ü}"])
def test_duckdb_reads_the_table(tmp_path: Path, name: str) -> None:
    lake = timelake.Lake(str(tmp_path / name))
    table = lake.create_table("iot.readings", SCHEMA, time_column="time", series_key=["device"])
    table.append(readings())
    con = duckdb.connect()
    con.execute("INSTALL iceberg; LOAD iceberg")
    assert con.execute(f"SELECT count(*) FROM iceberg_scan('{table.location}')").fetchone() == (300,)  # noqa: S608 (the test's own table location)


def test_rows_sent_twice_count_once_unless_a_session_turns_dedup_off(
    lake: timelake.Lake, table: timelake.Table
) -> None:
    newer = readings(value=2.0)
    table.append(readings(), maintain=False)
    table.append(newer, maintain=False)
    latest = sum(newer.column("value").to_pylist())
    assert lake.sql("SELECT count(*) AS n, sum(value) AS s FROM iot.readings").to_pylist() == [{"n": 300, "s": latest}]
    lake.sql("SET timelake.read_dedup = false")
    assert lake.sql("SELECT count(*) AS n FROM iot.readings").to_pylist() == [{"n": 600}]


def test_rollups_from_sql(lake: timelake.Lake, table: timelake.Table) -> None:
    table.append(readings(minutes=120, devices=2))
    created = lake.sql(
        "CREATE MATERIALIZED ROLLUP iot.hourly AS "
        "SELECT device, time_bucket(INTERVAL '1 hour', time) AS hour, avg(value) AS mean, count(*) AS n "
        "FROM iot.readings GROUP BY device, hour"
    )
    row = {"rollup": "iot.hourly", "rows": 4, "rows_skipped": 0, "more_to_refresh": False}
    assert created.to_pylist() == [row], "2 devices × 2 hours"
    hourly = lake.sql("SELECT device, hour, mean, n FROM iot.hourly ORDER BY device, hour").to_pylist()
    expected = [(0, 30.5, 60), (0, 90.5, 60), (1, 30.5, 60), (1, 90.5, 60)]
    assert [(r["device"], r["mean"], r["n"]) for r in hourly] == expected
    rollup = lake.table("iot.hourly").info()["rollup"]
    assert rollup == {"source": "iot.readings", "bucket": "1h", "kept_before_ms": None, "problem": None}
    assert table.info()["rollup"] is None

    # The same query on the raw table is answered from the rollup, with the same rows.
    query = (
        "SELECT device, time_bucket(INTERVAL '1 hour', time) AS hour, avg(value) AS mean, count(*) AS n "
        "FROM iot.readings GROUP BY device, hour ORDER BY device, hour"
    )
    plan = lake.sql(f"EXPLAIN {query}").column("plan").to_pylist()
    assert any("hourly" in step for step in plan)
    assert lake.sql(query).to_pylist() == hourly

    table.append(readings(minutes=1, devices=1, value=100.0), maintain=False)
    report = table.maintain(compact=False, expire=False)
    assert (report["rollups_refreshed"], report["rollup_rows"], report["rollup_rows_skipped"]) == (1, 2, 0)
    assert lake.sql("DROP MATERIALIZED ROLLUP iot.hourly").num_rows == 1
    assert lake.tables() == ["iot.readings"]


def test_a_rollup_without_data_is_named_until_it_is_filled(lake: timelake.Lake, table: timelake.Table) -> None:
    table.append(readings())
    create = (
        "CREATE MATERIALIZED ROLLUP IF NOT EXISTS iot.hourly AS "
        "SELECT time_bucket(INTERVAL '1 hour', time) AS hour, count(*) AS n FROM iot.readings GROUP BY hour"
    )
    assert lake.sql(f"{create} WITH NO DATA").to_pylist()[0]["more_to_refresh"] is True
    (unfinished,) = table.maintain(rollups=False)["rollups_unfinished"]
    assert unfinished["rollup"] == "iot.hourly"
    assert "left to maintenance" in unfinished["reason"]
    (warning,) = table.info()["warnings"]
    assert warning == f"rollup iot.hourly: {unfinished['reason']}"
    assert table.maintain()["rollups_unfinished"] == []
    assert lake.sql(create).to_pylist()[0]["more_to_refresh"] is False
    daily = create.replace("hourly", "daily")
    lake.sql(f"{daily} WITH NO DATA")
    with pytest.raises(ValueError, match="another definition"):
        lake.sql(daily.replace("1 hour", "1 day"))


def test_a_rollup_that_cannot_be_refreshed(lake: timelake.Lake, table: timelake.Table) -> None:
    table.append(readings())
    lake.sql(
        "CREATE MATERIALIZED ROLLUP iot.hourly AS SELECT time_bucket(INTERVAL '1 hour', time) AS hour, count(*) AS n "
        "FROM iot.readings GROUP BY hour"
    )
    table.append(readings(minutes=1, value=100.0), maintain=False)
    yesterday = dt.datetime.now(dt.UTC) - dt.timedelta(days=1)
    for value in (1.0, 2.0):
        table.append(readings(yesterday, minutes=1, value=value), maintain=False)
    table.set_properties({"retention": "30d"})
    warehouse = Path(urlparse(lake.location).path)
    metadata = warehouse / "iot/hourly/metadata"
    current = metadata / f"v{lake.table('iot.hourly').version}.metadata.json"
    text = current.read_text()
    changed = text.replace(r"\"function\":\"count", r"\"function\":\"later")
    assert changed != text
    current.write_text(changed)
    timelake.flush()
    (metadata / "timelake-head").unlink()

    table = timelake.Lake(str(warehouse)).table("iot.readings")
    with pytest.raises(
        timelake.RollupError, match=r"iot\.hourly was not refreshed.*partition 2026-01-01 past its"
    ) as raised:
        table.maintain()
    report = raised.value.report
    # Of the two partitions, the one past the retention stays as it is.
    assert (report["partitions_dropped"], report["partitions_compacted"], report["rollups_refreshed"]) == (0, 1, 0)

    done = table.append(readings(minutes=1, value=200.0))
    assert done["rows"] == 5
    assert "iot.hourly was not refreshed" in done["maintenance_error"]
    assert (done["maintenance"]["partitions_dropped"], done["maintenance"]["rows_dropped"]) == (0, 0)


def test_a_rollup_that_cannot_be_refreshed_after_an_unknown_outcome(tmp_path: Path) -> None:
    """The handle goes on from the newest version after both errors, and the second one keeps its report."""
    lake = timelake.Lake(str(tmp_path))
    settings = {
        "timelake.max-snapshots": "3",
        "timelake.min-snapshots": "1",
        "write.metadata.previous-versions-max": "4",
    }
    lake.create_table("iot.readings", SCHEMA, time_column="time", properties=settings)
    lake.sql(
        "CREATE MATERIALIZED ROLLUP iot.hourly AS SELECT time_bucket(INTERVAL '1 hour', time) AS hour, count(*) AS n "
        "FROM iot.readings GROUP BY hour"
    )
    table = timelake.Lake(str(tmp_path)).table("iot.readings")
    start = tmp_path / f"iot/readings/metadata/v{table.version}.metadata.json"
    metadata = start.read_bytes()
    other = timelake.Lake(str(tmp_path)).table("iot.readings")
    for minute in range(12):
        other.append(readings(START + dt.timedelta(minutes=minute), minutes=1, devices=1))
    other.maintain()
    assert not start.exists()
    start.write_bytes(metadata)  # as if the delete hadn't arrived yet

    batch = readings(START + dt.timedelta(hours=1), minutes=1, devices=1)
    with pytest.raises(RuntimeError, match="commit outcome unknown"):
        table.append(batch, batch_id="one", maintain=False)
    assert table.version == other.version
    table.append(batch, batch_id="one", maintain=False)
    appended = table.version

    rollup = tmp_path / "iot/hourly/metadata"
    current = rollup / f"v{timelake.Lake(str(tmp_path)).table('iot.hourly').version}.metadata.json"
    text = current.read_text()
    changed = text.replace(r"\"function\":\"count", r"\"function\":\"later")
    assert changed != text
    current.write_text(changed)
    timelake.flush()
    (rollup / "timelake-head").unlink()
    with pytest.raises(timelake.RollupError, match=r"iot\.hourly was not refreshed") as raised:
        table.maintain()
    report = raised.value.report
    assert (report["partitions_compacted"], report["rollups_refreshed"]) == (1, 0)
    newest = timelake.Lake(str(tmp_path)).table("iot.readings").version
    assert appended < table.version == newest

    later = readings(START + dt.timedelta(hours=2), minutes=1, devices=1)
    assert table.append(later, maintain=False)["version"] > newest
    settled = timelake.Lake(str(tmp_path), settings={"rollup_routing": "false"})
    assert settled.sql("SELECT count(*) AS n FROM iot.readings").to_pylist() == [{"n": 14}]


def test_a_rollup_that_is_behind_answers_like_the_raw_table(lake: timelake.Lake, table: timelake.Table) -> None:
    """The reader looks for a newer rollup once an hour, and another lake, as in another process, refreshes it."""
    table.set_properties({"version_check_interval": "0s"})
    table.append(readings(minutes=120, devices=2))
    hourly = "time_bucket(INTERVAL '1 hour', time) AS hour, sum(value) AS total, count(value) AS n FROM iot.readings"
    lake.sql(
        f"CREATE MATERIALIZED ROLLUP iot.hourly AS SELECT device, {hourly} GROUP BY device, hour "
        "WITH (version_check_interval = '1h')"
    )
    root = table.location.rsplit("/iot/", 1)[0]
    reader, unrouted = timelake.Lake(root), timelake.Lake(root, settings={"rollup_routing": "false"})
    query, own = f"SELECT device, {hourly} GROUP BY 1, 2 ORDER BY 1, 2", "SELECT sum(total) AS s FROM iot.hourly"
    before = reader.sql(own).to_pylist()
    for value in (500.0, 900.0):
        table.append(readings(minutes=60, devices=1, value=value), maintain=False)
        for refreshed in (False, True):
            if refreshed:
                lake.sql("REFRESH MATERIALIZED ROLLUP iot.hourly")
            assert any("hourly" in step for step in reader.sql(f"EXPLAIN {query}").column("plan").to_pylist())
            assert reader.sql(query).to_pylist() == unrouted.sql(query).to_pylist()
    assert reader.sql(own).to_pylist() == before, "the rollup's own table is read as it was"
    assert lake.sql(own).to_pylist() != before


def test_sql_with_stats(table: timelake.Table) -> None:
    table.append(readings())
    lake = timelake.Lake(table.location.rsplit("/iot/", 1)[0])
    query = "SELECT sum(value) AS s FROM iot.readings"
    result, stats = lake.sql_with_stats(query)
    assert result.to_pylist() == lake.sql(query).to_pylist()
    counts = ("files", "files_pruned", "files_opened", "row_groups_read")
    assert [stats["scan"][count] for count in counts] == [1, 0, 1, 1]
    assert stats["scan"]["bytes_read"] > 0
    assert stats["block_cache"] is None, "off on local disk"
    assert set(stats["requests"].values()) == set(lake.request_stats().values()) == {0}, "local files need none"


def test_cache_stats(tmp_path: Path, table: timelake.Table) -> None:
    table.append(readings())
    lake = timelake.Lake(table.location.rsplit("/iot/", 1)[0], storage_options={"timelake_cache": "memory"})
    assert lake.cache_stats() == {"memory_hits": 0, "disk_hits": 0, "misses": 0, "bytes_fetched": 0}
    query = "SELECT sum(value) AS s FROM iot.readings"
    assert lake.sql(query).to_pylist() == lake.sql(query).to_pylist() == [{"s": 9150.0}], "5 devices × (1 + … + 60)"
    stats = lake.cache_stats()
    assert stats is not None
    assert stats["misses"] > 0
    assert stats["memory_hits"] > 0
    assert timelake.Lake(str(tmp_path / "other")).cache_stats() is None, "off on local disk"


def hint_of(table: timelake.Table) -> Path:
    return Path(urlparse(table.location).path) / "metadata" / "version-hint.text"


def test_flush(table: timelake.Table) -> None:
    table.append(readings())
    assert timelake.flush() == {"complete": True, "unfinished": [], "failed": {}}
    assert hint_of(table).read_text() == str(table.version)
    assert timelake.flush(timeout=5)["complete"]
    for timeout in (-1.0, float("nan"), float("inf")):
        with pytest.raises(ValueError, match="timeout"):
            timelake.flush(timeout=timeout)


def test_flush_reports_a_write_that_failed(table: timelake.Table) -> None:
    """The commit is safe, and the next one writes the hint again."""
    timelake.flush()
    hint = hint_of(table)
    hint.unlink()
    (hint / "in the way").mkdir(parents=True)
    assert table.append(readings())["rows"] == 300
    report = timelake.flush()
    assert (report["complete"], report["unfinished"]) == (False, [])
    assert [uri.endswith("version-hint.text") for uri in report["failed"]] == [True], report
    (hint / "in the way").rmdir()
    hint.rmdir()
    table.append(readings(minutes=1))
    assert timelake.flush()["complete"]


def test_a_commit_whose_hint_failed_warns_and_does_not_raise(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Its rows are there: a program that saw an error and appended them again would double them."""
    lake = timelake.Lake(str(tmp_path / "waits"), storage_options={"timelake_background_writes": "off"})
    table = lake.create_table("iot.readings", SCHEMA, time_column="time", series_key=["device"], dedup=False)
    hint = hint_of(table)
    hint.unlink()
    (hint / "in the way").mkdir(parents=True)
    with pytest.warns(UserWarning, match=r"the commit is done, but .*version-hint\.text"):
        assert table.append(readings())["rows"] == 300
    raised: list[object] = []
    monkeypatch.setattr(sys, "unraisablehook", lambda caught: raised.append(caught.exc_value))
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        assert table.append(readings())["rows"] == 300
    assert [type(error) for error in raised] == [UserWarning]
    assert lake.sql("SELECT count(*) AS n FROM iot.readings").to_pylist() == [{"n": 600}]


def test_commits_can_wait_for_their_hint(tmp_path: Path) -> None:
    lake = timelake.Lake(str(tmp_path / "waits"), storage_options={"timelake_background_writes": "off"})
    table = lake.create_table("iot.readings", SCHEMA, time_column="time", series_key=["device"])
    for minutes in range(1, 6):
        table.append(readings(minutes=minutes), maintain=False)
        assert hint_of(table).read_text() == str(table.version)
    with pytest.raises(ValueError, match="timelake_background_writes must be on or off"):
        timelake.Lake(str(tmp_path / "other"), storage_options={"timelake_background_writes": "no"})


@pytest.mark.parametrize(("on_conflict", "value"), [("existing", 0.0), ("loaded", -1.0)])
def test_a_load_is_published_at_once(
    lake: timelake.Lake, on_conflict: Literal["existing", "loaded"], value: float
) -> None:
    table = lake.create_table("iot.history", SCHEMA, time_column="time", series_key=["device"])
    rows = readings()
    values = pa.array([-1.0] * len(rows), rows.schema.field("value").type)
    corrected = rows.set_column(rows.schema.get_field_index("value"), "value", values)
    first = rows.slice(0, 1).set_column(rows.schema.get_field_index("value"), "value", pa.array([0.0], values.type))
    table.append(first)
    load = table.load("history", on_conflict)
    assert load.add("0", corrected.slice(0, 200))["rows"] == 200
    assert load.add("1", corrected.slice(200))["rows"] == len(rows) - 200
    assert load.add("1", corrected.slice(200))["duplicate"]
    assert load.parts() == ["0", "1"]
    assert [(entry["id"], entry["rows"]) for entry in table.loads()] == [("history", len(rows))]
    count = "SELECT count(*) AS n, max(value) AS t FROM iot.history"
    assert lake.sql(count).to_pylist() == [{"n": 1, "t": 0.0}]
    published = load.publish()
    assert published["rows_left_out"] == (1 if on_conflict == "existing" else 0)
    assert lake.sql(count).to_pylist() == [{"n": len(rows), "t": value}]
    assert table.loads() == []
    assert table.load("history").published


def test_a_load_that_nobody_ends_is_discarded(table: timelake.Table) -> None:
    load = table.load("abandoned")
    load.add("0", readings())
    assert table.discard_loads("1h") == []
    assert [entry["id"] for entry in table.discard_loads("0s")] == ["abandoned"]
    with pytest.raises(timelake.ConflictError, match="lacks 1 of the parts"):
        load.publish()
    with pytest.raises(ValueError, match="on-conflict"):
        table.load("x", "newest")  # ty: ignore[invalid-argument-type]
