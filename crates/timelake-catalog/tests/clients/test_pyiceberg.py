"""PyIceberg on a Timelake warehouse, through the catalog."""

from __future__ import annotations

import datetime as dt
import json
import os
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING

import pyarrow as pa
import pytest
from conftest import TOKEN
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import (
    BadRequestError,
    CommitFailedException,
    CommitStateUnknownException,
    NamespaceNotEmptyError,
    NoSuchTableError,
    TableAlreadyExistsError,
    UnauthorizedError,
    ValidationException,
)
from pyiceberg.table import StaticTable
from pyiceberg.types import StringType
from requests.adapters import HTTPAdapter

if TYPE_CHECKING:
    from conftest import Warehouse
    from pyiceberg.table import Table
    from requests import PreparedRequest, Response
    from urllib3 import BaseHTTPResponse

COUNTS = "SELECT device, count(*) AS n, sum(value) AS total FROM iot.readings GROUP BY device ORDER BY device"
SCHEMA = pa.schema(
    [
        pa.field("time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("device", pa.int64()),
        pa.field("value", pa.float64()),
    ]
)

# In the configuration of a client that does nothing but add rows.
REBASE = {"header.Timelake-Rebase-Appends": "true"}


def readings(*rows: tuple[int, int, float]) -> pa.Table:
    """Rows of `(minutes after 2026-01-01, device, value)`."""
    start = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    columns = zip(*[(start + dt.timedelta(minutes=m), device, value) for m, device, value in rows], strict=True)
    return pa.table(dict(zip(SCHEMA.names, columns, strict=True)), schema=SCHEMA)


@pytest.fixture
def client(catalog: str) -> RestCatalog:
    return RestCatalog("timelake", uri=catalog)


def test_reads_what_timelake_reads(client: RestCatalog, warehouse: Warehouse) -> None:
    assert client.list_namespaces() == [("iot",)]
    assert client.list_tables("iot") == [("iot", "readings")]
    assert client.table_exists("iot.readings")
    with pytest.raises(NoSuchTableError):
        client.load_table("iot.nope")

    table = client.load_table("iot.readings")
    assert table.properties["timelake.time-column"] == "time"
    rows = table.scan().to_arrow().sort_by([("device", "ascending"), ("time", "ascending")])
    expected = warehouse.rows("SELECT device, value FROM iot.readings ORDER BY device, time")
    assert [(str(r["device"]), str(r["value"])) for r in rows.to_pylist()] == expected
    # Partitions are pruned: one of the two files is for the second day.
    assert len(list(table.scan(row_filter="time >= '2026-01-02T00:00:00+00:00'").plan_files())) == 1

    warehouse.append("iot.readings", "time,device,value\n2026-01-01T00:00:00Z,4,1.0\n")
    assert table.refresh().scan().to_arrow().num_rows == 5


def test_sends_the_token(guarded: str) -> None:
    assert RestCatalog("timelake", uri=guarded, token=TOKEN).load_table("iot.readings").scan().to_arrow().num_rows == 4
    for wrong in ({}, {"token": "another"}):
        with pytest.raises(UnauthorizedError):
            RestCatalog("timelake", uri=guarded, **wrong)


def test_appends_between_timelakes_own(client: RestCatalog, warehouse: Warehouse) -> None:
    table = client.load_table("iot.readings")
    table.append(readings((2, 1, 4.0), (0, 3, 7.0)))
    assert warehouse.rows(COUNTS) == [("1", "3", "8.0"), ("2", "2", "21.0"), ("3", "1", "7.0")]
    assert warehouse.timelake("latest", "iot.readings", "--format", "json").count("\n") == 3
    warehouse.append("iot.readings", "time,device,value\n2026-01-01T00:00:00Z,4,1.0\n")
    assert table.refresh().scan().to_arrow().num_rows == 7
    # A later version of a row wins, whoever wrote it.
    table.append(readings((0, 4, 2.0)))
    assert warehouse.rows("SELECT value FROM iot.readings WHERE device = 4") == [("2.0",)]
    warehouse.timelake("maintain", "iot.readings")
    assert warehouse.rows("SELECT count(*) AS n FROM iot.readings") == [("7",)]
    assert table.refresh().scan(row_filter="device = 4").to_arrow()["value"].to_pylist() == [2.0]


def test_a_client_whose_clock_is_behind_writes(
    client: RestCatalog, warehouse: Warehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Its snapshots get the catalog's time, so that every reader takes the table."""
    table = client.load_table("iot.readings")
    updated = table.metadata.last_updated_ms
    behind = SimpleNamespace(time=lambda: time.time() - 7_200)
    monkeypatch.setattr("pyiceberg.table.snapshots.time", behind)
    table.append(readings((2, 1, 4.0)))
    assert table.metadata.last_updated_ms > updated
    table.append(readings((0, 3, 7.0)))
    assert table.scan().to_arrow().num_rows == 6
    with client.create_table_transaction("iot.copied", schema=SCHEMA) as transaction:
        transaction.append(readings((0, 1, 1.0)))
    assert client.load_table("iot.copied").scan().to_arrow().num_rows == 1
    assert warehouse.rows("SELECT count(*) AS n FROM iot.readings") == [("6",)]
    assert warehouse.rows("SELECT count(*) AS n FROM iot.copied") == [("1",)]
    for name in ("iot.readings", "iot.copied"):
        metadata = client.load_table(name).metadata
        times = [entry.timestamp_ms for entry in metadata.snapshot_log] + [metadata.last_updated_ms]
        assert times == sorted(times)
        assert len(set(times[:-1])) == len(times[:-1])


def test_insertion_times_are_the_clients_to_write(client: RestCatalog, warehouse: Warehouse) -> None:
    """Timelake's tables have `_ingest_ts` unless told otherwise. The latest insertion wins, not the latest commit."""
    layout = ["--time-column", "time", "--series-key", "device"]
    warehouse.timelake("create", "iot.inserted", "--schema", "time:timestamptz,device:long,value:double", *layout)
    table = client.load_table("iot.inserted")
    with pytest.raises(ValueError, match="_ingest_ts"):
        table.append(readings((0, 1, 1.0)))
    inserted = pa.field("_ingest_ts", pa.timestamp("us", tz="UTC"), nullable=False)
    for minute, value in ((10, 1.0), (5, 2.0)):
        at = pa.array([dt.datetime(2026, 1, 1, 0, minute, tzinfo=dt.UTC)], inserted.type)
        table.append(readings((0, 1, value)).append_column(inserted, at))
    assert warehouse.rows("SELECT value FROM iot.inserted") == [("1.0",)]
    warehouse.append("iot.inserted", "time,device,value\n2026-01-01T00:00:00Z,1,3.0\n")
    warehouse.timelake("maintain", "iot.inserted")
    assert warehouse.rows("SELECT value FROM iot.inserted") == [("3.0",)]


def test_a_lost_race_is_made_again(client: RestCatalog, warehouse: Warehouse) -> None:
    stale = client.load_table("iot.readings")
    warehouse.append("iot.readings", "time,device,value\n2026-01-01T00:00:00Z,4,1.0\n")
    # Refused, since the table has moved on. PyIceberg takes that as a lost race, and appends to the newest version.
    stale.append(readings((0, 5, 1.0)))
    assert warehouse.rows("SELECT device FROM iot.readings WHERE device > 2 ORDER BY device") == [("4",), ("5",)]
    # Without another try it is an error, and the rows aren't there.
    stale = client.load_table("iot.readings")
    with stale.transaction() as change:
        change.set_properties({"commit.retry.num-retries": "0"})
    warehouse.append("iot.readings", "time,device,value\n2026-01-01T00:00:00Z,6,1.0\n")
    before = warehouse.files()
    with pytest.raises(CommitFailedException):
        stale.append(readings((0, 7, 1.0)))
    assert warehouse.rows("SELECT max(device) AS last FROM iot.readings") == [("6",)]
    # It deletes the manifests that it wrote, so the answer must never be wrong.
    assert [Path(file).suffix for file in warehouse.files() - before] == [".parquet"]


def test_a_late_append_is_refused(client: RestCatalog, warehouse: Warehouse) -> None:
    """The table is open for longer than its snapshots are kept."""
    late = client.load_table("iot.readings")
    for device in (4, 5, 6):
        warehouse.append("iot.readings", f"time,device,value\n2026-01-01T00:00:00Z,{device},1.0\n")
    warehouse.expire()
    # All of that was a while ago.
    for version in (warehouse.path / "iot" / "readings" / "metadata").glob("v*.metadata.json"):
        os.utime(version, (0, 0))
    before = warehouse.files()
    # The answer is that of a lost race. PyIceberg can't try again without the snapshot that it began with, and deletes
    # its manifests.
    with pytest.raises(ValidationException, match="Cannot find starting snapshot"):
        late.append(readings((0, 7, 1.0)))
    assert [Path(file).suffix for file in warehouse.files() - before] == [".parquet"]
    assert warehouse.rows("SELECT max(device) AS last FROM iot.readings") == [("6",)]
    late.refresh().append(readings((0, 7, 1.0)))
    expected = [("4",), ("5",), ("6",), ("7",)]
    assert warehouse.rows("SELECT device FROM iot.readings WHERE device > 3 ORDER BY device") == expected


def test_an_append_whose_answer_got_lost(
    client: RestCatalog, warehouse: Warehouse, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A proxy sends the commit again. By then its snapshot has expired, so nobody can tell that the rows are there."""
    build_response = HTTPAdapter.build_response
    before: list[set[str]] = []

    def send_again(adapter: HTTPAdapter, request: PreparedRequest, answer: BaseHTTPResponse) -> Response:
        response = build_response(adapter, request, answer)
        if request.method != "POST" or before:
            return response
        assert response.ok
        warehouse.append("iot.readings", "time,device,value\n2026-01-01T00:00:00Z,4,1.0\n")
        warehouse.expire()
        before.append(warehouse.files())
        return adapter.send(request)

    table = client.load_table("iot.readings")
    monkeypatch.setattr(HTTPAdapter, "build_response", send_again)
    with pytest.raises(CommitStateUnknownException, match=r"Load the table again and look for the rows\."):
        table.append(readings((0, 5, 1.0)))
    # It neither tries again nor deletes a file, and the rows are there once.
    assert [warehouse.files()] == before
    assert warehouse.rows("SELECT device FROM iot.readings WHERE device > 3 ORDER BY device") == [("4",), ("5",)]


def test_appends_while_timelake_appends_and_maintains(client: RestCatalog, warehouse: Warehouse) -> None:
    """Every commit that was confirmed is there, once, whoever made it, and both read the same rows."""
    commits = 12

    def append_through_the_catalog() -> None:
        table, done = client.load_table("iot.readings"), 0
        while done < commits:
            # Refused after PyIceberg's own tries: the rows aren't there, and are sent again.
            with suppress(CommitFailedException):
                table.append(readings(*[(done, device, float(done)) for device in (10, 11)]))
                done += 1
            table.refresh()

    def append_directly() -> None:
        for minute in range(commits):
            time = f"2026-01-01T00:{minute:02}:00Z"
            warehouse.append("iot.readings", f"time,device,value\n{time},20,{minute}.0\n{time},21,{minute}.0\n")

    def maintain() -> None:
        for _ in range(4):
            warehouse.timelake("maintain", "iot.readings")

    with ThreadPoolExecutor() as threads:
        for done in [threads.submit(work) for work in (append_through_the_catalog, append_directly, maintain)]:
            done.result()
    expected = [(str(d), str(m), f"{m}.0") for d in (10, 11, 20, 21) for m in range(commits)]
    columns = "device, date_part('minute', time) AS minute, value"
    query = f"SELECT {columns} FROM iot.readings WHERE device >= 10 ORDER BY device, time"  # noqa: S608  # no input
    assert warehouse.rows(query) == expected
    warehouse.timelake("maintain", "iot.readings")
    assert warehouse.rows(query) == expected
    rows = client.load_table("iot.readings").scan(row_filter="device >= 10").to_arrow()
    rows = rows.sort_by([("device", "ascending"), ("time", "ascending")]).to_pylist()
    assert [(str(r["device"]), str(r["time"].minute), str(r["value"])) for r in rows] == expected


def test_many_writers_with_one_try_each(catalog: str, warehouse: Warehouse) -> None:
    """They say that their appends can go on top of others. Otherwise most of these commits are refused."""
    writers, commits = 6, 5
    once = RestCatalog("timelake", uri=catalog).load_table("iot.readings").transaction()
    once.set_properties({"commit.retry.num-retries": "0"}).commit_transaction()

    def write(device: int) -> None:
        client = RestCatalog("timelake", uri=catalog, **REBASE)
        table = client.load_table("iot.readings")
        for minute in range(commits):
            table.append(readings((minute, device, float(minute))))
        with table.transaction() as change:
            for minute in (commits, commits + 1):
                change.append(readings((minute, device, float(minute))))

    devices = range(10, 10 + writers)
    with ThreadPoolExecutor(writers) as threads:
        assert list(threads.map(write, devices)) == [None] * writers
    expected = [(str(d), str(m), f"{m}.0") for d in devices for m in range(commits + 2)]
    columns = "device, date_part('minute', time) AS minute, value"
    query = f"SELECT {columns} FROM iot.readings WHERE device >= 10 ORDER BY device, time"  # noqa: S608  # no input
    assert warehouse.rows(query) == expected
    table = RestCatalog("timelake", uri=catalog).load_table("iot.readings")
    assert table.current_snapshot().summary["total-records"] == str(4 + len(expected))
    assert len(table.scan(row_filter="device >= 10").to_arrow()) == len(expected)
    warehouse.timelake("maintain", "iot.readings")
    assert warehouse.rows(query) == expected


def test_two_load_the_same_day(client: RestCatalog, warehouse: Warehouse) -> None:
    """Each replaces the rows of a day that has none yet. PyIceberg commits that as an append."""
    day = "time >= '2026-01-03T00:00:00+00:00' and time < '2026-01-04T00:00:00+00:00'"
    midnight = 2 * 24 * 60
    first, second = client.load_table("iot.readings"), client.load_table("iot.readings")
    first.overwrite(readings((midnight, 7, 1.0)), day)
    # After the 409 it looks for rows that it would have had to replace.
    with pytest.raises(ValidationException, match="Added data files were found"):
        second.overwrite(readings((midnight + 1, 7, 2.0)), day)
    assert warehouse.rows("SELECT value FROM iot.readings WHERE device = 7") == [("1.0",)]
    second.refresh().overwrite(readings((midnight + 1, 7, 2.0)), day)
    assert warehouse.rows("SELECT value FROM iot.readings WHERE device = 7") == [("2.0",)]


@pytest.mark.parametrize(
    ("setting", "says"), [("rebasing_all", {}), ("catalog", REBASE)], ids=["for everybody", "since it asked"]
)
def test_two_load_the_same_day_on_top_of_each_other(
    warehouse: Warehouse, request: pytest.FixtureRequest, setting: str, says: dict[str, str]
) -> None:
    """Nobody looks, and the day has the rows of both. So the catalog doesn't do this unless it is asked to."""
    day = "time >= '2026-01-03T00:00:00+00:00' and time < '2026-01-04T00:00:00+00:00'"
    midnight = 2 * 24 * 60
    client = RestCatalog("timelake", uri=request.getfixturevalue(setting), **says)
    first, second = client.load_table("iot.readings"), client.load_table("iot.readings")
    first.overwrite(readings((midnight, 7, 1.0)), day)
    second.overwrite(readings((midnight + 1, 7, 2.0)), day)
    assert warehouse.rows("SELECT value FROM iot.readings WHERE device = 7 ORDER BY time") == [("1.0",), ("2.0",)]


def test_deletes_by_rewriting_files(client: RestCatalog, warehouse: Warehouse) -> None:
    table = client.load_table("iot.readings")
    table.delete("device = 1")
    assert warehouse.rows(COUNTS) == [("2", "2", "21.0")]
    # Of a row with two versions the older one would be written again, as the newer.
    table.append(readings((0, 2, 12.0), (0, 1, 1.0)))
    with pytest.raises(BadRequestError, match="timelake maintain"):
        table.delete("device = 1")
    assert warehouse.rows("SELECT value FROM iot.readings WHERE device = 2 ORDER BY time") == [("12.0",), ("11.0",)]


def test_merges_manifests(client: RestCatalog, warehouse: Warehouse) -> None:
    """The client writes what older manifests say into its own, which replaces them. No file may get lost that way."""
    before = warehouse.rows(COUNTS)
    table = client.load_table("iot.readings")
    with table.transaction() as transaction:
        transaction.set_properties({"commit.manifest-merge.enabled": "true", "commit.manifest.min-count-to-merge": "2"})
    for minute in range(3):
        table.append(readings((minute, 3, 1.0)))
    snapshot = table.current_snapshot()
    assert snapshot is not None
    (merged,) = snapshot.manifests(table.io)
    assert merged.existing_files_count, "files that others wrote are kept"
    assert warehouse.rows(COUNTS) == [*before, ("3", "3", "3.0")]


def test_rollups_lose_the_rows_that_it_deletes(client: RestCatalog, warehouse: Warehouse) -> None:
    grouped = "FROM iot.readings GROUP BY device, bucket"
    buckets = (
        f"SELECT device, time_bucket(INTERVAL '1 day', time) AS bucket, count(*) AS n, sum(value) AS total {grouped}"
    )
    warehouse.timelake("sql", f"CREATE MATERIALIZED ROLLUP iot.readings_1d AS {buckets}")
    by_rollup = f"SELECT device, date_part('day', bucket) AS day, n, total FROM ({buckets}) ORDER BY 1, 2"  # noqa: S608  # no input
    stored = "SELECT device, date_part('day', bucket) AS day, n, total FROM iot.readings_1d ORDER BY 1, 2"
    table = client.load_table("iot.readings")
    day_two = "time >= '2026-01-02T00:00:00+00:00'"
    changes = [
        (lambda: table.delete("device = 1"), [("2", "1", "1", "10.0"), ("2", "2", "1", "11.0")]),
        (lambda: table.overwrite(readings((1440, 2, 7.0)), day_two), [("2", "1", "1", "10.0"), ("2", "2", "1", "7.0")]),
        (lambda: table.delete(day_two), [("2", "1", "1", "10.0")]),
    ]
    for change, expected in changes:
        change()
        assert warehouse.rows(by_rollup) == expected
        warehouse.timelake("maintain", "iot.readings")
        assert warehouse.rows(stored) == expected
        assert warehouse.rows(by_rollup) == expected
        table.refresh()


def test_creates_tables(client: RestCatalog, warehouse: Warehouse) -> None:
    client.create_namespace("lab", {"owner": "ada"})
    assert client.list_namespaces() == [("iot",), ("lab",)]
    settings = {"timelake.time-column": "time", "timelake.series-key": "device", "timelake.chunk-interval": "hour"}
    table = client.create_table("lab.samples", SCHEMA, properties=settings)
    with pytest.raises(TableAlreadyExistsError):
        client.create_table("lab.samples", SCHEMA)
    # It is a Timelake table: both write to it, and the later version of a row wins.
    warehouse.append("lab.samples", "time,device,value\n2026-01-01T00:00:00Z,1,1.0\n2026-01-01T01:00:00Z,1,2.0\n")
    table.refresh().append(readings((0, 1, 3.0), (120, 1, 4.0)))
    warehouse.timelake("maintain", "lab.samples")
    assert warehouse.rows("SELECT value FROM lab.samples ORDER BY time") == [("3.0",), ("2.0",), ("4.0",)]
    assert table.refresh().scan().to_arrow().num_rows == 3

    # Without settings it is laid out as the client says, and Timelake reads it.
    with client.create_table("lab.notes", pa.schema({"device": pa.int64(), "note": pa.string()})).update_spec() as spec:
        spec.add_identity("device")
    client.load_table("lab.notes").append(pa.table({"device": [1, 2], "note": ["a", "b"]}))
    assert warehouse.rows("SELECT note FROM lab.notes ORDER BY device") == [("a",), ("b",)]
    assert "plain table (no time column)" in warehouse.timelake("info", "lab.notes")

    with pytest.raises(NamespaceNotEmptyError):
        client.drop_namespace("lab")
    for name in ("lab.samples", "lab.notes"):
        client.drop_table(name)
    client.drop_namespace("lab")
    assert client.list_namespaces() == [("iot",)]


def test_creates_tables_with_their_first_rows(client: RestCatalog, warehouse: Warehouse) -> None:
    settings = {"timelake.time-column": "time", "timelake.series-key": "device"}
    with client.create_table_transaction("iot.samples", SCHEMA, properties=settings) as transaction:
        with transaction.update_schema() as schema:
            schema.add_column("unit", StringType())
        transaction.append(readings((0, 1, 1.0), (1, 1, 2.0)))
        assert not client.table_exists("iot.samples")
    warehouse.append("iot.samples", "time,device,value,unit\n2026-01-01T00:01:00Z,1,3.0,C\n")
    warehouse.timelake("maintain", "iot.samples")
    assert warehouse.rows("SELECT value, unit FROM iot.samples ORDER BY time") == [("1.0", ""), ("3.0", "C")]
    assert client.load_table("iot.samples").scan().to_arrow().num_rows == 2

    # Two clients prepare a table of one name.
    first = client.create_table_transaction("iot.notes", pa.schema({"note": pa.string()}))
    second = client.create_table_transaction("iot.notes", pa.schema({"note": pa.string()}))
    first.append(pa.table({"note": ["first"]}))
    second.append(pa.table({"note": ["second"]}))
    first.commit_transaction()
    with pytest.raises(CommitFailedException):
        second.commit_transaction()
    assert warehouse.rows("SELECT note FROM iot.notes") == [("first",)]


def test_drops_and_purges(client: RestCatalog, warehouse: Warehouse) -> None:
    before = warehouse.files()
    client.drop_table("iot.readings")
    assert client.list_tables("iot") == []
    assert before < warehouse.files()
    with pytest.raises(NoSuchTableError):
        client.drop_table("iot.readings")
    # What was dropped without its files can still be purged.
    client.purge_table("iot.readings")
    assert len(warehouse.files()) == 1
    with pytest.raises(NoSuchTableError):
        client.purge_table("iot.readings")
    warehouse.create_readings()
    assert client.load_table("iot.readings").scan().to_arrow().num_rows == 0
    client.purge_table("iot.readings")
    assert len(warehouse.files()) == 1


def test_what_timelake_relies_on_stays(client: RestCatalog, warehouse: Warehouse) -> None:
    table = client.load_table("iot.readings")
    with table.transaction() as change:
        change.set_properties({"timelake.retention": "3650d", "owner": "ada"})
    assert "3650d" in warehouse.timelake("settings", "iot.readings")
    with pytest.raises(BadRequestError, match="fixed when the table is created"), table.transaction() as change:
        change.set_properties({"timelake.series-key": "value"})
    with pytest.raises(BadRequestError, match="partitioning follows"), table.update_spec() as change:
        change.add_identity("device")
    # What Timelake follows is no harm.
    with table.update_schema() as change:
        change.rename_column("value", "reading")
        change.add_column("note", StringType())
    warehouse.append("iot.readings", "time,device,reading,note\n2026-01-01T00:05:00Z,1,9.0,new\n")
    assert warehouse.rows("SELECT reading, note FROM iot.readings WHERE device = 1 ORDER BY time") == [
        ("1.5", ""),
        ("2.5", ""),
        ("9.0", "new"),
    ]


def test_scans_planned_by_the_catalog(client: RestCatalog, warehouse: Warehouse, catalog: str) -> None:
    """PyIceberg plans a scan itself, or asks the catalog (`scan-planning-mode`). It gets the same rows."""
    old = client.load_table("iot.readings").metadata.current_snapshot_id
    for minute in range(3):
        warehouse.append(
            "iot.readings", f"time,device,value\n2026-01-0{minute + 2}T00:00:00Z,{minute + 5},{minute}.5\n"
        )
    own = client.load_table("iot.readings")
    asking = RestCatalog("timelake", uri=catalog, **{"scan-planning-mode": "server"}).load_table("iot.readings")
    order = [("time", "ascending"), ("device", "ascending")]
    filters = {
        "device = 2": 2,
        "device != 2": 5,
        "device in (1, 5)": 2,
        "value > 1.0 and value < 3": 3,
        "not (value > 1.0)": 1,
        "value is null or device = 6": 1,
        "time >= '2026-01-03T00:00:00+00:00'": 2,
        "device > 100": 0,
    }
    for row_filter, most in filters.items():
        planned = {task.file.file_path for task in asking.scan(row_filter=row_filter).plan_files()}
        assert planned <= {task.file.file_path for task in own.scan().plan_files()}
        assert len(planned) <= most, row_filter
        rows = own.scan(row_filter=row_filter).to_arrow().sort_by(order)
        assert asking.scan(row_filter=row_filter).to_arrow().sort_by(order) == rows
        # It takes a file that comes without a filter for one whose rows all count.
        assert asking.scan(row_filter=row_filter).count() == rows.num_rows
    assert asking.scan(snapshot_id=old).to_arrow().num_rows == 4
    assert asking.scan(row_filter="device = 2", snapshot_id=old, selected_fields=("value",)).to_arrow().num_rows == 2


def test_plans_of_a_table_with_two_partitionings(client: RestCatalog, catalog: str) -> None:
    """A table of PyIceberg's own: each file is planned with the partitioning that it was written in."""
    table = client.create_table("iot.plain", SCHEMA)
    table.append(readings((0, 1, 1.0), (1, 2, 2.0)))
    with table.update_spec() as spec:
        spec.add_identity("device")
    table.append(readings((2, 1, 3.0), (3, 2, 4.0)))
    asking = RestCatalog("timelake", uri=catalog, **{"scan-planning-mode": "server"}).load_table("iot.plain")

    def files(table: Table, row_filter: str) -> set[tuple[str, int, str, int]]:
        tasks = [task.file for task in table.scan(row_filter=row_filter).plan_files()]
        return {(file.file_path, file.spec_id, str(file.partition), file.record_count) for file in tasks}

    assert files(asking, "value > 0") == files(client.load_table("iot.plain"), "value > 0")
    assert len(files(asking, "device = 2")) == 2
    assert asking.scan(row_filter="device = 2").to_arrow()["value"].to_pylist() == [4.0, 2.0]


def test_reads_a_table_that_maintenance_repaired(warehouse: Warehouse) -> None:
    """A machine whose clock was behind made the table's newest version, as Timelake 0.7.0 let it."""
    warehouse.append("iot.readings", "time,device,value\n2024-01-02 00:00:00,2,3.0\n")
    directory = warehouse.path / "iot" / "readings" / "metadata"
    history = StaticTable.from_metadata(versions(directory)[-1].as_uri()).history()
    for ahead_ms in (120_000, 0):
        newest = versions(directory)[-1]
        metadata = json.loads(newest.read_text())
        before = {"timestamp-ms": metadata["last-updated-ms"], "metadata-file": newest.as_uri()}
        metadata["metadata-log"] = [*metadata.get("metadata-log", []), before]
        metadata["last-updated-ms"] = metadata["snapshots"][-1]["timestamp-ms"] + ahead_ms
        (directory / f"v{len(versions(directory)) + 1}.metadata.json").write_text(json.dumps(metadata))
    rows = warehouse.rows(COUNTS)

    warehouse.timelake("maintain", "iot.readings", "--no-compact", "--no-expire")
    table = StaticTable.from_metadata(versions(directory)[-1].as_uri())
    times = [entry.timestamp_ms for entry in table.metadata.metadata_log] + [table.metadata.last_updated_ms]
    assert times == sorted(times)
    found = table.scan().to_arrow().group_by("device").aggregate([("value", "count"), ("value", "sum")])
    assert [tuple(map(str, row.values())) for row in found.sort_by("device").to_pylist()] == rows
    assert warehouse.rows(COUNTS) == rows
    # The rows of each snapshot are still found, by its id and by its time.
    first, second = history
    assert table.history() == history
    for entry, expected in ((first, 4), (second, 5)):
        assert table.scan(snapshot_id=entry.snapshot_id).count() == expected
        found_then = table.snapshot_as_of_timestamp(entry.timestamp_ms)
        assert found_then is not None
        assert found_then.snapshot_id == entry.snapshot_id
    warehouse.timelake("rollback", "iot.readings", str(first.snapshot_id))
    assert StaticTable.from_metadata(versions(directory)[-1].as_uri()).scan().count() == 4
    assert warehouse.rows(COUNTS) != rows


def versions(directory: Path) -> list[Path]:
    """The metadata files of a table, by their number."""
    return sorted(directory.glob("v*.metadata.json"), key=lambda file: int(file.name.split(".")[0][1:]))
