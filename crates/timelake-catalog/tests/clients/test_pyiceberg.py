"""PyIceberg on a Timelake warehouse, through the catalog."""

from __future__ import annotations

from typing import TYPE_CHECKING

import pytest
from conftest import TOKEN
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.exceptions import NoSuchTableError, UnauthorizedError

if TYPE_CHECKING:
    from conftest import Warehouse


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
