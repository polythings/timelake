"""The end-to-end run's plan and its check (``bench/e2e``), with the quick start's handler in place of Lambda."""

from __future__ import annotations

import base64
import json
import re
from typing import TYPE_CHECKING

import handler
import pyarrow as pa
from plant import Plan

import timelake

if TYPE_CHECKING:
    from pathlib import Path

    import pytest

SCHEMA = pa.schema(
    [
        ("time", pa.timestamp("us", tz="UTC")),
        ("device_id", pa.string()),
        ("temp", pa.float64()),
        ("humidity", pa.int32()),
    ]
)
QUERY = "SELECT device_id, time, temp, humidity FROM iot.readings"
RIGHT = {"missing": 0, "more_than_once": 0, "not_sent": 0, "wrong_values": 0}


def test_the_plan_arrives_through_the_handler(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """What the run sends is what its check expects, resent and unreadable records included."""
    lake = timelake.Lake(str(tmp_path))
    lake.create_table("iot.readings", SCHEMA, time_column="time", series_key=["device_id"])
    kept: list[handler.Reject] = []
    monkeypatch.setattr(handler, "table", lambda: lake.table("iot.readings"))
    monkeypatch.setattr(handler, "keep_rejected", lambda rejected, _name: kept.extend(rejected))

    plan = Plan(1_767_607_200, devices=45, seconds=40, resend=0.2, unreadable=0.2)
    sequence = 0
    for batch in plan.batches():
        records = []
        for r in batch:
            sequence += 1
            data = base64.b64encode(r.data).decode()
            records.append({"eventID": f"s:{sequence}", "kinesis": {"sequenceNumber": str(sequence), "data": data}})
        if records:
            handler.ingest_kinesis({"Records": records}, None)

    assert plan.check(lake.sql(QUERY)) == {"expected": 1800, "rows": 1800, **RIGHT}
    assert len(plan.bad) > 8
    assert len(kept) == len(plan.bad)
    assert set(re.findall(r"junk-\d+-\d+", json.dumps(kept))) <= set(plan.bad)


def test_the_check_finds_what_is_wrong() -> None:
    plan = Plan(1_767_607_200, devices=2, seconds=2)
    rows = [
        {"time": plan.start * 1_000_000, "device_id": "d000000", "temp": 20.0, "humidity": 30},
        {"time": plan.start * 1_000_000, "device_id": "d000000", "temp": 20.0, "humidity": 30},
        {"time": plan.start * 1_000_000, "device_id": "d000001", "temp": 0.0, "humidity": 31},
        {"time": plan.start * 1_000_000, "device_id": "d000009", "temp": 0.0, "humidity": 31},
    ]
    found = plan.check(pa.Table.from_pylist(rows, schema=SCHEMA))
    assert found == {"expected": 4, "rows": 4, "missing": 2, "more_than_once": 1, "not_sent": 1, "wrong_values": 1}
