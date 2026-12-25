"""The end-to-end run's plan and its check (``bench/e2e``), with the quick start's handler in place of Lambda."""

from __future__ import annotations

import argparse
import base64
import importlib
import json
import re
from typing import TYPE_CHECKING

import chaos
import handler
import pyarrow as pa
from kinesis import build_of, by_copy, passed, write_context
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
RIGHT = {"missing": 0, "missing_by_key": {}, "more_than_once": 0, "not_sent": 0, "wrong_values": 0}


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
    plan = Plan(1_767_607_200, devices=22, seconds=2)
    rows = [
        {"time": plan.start * 1_000_000, "device_id": "d000000", "temp": 20.0, "humidity": 30},
        {"time": plan.start * 1_000_000, "device_id": "d000000", "temp": 20.0, "humidity": 30},
        {"time": plan.start * 1_000_000, "device_id": "d000001", "temp": 0.0, "humidity": 31},
        {"time": plan.start * 1_000_000, "device_id": "d000029", "temp": 0.0, "humidity": 31},
    ]
    found = plan.check(pa.Table.from_pylist(rows, schema=SCHEMA))
    assert found == {
        "expected": 44,
        "rows": 4,
        "missing": 42,
        "missing_by_key": {"gateway-0": 38, "gateway-20": 4},
        "more_than_once": 1,
        "not_sent": 1,
        "wrong_values": 1,
    }


def test_a_version_two_copies_made_fails_the_run() -> None:
    """The second copy held an old table: its commits reported success and are lost (#256)."""
    commits = [{"copy": c, "rows": 10, "version": v} for c, v in (("a", 2), ("b", 3), ("a", 4), ("b", 4))]
    assert by_copy(commits)["b"] == {"commits": 2, "rows": 20, "first_version": 3, "last_version": 4}
    check = {**RIGHT, "batches_given_up": 0, "unreadable_kept": 0, "unreadable_sent": 0}
    log = {"other_errors": 0, "injected_failures": 1, "duplicate_batches_skipped": 1}
    assert passed(check, {**log, "versions_twice": 0}, failures=True)
    assert not passed(check, {**log, "versions_twice": 1}, failures=True)
    assert not passed({**check, "missing": 1}, {**log, "versions_twice": 0}, failures=True)


def test_what_the_image_is_built_from(tmp_path: Path) -> None:
    """The quick start's own image with the failures added, or with a wheel in place of the release."""
    write_context(tmp_path / "release", None)
    release = (tmp_path / "release" / "Dockerfile").read_text()
    assert "pip install --no-cache-dir timelake boto3" in release
    assert {f.name for f in (tmp_path / "release").iterdir()} == {"Dockerfile", "handler.py", "chaos.py"}

    wheel = tmp_path / "timelake-0.7.0-cp310-abi3-linux_aarch64.whl"
    wheel.touch()
    write_context(tmp_path / "build", wheel)
    build = (tmp_path / "build" / "Dockerfile").read_text()
    assert f"pip install --no-cache-dir /tmp/{wheel.name} boto3" in build
    assert "install --no-cache-dir timelake" not in build
    assert (tmp_path / "build" / wheel.name).exists()


def test_results_name_the_build_but_not_the_account() -> None:
    args = argparse.Namespace(image="123456789012.dkr.ecr.us-east-2.amazonaws.com/timelake-e2e:061e5d8e", wheel=None)
    assert build_of(args) == "image 061e5d8e"


def test_a_copy_can_keep_its_lake(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("TIMELAKE_WAREHOUSE", str(tmp_path))
    monkeypatch.setattr(handler, "lake", handler.lake)  # put back after the test
    monkeypatch.setenv("LAKE", "opened")
    importlib.reload(chaos)
    assert handler.lake() is not handler.lake()
    monkeypatch.setenv("LAKE", "kept")
    importlib.reload(chaos)
    assert handler.lake() is handler.lake()
