"""The Lambda handler, offline: events as AWS documents them, a lake on the local disk, and a stand-in for S3."""

from __future__ import annotations

import base64
import copy
import gzip
import io
import json
import os
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import quote_plus

import handler
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

import timelake

if TYPE_CHECKING:
    from collections.abc import Sequence

EVENTS = Path(__file__).parent / "events"
SCHEMA = pa.schema(
    [
        ("time", pa.timestamp("us", tz="UTC")),
        ("device_id", pa.string()),
        ("temp", pa.float64()),
        ("humidity", pa.int32()),
    ]
)
Event = dict[str, Any]


class FakeS3:
    """The two S3 calls the handler makes, on a dict."""

    def __init__(self) -> None:
        self.objects: dict[str, bytes] = {}
        self.fail = False

    def get_object(self, Bucket: str, Key: str) -> dict[str, io.BytesIO]:  # noqa: N803 (boto3's names)
        return {"Body": io.BytesIO(self.objects[f"{Bucket}/{Key}"])}

    def put_object(self, Bucket: str, Key: str, Body: bytes) -> None:  # noqa: N803 (boto3's names)
        if self.fail:
            msg = "SlowDown"
            raise ConnectionError(msg)
        self.objects[f"{Bucket}/{Key}"] = Body

    def rejected(self) -> list[dict[str, str]]:
        """Every rejected reading or message."""
        kept = [body for key, body in self.objects.items() if key.startswith("lake/rejected/iot.readings/")]
        return [json.loads(line) for body in kept for line in body.splitlines()]


@pytest.fixture
def s3(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> FakeS3:
    """The handler's environment: an empty table ``iot.readings``, and S3."""
    warehouse = str(tmp_path / "warehouse")
    timelake.Lake(warehouse).create_table("iot.readings", SCHEMA, time_column="time", series_key=["device_id"])
    monkeypatch.setenv("TIMELAKE_WAREHOUSE", warehouse)
    monkeypatch.setenv("TIMELAKE_TABLE", "iot.readings")
    monkeypatch.setenv("TIMELAKE_REJECTED", "s3://lake/rejected")
    fake = FakeS3()
    monkeypatch.setattr(handler, "s3", lambda: fake)
    return fake


def event(name: str) -> Event:
    return json.loads((EVENTS / f"{name}.json").read_text())


def kinesis(*bodies: object) -> Event:
    """A Kinesis event of these records: bytes as they are, anything else as JSON."""
    template = event("kinesis")["Records"][0]
    records = []
    for i, body in enumerate(bodies):
        record = copy.deepcopy(template)
        data = body if isinstance(body, bytes) else json.dumps(body).encode()
        sequence = str(int(record["kinesis"]["sequenceNumber"]) + i)
        record["kinesis"].update(data=base64.b64encode(data).decode(), sequenceNumber=sequence)
        record["eventID"] = f"shardId-000000000002:{sequence}"
        records.append(record)
    return {"Records": records}


def reading(second: int = 0, device: str = "pump-1", **values: object) -> dict[str, object]:
    return {"time": f"2026-01-05T10:00:{second:02}Z", "device_id": device, "temp": 61.5, "humidity": 40, **values}


def rows(columns: str = "device_id, temp, humidity") -> list[tuple[object, ...]]:
    """The table's rows, read by a new lake, physical duplicates included."""
    lake = timelake.Lake(str(handler.lake().location), settings={"read_dedup": "false"})
    out = lake.sql(f"SELECT {columns} FROM iot.readings ORDER BY device_id, time")  # noqa: S608 (constant columns)
    return [tuple(r.values()) for r in out.to_pylist()]


def test_kinesis_loads_single_readings_and_lists(s3: FakeS3) -> None:
    handler.ingest_kinesis(event("kinesis"), None)
    assert rows() == [("pump-1", 61.2, 40), ("pump-2", 58.0, 42), ("pump-3", 60.5, 41), ("pump-3", 60.7, 41)]
    assert s3.objects == {}


@pytest.mark.usefixtures("s3")
def test_a_retried_kinesis_batch_loads_nothing_twice() -> None:
    for _ in range(3):
        handler.ingest_kinesis(event("kinesis"), None)
    assert len(rows()) == 4
    assert handler.lake().table("iot.readings").version == 2  # created, appended once


@pytest.mark.usefixtures("s3")
def test_a_batch_split_differently_still_reads_once() -> None:
    """After a resharding or a bisected batch, the same records come under another batch id."""
    whole = event("kinesis")
    handler.ingest_kinesis(whole, None)
    handler.ingest_kinesis({"Records": whole["Records"][1:]}, None)
    assert handler.lake().sql("SELECT count(*) AS n FROM iot.readings").to_pylist() == [{"n": 4}]


def test_unreadable_records_are_kept_and_the_rest_is_loaded(s3: FakeS3, capsys: pytest.CaptureFixture[str]) -> None:
    packed = gzip.compress(b"{}")
    bad = kinesis(reading(0), b'{"time": "2026-01-', packed, "text", reading(1))
    handler.ingest_kinesis(bad, None)
    assert len(rows()) == 2
    truncated, compressed, text = s3.rejected()
    assert truncated["body"] == '{"time": "2026-01-'
    assert truncated["error"].startswith("not JSON")
    assert truncated["source"] == bad["Records"][1]["eventID"]
    assert base64.b64decode(compressed["body_base64"]) == packed
    assert text["error"] == "not a JSON object"
    metric = json.loads(next(line for line in capsys.readouterr().out.splitlines() if "_aws" in line))
    assert (metric["Table"], metric["Rejected"]) == ("iot.readings", 3)
    assert metric["object"].removeprefix("s3://") in s3.objects


def test_only_the_bad_reading_of_a_list_is_rejected(s3: FakeS3) -> None:
    handler.ingest_kinesis(kinesis([reading(0), reading(1, temp="hot"), reading(2)]), None)
    assert len(rows()) == 2
    assert [json.loads(r["body"])["temp"] for r in s3.rejected()] == ["hot"]


def test_one_bad_reading_of_many_is_found_with_few_conversions(s3: FakeS3, monkeypatch: pytest.MonkeyPatch) -> None:
    convert, sizes = handler.convert, []

    def counted(readings: Sequence[object], schema: pa.Schema) -> pa.Table | str:
        sizes.append(len(readings))
        return convert(readings, schema)

    monkeypatch.setattr(handler, "convert", counted)
    readings = [reading(i % 60, f"pump-{i}", temp="hot" if i in {1_234, 7_000} else 1.5) for i in range(10_000)]
    handler.ingest_kinesis(kinesis(readings[:5_000], readings[5_000:]), None)
    assert len(sizes) <= 1 + 2 * 2 * 14  # both halves of at most 14 levels for each
    assert [json.loads(r["body"])["device_id"] for r in s3.rejected()] == ["pump-1234", "pump-7000"]
    assert len(rows()) == 9_998


def test_a_batch_of_only_unreadable_records_commits_nothing(s3: FakeS3) -> None:
    handler.ingest_kinesis(kinesis(b"\xff\xfe", b""), None)
    assert len(s3.rejected()) == 2
    assert handler.lake().table("iot.readings").version == 1


def test_mixed_types_are_converted_without_loss(s3: FakeS3) -> None:
    """Senders write numbers as they like; a value that would change, or whose meaning is unclear, is rejected."""
    good = [
        reading(0, temp=61),
        reading(1, temp="61.25"),
        reading(2, humidity=40.0),
        reading(3, humidity="41"),
        reading(4, temp=None),
        {"time": "2026-01-05T12:00:05+02:00", "device_id": 7},
    ]
    bad = [
        reading(10, humidity=40.5),
        reading(11, temp=True),
        reading(12, temp={"value": 61}),
        reading(13, humidity=2**40),
        reading(0, time=1767607200),
        reading(0, time="2026-01-05T10:00:00"),
        reading(0, time=None),
        reading(14, device=None),  # ty: ignore[invalid-argument-type] (the point of the case)
        {"device_id": "pump-1", "temp": 61.5},
        reading(15, pressure=3),
    ]
    handler.ingest_kinesis(kinesis(*good, *bad), None)
    assert rows() == [
        ("7", None, None),
        ("pump-1", 61.0, 40),
        ("pump-1", 61.25, 40),
        ("pump-1", 61.5, 40),
        ("pump-1", 61.5, 41),
        ("pump-1", None, 40),
    ]
    errors = [r["error"] for r in s3.rejected()]
    assert [json.loads(r["body"]) for r in s3.rejected()] == bad
    assert errors[6:] == ["no time", "no device_id", "no time", "not in the table: pressure"]


@pytest.mark.usefixtures("s3")
def test_a_copy_that_was_idle_while_others_wrote_loses_nothing() -> None:
    """Expiry deletes old metadata files, and Timelake 0.7 takes a table it kept from before that for the newest."""
    first, second = kinesis(reading(0, "idle"), reading(2, "idle"))["Records"]
    handler.ingest_kinesis({"Records": [first]}, None)
    others = timelake.Lake(os.environ["TIMELAKE_WAREHOUSE"]).table("iot.readings")
    data, _ = handler.to_table([("r", reading(1, "others"))], handler.reading_schema(others))
    for _ in range(150):
        others.append(data)
    handler.ingest_kinesis({"Records": [second]}, None)
    readable = timelake.Lake(os.environ["TIMELAKE_WAREHOUSE"]).sql("SELECT device_id FROM iot.readings ORDER BY 1")
    assert readable["device_id"].to_pylist() == ["idle", "idle", "others"]


@pytest.mark.usefixtures("s3")
def test_a_field_only_some_readings_have_is_kept() -> None:
    first = {"time": "2026-01-05T10:00:00Z", "device_id": "pump-1"}
    handler.ingest_kinesis(kinesis(first, reading(1)), None)
    assert rows() == [("pump-1", None, None), ("pump-1", 61.5, 40)]


def test_nothing_is_loaded_until_rejects_are_kept(s3: FakeS3) -> None:
    """If S3 refuses the rejects, the whole batch fails, so the event source sends it again."""
    batch = kinesis(reading(0), b"junk")
    s3.fail = True
    with pytest.raises(ConnectionError):
        handler.ingest_kinesis(batch, None)
    assert rows() == []
    s3.fail = False
    handler.ingest_kinesis(batch, None)
    handler.ingest_kinesis(batch, None)
    assert len(rows()) == 1
    assert len(s3.rejected()) == 1


@pytest.mark.usefixtures("s3")
def test_a_failed_append_fails_the_batch(monkeypatch: pytest.MonkeyPatch) -> None:
    class Unavailable:
        schema = SCHEMA

        def append(self, *_args: object, **_kwargs: object) -> None:
            msg = "gave up"
            raise timelake.ConflictError(msg)

    monkeypatch.setattr(handler, "table", Unavailable)
    with pytest.raises(timelake.ConflictError):
        handler.ingest_kinesis(event("kinesis"), None)


def test_sqs_messages_in_another_grouping_read_once(s3: FakeS3) -> None:
    batch = event("sqs")
    batch["Records"].append({**batch["Records"][0], "messageId": "bad", "body": "oops"})
    handler.ingest_sqs(batch, None)
    handler.ingest_sqs({"Records": batch["Records"][:1]}, None)
    assert handler.lake().sql("SELECT count(*) AS n FROM iot.readings").to_pylist() == [{"n": 2}]
    assert [(r["source"], r["body"]) for r in s3.rejected()] == [("bad", "oops")]


def test_a_group_of_sqs_messages_replaces_no_rejects_of_another(s3: FakeS3) -> None:
    one = event("sqs")["Records"][0]
    batch = [{**one, "messageId": name, "body": f"oops {name}"} for name in ("a", "b")]
    for records in (batch, batch, batch[:1]):
        handler.ingest_sqs({"Records": records}, None)
    assert sorted(r["body"] for r in s3.rejected()) == ["oops a", "oops a", "oops b"]


def upload(s3: FakeS3, key: str, body: bytes) -> Event:
    """The event S3 sends for a new object, whose key it URL-encodes."""
    s3.objects[f"landing/{key}"] = body
    notice = event("s3")
    notice["Records"][0]["s3"]["object"]["key"] = quote_plus(key)
    return notice


def test_s3_files_load_once(s3: FakeS3) -> None:
    parquet = io.BytesIO()
    pq.write_table(
        pa.Table.from_pylist([{"device_id": "p", "temp": 2.0}]).append_column(
            "time", pa.array([1767607200000000], pa.timestamp("us", tz="UTC"))
        ),
        parquet,
    )
    files = {
        "gateway 1/2026-01-05T10:00.csv": b"time,device_id,temp,humidity\n2026-01-05T10:00:00Z,007,1.5,40\n",
        "firehose/a+b.jsonl": b"".join(json.dumps(reading(i, "j")).encode() + b"\n" for i in range(2)) + b"{oops\n",
        "gateway-2/x.parquet": parquet.getvalue(),
    }
    for _ in range(2):
        for key, body in files.items():
            handler.ingest_s3(upload(s3, key, body), None)
    assert [r[0] for r in rows()] == ["007", "j", "j", "p"]
    assert [r["source"] for r in s3.rejected()] == ["s3://landing/firehose/a+b.jsonl line 3"]


def test_a_file_that_does_not_fit_is_named(s3: FakeS3) -> None:
    bad = b"time,device_id,temp,humidity\n2026-01-05T10:00:00Z,c,warm,40\n"
    handler.ingest_s3(upload(s3, "a.csv", bad), None)
    handler.ingest_s3(upload(s3, "b.parquet", b"not parquet"), None)
    assert rows() == []
    assert [r["source"] for r in s3.rejected()] == ["s3://landing/a.csv", "s3://landing/b.parquet"]


@pytest.mark.usefixtures("s3")
def test_maintain_covers_every_table(capsys: pytest.CaptureFixture[str]) -> None:
    handler.ingest_kinesis(event("kinesis"), None)
    capsys.readouterr()
    handler.maintain({}, None)
    assert capsys.readouterr().out.startswith("iot.readings")
    assert len(rows()) == 4
