"""Timelake on AWS Lambda: append from S3, Kinesis, or SQS; maintain the tables; check recent data.

A reading that can't be loaded isn't dropped: it goes to ``TIMELAKE_REJECTED`` with the reason, and the rest of its
batch is loaded.
"""

from __future__ import annotations

import base64
import datetime as dt
import functools
import hashlib
import io
import json
import os
import time
from typing import TYPE_CHECKING, Any
from urllib.parse import unquote_plus, urlsplit

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from pyarrow import csv

import timelake

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

Event = dict[str, Any]
Reject = dict[str, str]


# With Timelake 0.7 and older, open the lake again in every call, don't keep it while the function is warm: a lake kept
# through a pause can take its old version of a table for the newest one, and what it then appends is lost. This makes
# that unlikely, not impossible: https://github.com/polythings/timelake/issues/256. Newer versions check every commit.
# There, ``@functools.cache`` on this function saves a warm function the loading of the table, and
# ``storage_options={"timelake_background_writes": "off"}`` finishes each commit's version hint before Lambda stops the
# function. 0.7 and older refuse that option.
def lake() -> timelake.Lake:
    """The lake at ``TIMELAKE_WAREHOUSE``."""
    return timelake.Lake(os.environ["TIMELAKE_WAREHOUSE"])


def table() -> timelake.Table:
    """The table the ingest functions append to (``TIMELAKE_TABLE``)."""
    return lake().table(os.environ["TIMELAKE_TABLE"])


@functools.cache
def s3() -> Any:  # noqa: ANN401 (boto3 clients have no static type)
    """The S3 client."""
    return boto3.client("s3")


def ingest_s3(event: Event, _context: object) -> None:
    """Appends each uploaded file: Parquet, CSV, or JSON lines as Firehose writes them."""
    for record in event["Records"]:
        bucket = record["s3"]["bucket"]["name"]
        key = unquote_plus(record["s3"]["object"]["key"])
        body = s3().get_object(Bucket=bucket, Key=key)["Body"].read()
        # The object key is the batch id: a redelivered event loads nothing twice.
        if key.endswith((".parquet", ".csv")):
            load_file(key, body, source=f"s3://{bucket}/{key}")
        else:
            lines = enumerate(body.splitlines(), start=1)
            load_messages(((f"s3://{bucket}/{key} line {n}", line) for n, line in lines if line.strip()), key, key)


def ingest_kinesis(event: Event, _context: object) -> None:
    """Appends a batch of one shard's records."""
    records = event["Records"]
    # The shard and the sequence numbers name the batch: a retried batch loads nothing twice.
    batch_id = f"{records[0]['eventID']}-{records[-1]['kinesis']['sequenceNumber']}"
    load_messages(((r["eventID"], base64.b64decode(r["kinesis"]["data"])) for r in records), batch_id, batch_id)


def ingest_sqs(event: Event, _context: object) -> None:
    """Appends a batch of messages."""
    records = event["Records"]
    # SQS regroups messages when it redelivers them, so a batch has no stable id. Deduplication
    # keeps one row per device and time instead. Rejects are named after all of the messages, so that another group
    # with the same first message doesn't replace them.
    messages = ((r["messageId"], r["body"].encode()) for r in records)
    ids = hashlib.sha256("".join(r["messageId"] for r in records).encode())
    load_messages(messages, name=f"sqs-{ids.hexdigest()}", batch_id=None)


def maintain(_event: Event, _context: object) -> None:
    """Runs maintenance on every table."""
    current = lake()
    for name in current.tables():
        print(name, current.table(name).maintain())


def check(_event: Event, _context: object) -> None:
    """Alerts on pumps running hot over the last 10 minutes and on pumps silent for 15."""
    current = lake()
    hot = current.sql("""
        SELECT device_id, avg(temp) AS avg_temp, max(temp) AS max_temp
        FROM iot.readings
        WHERE time > now() - INTERVAL '10 minutes'
        GROUP BY device_id
        HAVING avg(temp) > 80
    """).to_pylist()
    now = dt.datetime.now(dt.timezone.utc)
    latest = current.latest("iot.readings").to_pylist()
    silent = [r["device_id"] for r in latest if now - r["time"] > dt.timedelta(minutes=15)]
    print({"hot": hot, "silent": silent})
    if hot or silent:
        boto3.client("sns").publish(
            TopicArn=os.environ["ALERT_TOPIC"],
            Subject="Timelake check",
            Message=json.dumps({"hot": hot, "silent": silent}, default=str, indent=2),
        )


def load_file(key: str, body: bytes, source: str) -> None:
    """Appends a Parquet or CSV file as one commit. One that doesn't fit the table is rejected as a whole."""
    into = table()
    try:
        if key.endswith(".parquet"):
            data = pq.read_table(io.BytesIO(body))
        else:  # in the table's types: guessed ones would turn the device id "007" into 7
            types = csv.ConvertOptions(column_types=reading_schema(into))
            data = csv.read_csv(io.BytesIO(body), convert_options=types)
        report(key, into.append(data, batch_id=key))
    except (pa.ArrowException, ValueError) as e:
        keep_rejected([{"source": source, "error": str(e)}], name=key)


def load_messages(messages: Iterable[tuple[str, bytes]], name: str, batch_id: str | None) -> None:
    """Appends the readings in ``messages`` (source, JSON) as one commit and keeps what can't be read."""
    into = table()
    readings, rejected = read_messages(messages)
    data, unfit = to_table(readings, reading_schema(into))
    rejected += unfit
    # Before the append: if this fails, the batch is retried, so nothing is lost.
    if rejected:
        keep_rejected(rejected, name)
    if data.num_rows:
        report(name, into.append(data, batch_id=batch_id))


def read_messages(messages: Iterable[tuple[str, bytes]]) -> tuple[list[tuple[str, Any]], list[Reject]]:
    """The readings in JSON messages, each one reading or a list of them, and the messages that aren't JSON."""
    readings: list[tuple[str, Any]] = []
    rejected: list[Reject] = []
    for source, body in messages:
        try:
            message = json.loads(body)
        except ValueError as e:
            # Not UTF-8, such as compressed or aggregated records: kept as base64.
            text = {"body": body.decode()} if is_utf8(body) else {"body_base64": base64.b64encode(body).decode()}
            rejected.append({"source": source, "error": f"not JSON: {e}", **text})
            continue
        readings += [(source, r) for r in (message if isinstance(message, list) else [message])]
    return readings, rejected


def is_utf8(body: bytes) -> bool:
    """Whether ``body`` is text."""
    try:
        body.decode()
    except UnicodeDecodeError:
        return False
    return True


def reading_schema(into: timelake.Table) -> pa.Schema:
    """The table's columns that readings carry: all but the insertion time, which Timelake fills in."""
    return pa.schema([f for f in into.schema if f.name != "_ingest_ts"])


def to_table(readings: Sequence[tuple[str, Any]], schema: pa.Schema) -> tuple[pa.Table, list[Reject]]:
    """The readings as Arrow data in the table's types, and the ones that don't fit, each with the reason."""
    data = convert([r for _, r in readings], schema)
    if isinstance(data, pa.Table):
        return data, []
    if len(readings) == 1:
        [(source, reading)] = readings
        return schema.empty_table(), [{"source": source, "error": data, "body": json.dumps(reading)}]
    # Halves find the few that don't fit without converting each one on its own.
    middle = len(readings) // 2
    first, unfit = to_table(readings[:middle], schema)
    second, others = to_table(readings[middle:], schema)
    return pa.concat_tables([first, second]), unfit + others


def convert(readings: Sequence[Any], schema: pa.Schema) -> pa.Table | str:
    """The readings as Arrow data, or why one of them doesn't fit."""
    names = set(schema.names)
    for reading in readings:
        if not isinstance(reading, dict):
            return "not a JSON object"
        if unknown := reading.keys() - names:
            return f"not in the table: {', '.join(sorted(unknown))}"
    try:
        columns = [column([r.get(f.name) for r in readings], f) for f in schema]
    except (pa.ArrowException, ValueError, TypeError, OverflowError) as e:
        return str(e)
    return pa.Table.from_arrays(columns, schema=schema)


def column(values: list[Any], field: pa.Field) -> pa.Array:
    """One column in the table's type. Numbers may come as text or the other way round, if no digit is lost."""
    # Every row needs its time and its series: without them it can't be found or deduplicated.
    if None in values and field.name in REQUIRED:
        msg = f"no {field.name}"
        raise ValueError(msg)
    if pa.types.is_timestamp(field.type):  # ISO 8601 text with a zone; a bare number could be any unit
        return pa.array(values, pa.string()).cast(field.type)
    kinds = {type(v) for v in values if v is not None}
    if bool in kinds and not pa.types.is_boolean(field.type):
        msg = f"{field.name}: true or false instead of {field.type}"
        raise TypeError(msg)
    if kinds == {int, float} and pa.types.is_floating(field.type):
        return pa.array(values, field.type)
    if len(kinds) <= 1:
        return pa.array(values).cast(field.type)  # an error if a value doesn't fit
    return pa.concat_arrays([pa.array([v]).cast(field.type) for v in values])


REQUIRED = ("time", "device_id")
"""The table's time column and series key."""


def keep_rejected(rejected: list[Reject], name: str) -> None:
    """Writes rejected input to ``TIMELAKE_REJECTED`` as JSON lines; a retried batch replaces its own object."""
    url = urlsplit(os.environ["TIMELAKE_REJECTED"])
    key = f"{url.path.strip('/')}/{os.environ['TIMELAKE_TABLE']}/{name}.jsonl"
    s3().put_object(Bucket=url.netloc, Key=key, Body="\n".join(json.dumps(r) for r in rejected).encode())
    # CloudWatch turns this log line into the metric Timelake/Rejected, to set an alarm on.
    metric = {"Namespace": "Timelake", "Dimensions": [["Table"]], "Metrics": [{"Name": "Rejected", "Unit": "Count"}]}
    line = {
        "_aws": {"Timestamp": int(time.time() * 1000), "CloudWatchMetrics": [metric]},
        "Table": os.environ["TIMELAKE_TABLE"],
        "Rejected": len(rejected),
        "object": f"s3://{url.netloc}/{key}",
        "first": rejected[0]["error"],
    }
    print(json.dumps(line))


def report(name: str, result: timelake.AppendResult) -> None:
    """Logs one append as a line of JSON."""
    print(json.dumps({"batch": name, **result}))
