"""Is it cheaper to collect new rows in a landing table, and move them to the long-term table once (#611, #88)?

An experiment with ordinary tables and the public Python API: nothing of it is in the engine. Made-up devices send
readings, some of them late. Each ``Option`` is a way to store them: straight into the long-term table, in batches of
some size, or by way of landing tables. A landing table takes the rows of one delay (such as 15 minutes). Then its rows
are moved with one append, whose batch number says how far the long-term table is, and it is dropped.

``python -m timebench.landing sim`` replays a day as fast as it goes and counts requests, bytes, and rows, ``live``
queries the tables on S3 while a writer goes on in real time, ``kills`` stops the move at each of its requests and at
random, and ``report`` prints the tables of a result file.
"""

from __future__ import annotations

import argparse
import contextlib
import functools
import io
import itertools
import json
import os
import random
import signal
import subprocess
import sys
import tempfile
import time
from concurrent.futures import ProcessPoolExecutor, ThreadPoolExecutor, as_completed
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, Literal

import duckdb
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq

import timelake
from timebench.cost import PRICES
from timebench.s3_memory import BUCKET as MEMORY_BUCKET
from timebench.s3_memory import Bucket, Fate, Gate, Request, Server

if TYPE_CHECKING:
    from collections.abc import Callable, Generator, Iterable, Iterator, Mapping, Sequence

MINUTE, HOUR, DAY = 60, 3600, 86400
DEVICES = 10_000
START = 1_796_083_200
"""The first event time: 2026-12-01T00:00:00Z, in seconds."""
HISTORY = 18 * HOUR
"""Loaded in bulk before the measured day begins, so that it begins at 18:00 and has a midnight in it."""
MAX_DELAY = 6 * HOUR
BLOCK = 300
"""Seconds of readings that are made at once."""
LONG = "readings"
INPUT = "landing"
"""The name of the landing tables as a numbered input of the long-term table."""
PIECES = 100
"""Numbers per landing table: one that is large is moved in several appends."""
PIECE_ROWS = 20_000_000
COLUMNS = "device, time, temperature, vibration, battery"
SCHEMA = pa.schema(
    [
        ("device", pa.string()),
        ("time", pa.timestamp("us", tz="UTC")),
        ("temperature", pa.float64()),
        ("vibration", pa.float64()),
        ("battery", pa.float64()),
    ]
)


@dataclass(frozen=True)
class Stream:
    """Readings per second, and how late they come.

    Most come after a network delay (30 s in the median, 90% within 5 minutes). A share comes up to 6 hours late,
    evenly spread, from some of the devices.
    """

    name: str
    rate: int
    late: float
    late_devices: float


def stream(name: str, rate: int) -> Stream:
    """``few-late``: 2% late, from 5% of the devices. ``many-late``: 20%, from all."""
    late, devices = {"few-late": (0.02, 0.05), "many-late": (0.20, 1.0)}[name]
    return Stream(name, rate, late, devices)


class Readings:
    """The rows of a stream in the order they arrive. The same for every option, from any time on."""

    def __init__(self, of: Stream, begin: float) -> None:
        self.stream = of
        self.block = max(0, int((begin - MAX_DELAY - START) // BLOCK))
        """The next block of event times to make."""
        self.waiting: dict[int, list[np.ndarray]] = {}
        """Rows (arrival, device, time) by the block of time they arrive in."""
        self.sorted = np.empty((0, 3))
        self.names = pa.array([f"device-{i:05d}" for i in range(DEVICES)])
        self.take(begin)

    def _make(self) -> None:
        """Makes the readings of the next block of event times."""
        rng = np.random.default_rng([611, self.stream.rate, self.block])
        n = self.stream.rate * BLOCK
        interval = DEVICES / self.stream.rate
        order = np.arange(n)
        device = order % DEVICES
        # each device at its own offset, to the millisecond
        at = START + self.block * BLOCK + (order // DEVICES) * interval + np.round(device * interval / DEVICES, 3)
        at += np.round(rng.random(n) / 2, 3)  # devices don't send on the millisecond
        delay = np.minimum(30 * np.exp(rng.normal(0, 1.8, n)), MAX_DELAY)
        every = round(1 / self.stream.late_devices)
        late = (device % every == 0) & (rng.random(n) < self.stream.late * every)
        delay = np.where(late, rng.uniform(0, MAX_DELAY, n), delay)
        rows = np.column_stack([at + delay, device, at])
        arrives = ((rows[:, 0] - START) // BLOCK).astype(np.int64)
        by_block = np.argsort(arrives, kind="stable")
        rows, arrives = rows[by_block], arrives[by_block]
        cuts = np.flatnonzero(np.diff(arrives)) + 1
        for part in np.split(rows, cuts):
            self.waiting.setdefault(int((part[0, 0] - START) // BLOCK), []).append(part)
        self.block += 1

    def take(self, until: float) -> pa.Table:
        """The rows that arrive before ``until`` and weren't taken yet."""
        while START + self.block * BLOCK < until:
            self._make()
        due = [b for b in self.waiting if START + b * BLOCK < until]
        if due:
            rows = np.concatenate([self.sorted, *(part for b in sorted(due) for part in self.waiting.pop(b))])
            self.sorted = rows[np.argsort(rows[:, 0], kind="stable")]
        n = int(np.searchsorted(self.sorted[:, 0], until))
        rows, self.sorted = self.sorted[:n], self.sorted[n:]
        return self._table(rows)

    def _table(self, rows: np.ndarray) -> pa.Table:
        device, at = rows[:, 1], rows[:, 2]
        noise = np.modf(np.abs(np.sin(device * 12.9898 + (at - START) * 78.233) * 43758.5453))[0]
        columns = [
            self.names.take(pa.array(device.astype(np.int32))),
            pa.array(np.round(at * 1e6).astype("datetime64[us]"), pa.timestamp("us")).cast(SCHEMA.field("time").type),
            pa.array(np.round(20 + 8 * np.sin(2 * np.pi * (at / DAY + device / DEVICES)) + noise, 1)),
            pa.array(np.round(0.5 + noise / 5, 3)),
            pa.array(np.round(100 - (at - START) / DAY - device % 7, 1)),
        ]
        return pa.table(columns, schema=SCHEMA)


@dataclass(frozen=True)
class Option:
    """A way to store the stream."""

    name: str
    batch: int = 5
    """Seconds of rows per commit."""
    delay: int | None = None
    """How long rows stay in a landing table. None: they go straight into the long-term table."""
    landing: Literal["series", "plain", "objects", "rolling"] = "series"
    """``series``: day partitions, sorted, with a last-value index. ``plain``: no partitions, as they arrive.
    ``objects``: no table, a Parquet file per batch. ``rolling``: the same, and each file also has the batches before it
    of the same minute, and the newest row of each device (``Roller``)."""
    landing_merge: int = 24
    """Merge the landing table's files once so many of a size are there. 0: never."""
    hourly: bool = False
    """Maintenance of the long-term table once an hour instead of after appends."""
    properties: Mapping[str, str] = field(default_factory=dict)
    """Of the long-term table."""


ROLLED = 12
"""Batches in a full ``rolling`` object: a minute of them."""
COLD = {"compact-cold-after": "8h"}
OPTIONS = [
    Option("direct-5s"),
    Option("direct-5s-hourly", hourly=True),
    Option("direct-5s-cold8h", properties=COLD),
    Option("direct-1s", batch=1),
    Option("direct-10s", batch=10),
    Option("direct-60s", batch=60),
    Option("direct-60s-cold8h", batch=60, properties=COLD),
    Option("direct-300s", batch=300),
    Option("direct-900s", batch=900),
    Option("landing-1m", delay=MINUTE),
    Option("landing-15m", delay=15 * MINUTE),
    Option("landing-1h", delay=HOUR),
    Option("landing-1d", delay=DAY),
    Option("landing-1h-plain", delay=HOUR, landing="plain", landing_merge=0),
    Option("landing-1h-unmerged", delay=HOUR, landing_merge=0),
    Option("landing-1h-60s", batch=60, delay=HOUR),
    Option("landing-1h-cold8h", delay=HOUR, properties=COLD),
    Option("objects-15m", delay=15 * MINUTE, landing="objects"),
    Option("objects-1h", delay=HOUR, landing="objects"),
    Option("objects-1m-cold8h", delay=MINUTE, landing="objects", properties=COLD),
    Option("objects-5m-cold8h", delay=5 * MINUTE, landing="objects", properties=COLD),
    Option("objects-15m-cold8h", delay=15 * MINUTE, landing="objects", properties=COLD),
    Option("objects-1h-cold8h", delay=HOUR, landing="objects", properties=COLD),
    Option("rolling-5m-cold8h", delay=5 * MINUTE, landing="rolling", properties=COLD),
    Option("rolling-15m-cold8h", delay=15 * MINUTE, landing="rolling", properties=COLD),
    Option("rolling-1h-cold8h", delay=HOUR, landing="rolling", properties=COLD),
]
LIVE = ("direct-5s", "direct-5s-hourly", "direct-60s", "landing-15m", "landing-1h", "landing-1d", "objects-1h")
BY_NAME = {o.name: o for o in OPTIONS}
KINDS = ("get", "head", "list", "put", "delete", "bytes_read", "bytes_written")


@dataclass
class Place:
    """Where the tables of one option are: a lake, and the same place for objects that are no table."""

    root: str
    options: dict[str, str]

    def lake(self, **options: str) -> timelake.Lake:
        """Opens the lake, with nothing in its caches."""
        return timelake.Lake(self.root, storage_options={**self.options, **options})

    @property
    def bucket_and_prefix(self) -> tuple[str, str]:
        """The bucket, and the folder in it."""
        bucket, _, prefix = self.root.removeprefix("s3://").partition("/")
        return bucket, prefix

    @functools.cached_property
    def client(self) -> Any:  # noqa: ANN401 (boto3 makes its clients at run time)
        """An S3 client for the same store."""
        return s3_client(self.options)


def s3_client(options: Mapping[str, str]) -> Any:  # noqa: ANN401 (boto3 makes its clients at run time)
    """An S3 client from storage options; without any, for the machine's own AWS role."""
    import boto3
    from botocore.config import Config

    config = Config(max_pool_connections=32, retries={"max_attempts": 8, "mode": "standard"})
    if "aws_endpoint" not in options:
        return boto3.client("s3", region_name="us-east-2", config=config)
    return boto3.client(
        "s3",
        endpoint_url=options["aws_endpoint"],
        aws_access_key_id=options["aws_access_key_id"],
        aws_secret_access_key=options["aws_secret_access_key"],
        region_name=options["aws_region"],
        config=config,
    )


def counts(lake: timelake.Lake) -> dict[str, int]:
    """The requests that a lake has sent, by kind, with those its commits still send in the background."""
    timelake.flush()
    stats: Mapping[str, Any] = lake.request_stats()
    return {k: int(stats[k]) for k in KINDS}


class Meter:
    """Adds up what each kind of step takes: requests, rows and bytes written, and time."""

    def __init__(self) -> None:
        self.steps: dict[str, dict[str, float]] = {}
        self.weight = 1.0
        """How many steps the next ones stand for."""

    def add(self, kind: str, **values: float) -> None:
        """Adds to a kind of step."""
        total = self.steps.setdefault(kind, {})
        for name, value in values.items():
            total[name] = total.get(name, 0) + value * self.weight

    @contextlib.contextmanager
    def step(self, kind: str, lake: timelake.Lake | None) -> Generator[dict[str, float]]:
        """Measures one step. What the caller puts in the dict is added too."""
        before = counts(lake) if lake else {}
        extra: dict[str, float] = {}
        wall, cpu = time.perf_counter(), time.process_time()
        yield extra
        wall = time.perf_counter() - wall  # before the wait for background writes, which a caller doesn't wait for
        after = counts(lake) if lake else {}
        cpu = time.process_time() - cpu
        self.add(kind, n=1, wall=wall, cpu=cpu, **{k: after[k] - before[k] for k in after}, **extra)
        self.steps[kind]["longest"] = max(self.steps[kind].get("longest", 0), wall)


def patiently(step: Callable[[], object]) -> None:
    """Does a step again while the store refuses, as one on a busy machine does. Every step here is safe to repeat.

    The requests of what failed aren't counted.
    """
    for wait in range(5, 100, 5):
        if done_or_refused(step):
            return
        time.sleep(wait)
    step()


def done_or_refused(step: Callable[[], object]) -> bool:
    """Does a step, and says whether it worked. False: the store has refused a request."""
    try:
        step()
    except RuntimeError as e:
        if "ServiceUnavailable" not in str(e):
            raise
        print("the store refused:", str(e)[:100], flush=True)
        return False
    return True


def written(done: timelake.AppendResult) -> dict[str, float]:
    """Rows that an append and the maintenance in it wrote."""
    out: dict[str, float] = {"rows": done["rows"], "rows_written": done["rows"], "merged": 0}
    if "maintenance" in done:
        out["merged"] = done["maintenance"]["rows_rewritten"] - done["maintenance"]["duplicates_removed"]
    out["rows_written"] += out["merged"]
    if "maintenance_error" in done:
        raise RuntimeError(done["maintenance_error"])
    return out


def landing_name(n: int) -> str:
    """The n-th landing table."""
    return f"landing_{n:06d}"


def sql_time(seconds: float) -> str:
    """A time in SQL."""
    return f"to_timestamp_micros({round(seconds * 1e6)})"


class Store:
    """The tables of one option, and the steps that write to them."""

    def __init__(self, option: Option, place: Place, rate: int, meter: Meter) -> None:
        self.option, self.place, self.meter = option, place, meter
        self.lake = place.lake()
        """The writer's, open all the time."""
        self.delay = option.delay or 0
        self.pieces = -(-rate * self.delay // PIECE_ROWS) if option.delay else 1
        self.current: tuple[int, timelake.Table | None] = (-1, None)

    def create(self) -> None:
        """Creates the long-term table."""
        self.long = self.lake.create_table(
            LONG,
            SCHEMA,
            time_column="time",
            series_key=["device"],
            # A day runs in minutes here: files that wait an hour for running queries would only fill the disk.
            properties={"expired-file-retention": "off", **self.option.properties},
        )

    @functools.cached_property
    def roller(self) -> Roller:
        """What makes ``rolling`` objects."""
        return Roller(self.place, ROLLED)

    def number(self, now: float) -> int:
        """Which landing table takes the rows that arrive at a time."""
        return int((now - START) // self.delay)

    def land(self, rows: pa.Table, n: int, batch: int) -> None:
        """Appends rows to a landing table, creating it first if it's new."""
        if self.option.landing in OBJECTS:
            with self.meter.step("append", None) as extra:
                rolling = self.option.landing == "rolling"
                data = self.roller.add(rows, batch) if rolling else parquet(rows)
                if data is None:
                    raise ValueError(f"batch {batch} was sent twice")
                bucket, _ = self.place.bucket_and_prefix
                self.place.client.put_object(Bucket=bucket, Key=object_key(self.place, batch), Body=data)
                extra.update(put=1, bytes_written=len(data), rows=rows.num_rows, rows_written=rows.num_rows)
            return
        if self.current[0] != n:
            series = self.option.landing == "series"
            with self.meter.step("create", self.lake):
                table = self.lake.create_table(
                    landing_name(n),
                    SCHEMA,
                    time_column="time" if series else None,
                    series_key=["device"] if series else None,
                    dedup=False,
                    properties={
                        "auto-maintain": "true" if self.option.landing_merge else "false",
                        "compact-min-files": str(self.option.landing_merge or 8),
                        "compact-cold-after": "off",
                        "expired-file-retention": "off",
                    },
                )
            self.current = (n, table)
        _, table = self.current
        if table is None:
            raise ValueError("no landing table is open")
        with self.meter.step("append", self.lake) as extra:
            extra.update(written(table.append(rows, batch_id=f"batch-{batch}")))

    def append(self, rows: pa.Table, now: float, batch: int) -> None:
        """Stores a batch that arrived just before ``now``."""
        if self.option.delay:
            self.land(rows, self.number(now - 1e-3), batch)
            return
        with self.meter.step("append", self.lake) as extra:
            extra.update(written(self.long.append(rows, batch_id=f"batch-{batch}", maintain=not self.option.hourly)))

    def move(self, n: int) -> None:
        """Moves a landing table's rows, in a process that begins with empty caches, as a function on a timer does."""
        lake = self.place.lake()
        with self.meter.step("move", None) as extra:
            if self.option.landing in OBJECTS:
                extra.update(move_objects(self.place, lake, ROLLED if self.option.landing == "rolling" else 1))
            else:
                start = START + n * self.delay
                for done in move(lake, n, piece_starts(start, self.delay, self.pieces)):
                    for name, value in written(done).items():
                        extra[name] = extra.get(name, 0) + value
            for name, value in counts(lake).items():
                extra[name] = extra.get(name, 0) + value

    def maintain(self, kind: str) -> None:
        """Maintains the long-term table from a new process."""
        lake = self.place.lake()
        with self.meter.step(kind, None) as extra:
            done = lake.table(LONG).maintain()
            merged = done["rows_rewritten"] - done["duplicates_removed"]
            extra.update({"merged": merged, "rows_written": merged, **counts(lake)})


def object_key(place: Place, batch: int) -> str:
    """Where a batch lands. Sent again, it takes the same place."""
    return f"{place.bucket_and_prefix[1]}/objects/{batch:08d}.parquet"


def batch_of(key: str) -> int:
    """The number of the batch in an object."""
    return int(Path(key).stem)


OBJECTS = ("objects", "rolling")
"""Ways to land rows without a table."""


def parquet(*groups: pa.Table) -> bytes:
    """Rows as a file, with a row group per table."""
    data = io.BytesIO()
    with pq.ParquetWriter(data, SCHEMA, compression="zstd") as writer:
        for group in groups:
            writer.write_table(group, row_group_size=max(1, group.num_rows))
    return data.getvalue()


def newest_rows(rows: pa.Table) -> pa.Table:
    """The newest row of each device."""
    device = rows["device"].combine_chunks().dictionary_encode().indices.to_numpy()
    order = np.lexsort((rows["time"].cast(pa.int64()).to_numpy(), device))
    last = np.append(device[order][1:] != device[order][:-1], True)
    return rows.take(pa.array(order[last]))


class Roller:
    """Makes objects of which a reader needs few.

    Each has two row groups: the rows of its batch and of those before it in the same block, and the newest row of each
    device in all batches so far. So the last object of a block replaces the others of that block, and the very last
    one answers for the newest rows. An object depends only on its batch and the object before it, which makes a batch
    that is sent again, or by a new process, the same object.
    """

    def __init__(self, place: Place, block: int) -> None:
        self.place, self.block = place, block
        self.last: int | None = None
        self.rows = self.newest = SCHEMA.empty_table()

    def add(self, rows: pa.Table, batch: int) -> bytes | None:
        """The object for a batch, or None for one that is sent again and has been moved already."""
        if batch and self.last != batch - 1 and not self._load(batch - 1):
            return None
        if batch % self.block == 0:
            self.rows = SCHEMA.empty_table()
        self.rows = pa.concat_tables([self.rows, rows])
        self.newest = newest_rows(pa.concat_tables([self.newest, rows]))
        self.last = batch
        return parquet(self.rows, self.newest)

    def _load(self, batch: int) -> bool:
        """Goes on after an object that is stored. One that has gone was moved, with all others of its block.

        False if the next batch is of the same block, so it was moved as well.
        """
        self.last = None
        bucket, _ = self.place.bucket_and_prefix
        client = self.place.client
        try:
            body = client.get_object(Bucket=bucket, Key=object_key(self.place, batch))["Body"].read()
        except client.exceptions.NoSuchKey:
            self.rows = self.newest = SCHEMA.empty_table()
            return (batch + 1) % self.block == 0
        self.rows, self.newest = (read_group(body, group) for group in (0, 1))
        return True


def read_group(body: bytes, group: int) -> pa.Table:
    """A row group of an object."""
    return pq.ParquetFile(io.BytesIO(body)).read_row_group(group).cast(SCHEMA)


@dataclass(frozen=True)
class Tail:
    """The batches that are in objects, and not in the long-term table yet."""

    rows: pa.Table
    last: int
    """The number of the last batch."""
    requests: dict[str, int]


def read_objects(place: Place, known: int, block: int = 1, *, newest: bool = False, full: bool = False) -> Tail:
    """Reads the batches after number ``known``. One writer numbers them, and sends the next when one is stored.

    With ``block``, they were made by a ``Roller`` with blocks of this size. ``newest`` asks for the newest row of each
    device only, which is in the last object. ``full`` leaves out a block that isn't full yet.
    """
    bucket, prefix = place.bucket_and_prefix
    pages = place.client.get_paginator("list_objects_v2").paginate(
        Bucket=bucket, Prefix=f"{prefix}/objects/", StartAfter=object_key(place, known)
    )
    listed = [page.get("Contents", []) for page in pages]
    found = [batch_of(o["Key"]) for page in listed for o in page]
    if found != list(range(known + 1, known + 1 + len(found))):
        raise ValueError(f"batches are missing after {known}")
    last = known + len(found)
    if full:
        last = (last + 1) // block * block - 1
    wanted = [n for n in found if n == last or (n < last and (n + 1) % block == 0 and not newest)]

    def one(n: int) -> bytes:
        return place.client.get_object(Bucket=bucket, Key=object_key(place, n))["Body"].read()

    with ThreadPoolExecutor(32) as pool:
        bodies = list(pool.map(one, wanted))
    rows = pa.concat_tables([read_group(body, int(newest)) for body in bodies] or [SCHEMA.empty_table()])
    requests = {"list": len(listed), "get": len(wanted), "bytes_read": sum(map(len, bodies))}
    return Tail(rows, last, requests)


def last_moved(lake: timelake.Lake) -> int:
    """The number of the last batch from an object in the long-term table, or -1."""
    long = lake.table(LONG)
    long.refresh()
    number = long.batch_number(INPUT)
    return -1 if number is None else number


def move_objects(place: Place, lake: timelake.Lake, block: int = 1) -> dict[str, float]:
    """Moves all batches that are there with one append, and deletes their objects. Safe to repeat.

    The number of the last one is in the commit with the rows. A batch that arrives meanwhile has a higher number, so it
    stays for the next move. Returns what the move took.
    """
    tail = read_objects(place, last_moved(lake), block, full=True)
    took: dict[str, float] = {**tail.requests}
    if tail.requests["get"]:
        done = lake.table(LONG).append(tail.rows, batch_id=f"{INPUT}-{tail.last}", batch_number=(INPUT, tail.last))
        took |= written(done)
    bucket, prefix = place.bucket_and_prefix
    keys = [key for key, _ in keys_of(place.client, bucket, f"{prefix}/objects")]
    took["list"] += 1 + len(keys) // 1000
    for part in itertools.batched([key for key in keys if batch_of(key) <= tail.last], 1000):
        place.client.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": key} for key in part]})
    return took


def piece_starts(start: float, delay: float, pieces: int) -> list[float]:
    """The first event time of each piece of a landing table. The first piece has all earlier rows as well."""
    return [start + k * delay / pieces for k in range(pieces)]


def move(lake: timelake.Lake, n: int, starts: Sequence[float]) -> Iterator[timelake.AppendResult]:
    """Moves a landing table into the long-term table, a piece per append, and drops it. Safe to repeat.

    The number of the last piece is in the same commit as its rows. So a run after a crash knows what is there.
    """
    long = lake.table(LONG)
    known = long.batch_number(INPUT)
    for k, start in enumerate(starts):
        number = n * PIECES + k
        if known is not None and number <= known:
            continue
        conditions = [f"time >= {sql_time(start)}"] * (k > 0)
        conditions += [f"time < {sql_time(end)}" for end in starts[k + 1 : k + 2]]
        where = f"WHERE {' AND '.join(conditions)}" if conditions else ""
        rows = lake.sql(f"SELECT * FROM {landing_name(n)} {where}")
        yield long.append(rows, batch_id=f"{INPUT}-{number}", batch_number=(INPUT, number))
    lake.drop_table(landing_name(n))


SAMPLED = 2 * MINUTE
"""See ``sampled``."""


def sampled(option: Option, now: float) -> tuple[float, float]:
    """How many steps those at ``now`` stand for (0: they are left out), and until when.

    From an hour after midnight until late rows for the day before stop coming, an append with the default settings
    rewrites that whole day, every time. A few of these say what all cost. So for options with an append at least every
    minute, only the first minutes of these hours are replayed, and count for the whole hour.
    """
    hour, into = divmod(now - START, HOUR)
    often = not option.hourly and "compact-cold-after" not in option.properties
    if not (often and (option.delay or option.batch) <= MINUTE and hour % 24 in range(1, 6)):
        return 1.0, now
    if into < SAMPLED:
        return HOUR / SAMPLED, now
    return 0.0, now - into + HOUR


def simulate(
    option: Option, of: Stream, place: Place, hours: float, probe: tuple[float, Callable[[], None]] | None
) -> dict[str, Any]:
    """Replays a day of the stream. ``probe`` is called that many seconds into it."""
    meter = Meter()
    store = Store(option, place, of.rate, meter)
    store.create()
    begin = START + HISTORY
    readings = Readings(of, START)
    began = time.perf_counter()
    for i in range(HISTORY // HOUR):
        rows = readings.take(START + (i + 1) * HOUR)
        patiently(functools.partial(store.long.append, rows, batch_id=f"history-{i}", maintain=False))
    patiently(store.long.maintain)
    history = store.long.info()["rows"]
    loaded = time.perf_counter() - began
    end = begin + hours * HOUR
    total, looked, files_peak = history, 0.0, 0
    now, batch = float(begin), 0
    while now < end:
        meter.weight, until = sampled(option, now)
        if not meter.weight:
            now = min(until, end)
            rows = readings.take(now)
            total += rows.num_rows
            left_out = functools.partial(store.lake.table(LONG).append, rows, batch_id=f"left-out-{now}")
            patiently(functools.partial(left_out, maintain=False))
            continue
        now += option.batch
        rows = readings.take(now)
        total += rows.num_rows
        patiently(functools.partial(store.append, rows, now, batch))
        batch += 1
        if option.delay and (now - START) % option.delay == 0 and now != end:
            patiently(functools.partial(store.move, store.number(now) - 1))
        if option.hourly and (now - START) % HOUR == 0:
            patiently(functools.partial(store.maintain, "hourly"))
        if now - looked >= 10 * MINUTE:
            looked = now
            files_peak = max(files_peak, place.lake().table(LONG).info()["files"])
        if probe and now == begin + probe[0]:
            probe[1]()
    if option.delay and meter.weight:
        patiently(
            functools.partial(store.move, store.number(end - 1e-3))
        )  # a table for a day begins at midnight, and the measured day at 18:00
    meter.weight = 1
    patiently(functools.partial(store.maintain, "final"))
    info = place.lake().table(LONG).info()
    return {
        "option": option.name,
        "settings": asdict(option),
        "stream": asdict(of),
        "hours": hours,
        "history_rows": history,
        "history_s": loaded,
        "steps": meter.steps,
        "files_peak": files_peak,
        "end": {"files": info["files"], "bytes": info["bytes"], "rows": info["rows"]},
        "complete": info["rows"] == total,
        "answer": fingerprint(place.lake()),
        "seconds": time.perf_counter() - began,
    }


def fingerprint(lake: timelake.Lake) -> list[Any]:
    """Counts and sums over the table: equal for all options that store the same rows."""
    answer = lake.sql(
        f"SELECT count(*), count(DISTINCT device), CAST(sum(round(temperature * 10)) AS BIGINT), "
        f"CAST(sum(round(vibration * 1000)) AS BIGINT), CAST(max(time) AS VARCHAR) FROM {LONG}"
    )
    return [column[0].as_py() for column in answer.columns]


# Copies of the tables in the middle of the day, for `live`.


def keys_of(client: Any, bucket: str, prefix: str) -> list[tuple[str, int]]:  # noqa: ANN401 (a boto3 client)
    """The objects under a prefix, with their sizes."""
    pages = client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=f"{prefix}/")
    return [(o["Key"], o["Size"]) for page in pages for o in page.get("Contents", [])]


def copy_objects(source: Place, to_bucket: str, to_prefix: str) -> dict[str, float]:
    """Copies all objects of a place to the machine's own S3, under another prefix or the same."""
    began = time.perf_counter()
    bucket, prefix = source.bucket_and_prefix
    target = s3_client({})
    keys = keys_of(source.client, bucket, prefix)

    def one(key: str) -> None:
        body = source.client.get_object(Bucket=bucket, Key=key)["Body"].read()
        target.put_object(Bucket=to_bucket, Key=to_prefix + key.removeprefix(prefix), Body=body)

    with ThreadPoolExecutor(8) as pool:
        list(pool.map(one, [key for key, _ in keys]))
    return {"objects": len(keys), "bytes": sum(size for _, size in keys), "seconds": time.perf_counter() - began}


def delete_prefix(client: Any, bucket: str, prefix: str) -> int:  # noqa: ANN401 (a boto3 client)
    """Deletes every object under a prefix, and says how many are left."""
    for part in itertools.batched([key for key, _ in keys_of(client, bucket, prefix)], 1000):
        client.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": key} for key in part]})
    return len(keys_of(client, bucket, prefix))


LOCAL = {
    "aws_endpoint": "http://localhost:9000",
    "aws_access_key_id": "testkey",
    "aws_secret_access_key": "testsecret",
    "aws_region": "us-east-1",
    "aws_allow_http": "true",
}
"""RustFS on the build machine."""


def one_simulation(name: str, args: argparse.Namespace) -> dict[str, Any]:
    """One option in a process of its own."""
    option, of = BY_NAME[name], stream(args.stream, args.rate)
    folder = f"{args.prefix}/{of.name}-{of.rate}/{option.name}"
    place = Place(f"s3://{args.bucket}/{folder}", LOCAL)
    delete_prefix(place.client, args.bucket, folder)
    copied: dict[str, float] = {}

    def copy() -> None:
        if args.copy_to and name in args.copy.split(","):
            copied.update(copy_objects(place, args.copy_to, folder))

    # The 1-second batches take the longest, so they have a day of their own length.
    hours = min(args.hours, args.short_hours) if option.batch < 5 else args.hours
    probe = (args.probe * MINUTE, copy) if args.probe is not None else None
    result = {**simulate(option, of, place, hours, probe), "probe_minutes": args.probe, "copied": copied}
    delete_prefix(place.client, args.bucket, folder)
    return result


def run_simulations(args: argparse.Namespace) -> None:
    """Runs the options side by side: the counts don't depend on speed."""
    names = args.options.split(",") if args.options else [o.name for o in OPTIONS]
    failed = 0
    with ProcessPoolExecutor(args.jobs, max_tasks_per_child=1) as pool, args.out.open("a") as out:
        futures = {pool.submit(one_simulation, name, args): name for name in names}
        for future in as_completed(futures):
            name = futures[future]
            try:
                result = future.result()
            except Exception as e:  # noqa: BLE001 (the other options go on)
                failed += 1
                print(name, "FAILED", type(e).__name__, e, flush=True)
                continue
            out.write(json.dumps({"kind": "sim", **result}) + "\n")
            out.flush()
            print(name, f"{result['seconds']:.0f}s", "complete" if result["complete"] else "WRONG", flush=True)
            print("  ", json.dumps(result["steps"]), result["end"], result["answer"], flush=True)
    sys.exit(failed)


# Queries while a writer goes on, on S3.

DIRECT_PORT, SHARED_PORT = 29100, 29200
PROXIED = {
    "aws_endpoint": f"http://localhost:{DIRECT_PORT}",
    "aws_access_key_id": "benchkey",
    "aws_secret_access_key": "benchsecret123",
    "aws_region": "us-east-1",
    "aws_allow_http": "true",
}
"""S3 through the proxy, under the bucket name that the copied tables have in their metadata."""
QUERIES = ("latest", "latest-all", "hour", "day", "rollup")
CACHES = ("cold", "disk", "shared", "kept")
"""``cold``: a new process with nothing in its caches. ``disk``: a new one on a machine whose disk cache others have
filled. ``shared``: a new one that reads through the cache that all share. ``kept``: one that stays open. The new ones
are new ``Lake`` objects here, whose caches are empty: the start of Python isn't in the times."""


def query_sql(query: str, parts: Sequence[str], now: float, device: str, *, split: bool) -> str:
    """The SQL of a query over one or more tables that hold a part each.

    With ``split``, each part is asked for its newest rows, which its last-value index answers. Without, the parts are
    one view, as a user would write it.
    """
    table = parts[0] if len(parts) == 1 else f"({' UNION ALL '.join(f'SELECT {COLUMNS} FROM {p}' for p in parts)}) AS v"
    newest = f"WHERE device = '{device}' ORDER BY time DESC LIMIT 1"
    row_number = "ROW_NUMBER() OVER (PARTITION BY device ORDER BY time DESC) AS rn"
    if split and len(parts) > 1 and query == "latest":
        each = " UNION ALL ".join(f"(SELECT {COLUMNS} FROM {p} {newest})" for p in parts)
        return f"SELECT * FROM ({each}) AS v ORDER BY time DESC LIMIT 1"
    if split and len(parts) > 1 and query == "latest-all":
        each = " UNION ALL ".join(
            f"SELECT {COLUMNS} FROM (SELECT {COLUMNS}, {row_number} FROM {p}) AS t WHERE rn = 1" for p in parts
        )
        table = f"({each}) AS v"
    day = f"time >= {sql_time(now - DAY)}"
    return {
        "latest": f"SELECT {COLUMNS} FROM {table} {newest}",
        "latest-all": f"SELECT {COLUMNS} FROM (SELECT {COLUMNS}, {row_number} FROM {table}) AS t WHERE rn = 1",
        "hour": f"SELECT time, temperature FROM {table} WHERE device = '{device}' "
        f"AND time >= {sql_time(now - HOUR)} ORDER BY time",
        "day": f"SELECT device, count(*) AS n, min(temperature) AS lo, max(temperature) AS hi, avg(vibration) AS mean "
        f"FROM {table} WHERE {day} GROUP BY device",
        "rollup": f"SELECT time_bucket(INTERVAL '1 hour', time) AS hour, avg(temperature) AS mean "
        f"FROM {table} WHERE {day} GROUP BY 1 ORDER BY 1",
    }[query]


@dataclass(frozen=True)
class Live:
    """One option's tables on S3 in the middle of the day, and how long to go on with them."""

    option: Option
    stream: Stream
    place: Place
    shared: Place
    """The same tables through the shared cache."""
    present: float
    """The time of the stream at which the copy was made."""
    seconds: float


def write_live(live: Live, ready: Any, go: Any, results: Any) -> None:  # noqa: ANN401 (multiprocessing's own types)
    """Goes on with the stream at its own speed, in a process of its own."""
    option, meter = live.option, Meter()
    store = Store(option, live.place, live.stream.rate, meter)
    store.long = store.lake.table(LONG)
    first = int((live.present - START - HISTORY) / option.batch)
    if option.delay and option.landing not in OBJECTS:
        n = store.number(live.present + 1e-3)
        store.current = (n, store.lake.table(landing_name(n)))
    readings = Readings(live.stream, live.present)
    batches = [readings.take(live.present + (i + 1) * option.batch) for i in range(int(live.seconds / option.batch))]
    walls = []
    ready.set()
    go.wait()
    began = time.time()
    for i, rows in enumerate(batches):
        time.sleep(max(0.0, began + (i + 1) * option.batch - time.time()))
        start = time.perf_counter()
        store.append(rows, live.present + (i + 1) * option.batch, first + i)
        walls.append(time.perf_counter() - start)
    results.put({"steps": meter.steps, "walls": walls})


class Reader:
    """Asks the queries of an option's tables, with each kind of cache."""

    def __init__(self, live: Live, cache_dir: str) -> None:
        self.live, self.cache_dir = live, cache_dir
        self.kept = live.place.lake()
        self.random = random.Random(88)  # noqa: S311 (which devices are asked for)
        self.records: list[dict[str, Any]] = []
        self.rows: list[pa.Table] = []
        """Of the objects that the kept reader has read."""
        self.next = 0
        """The number of the batch that it has to ask for."""

    def tail(self, cache: str, known: int) -> tuple[pa.Table, int]:
        """The rows that are still in objects, and the requests for them.

        A new reader has to list them and read each. One that stays open keeps what it has read, and asks for the next
        number until there is none.
        """
        if cache != "kept" or not self.rows:
            tail = read_objects(self.live.shared if cache == "shared" else self.live.place, known)
            if cache == "kept":
                self.rows, self.next = [tail.rows], tail.last + 1
            return tail.rows, tail.requests["list"] + tail.requests["get"]
        place, first = self.live.place, self.next
        bucket, _ = place.bucket_and_prefix
        while True:
            try:
                found = place.client.get_object(Bucket=bucket, Key=object_key(place, self.next))
            except place.client.exceptions.NoSuchKey:
                break
            self.rows.append(pq.read_table(io.BytesIO(found["Body"].read())))
            self.next += 1
        return pa.concat_tables(self.rows), self.next - first + 1

    def rolled(self, cache: str, known: int, *, newest: bool) -> tuple[pa.Table, int]:
        """As ``tail``, for objects of a ``Roller``: one that stays open keeps the full blocks."""
        place = self.live.shared if cache == "shared" else self.live.place
        if cache != "kept" or newest:
            # from the last full block on: its last object may be the newest
            after = max(known, self.next - 2) if cache == "kept" else known
            tail = read_objects(place, after, ROLLED, newest=newest)
            return tail.rows, tail.requests["list"] + tail.requests["get"]
        tail = read_objects(place, self.next - 1 if self.rows else known, ROLLED)
        rows = pa.concat_tables([*self.rows, tail.rows])
        full = (tail.last + 1) // ROLLED * ROLLED
        if full > self.next:
            done = read_objects(place, self.next - 1 if self.rows else known, ROLLED, full=True)
            self.rows.append(done.rows)
            self.next = full
            return rows, sum(t.requests[k] for t in (tail, done) for k in ("list", "get"))
        return rows, tail.requests["list"] + tail.requests["get"]

    def open(self, cache: str) -> timelake.Lake:
        """The lake as a reader with this cache finds it."""
        if cache == "kept":
            return self.kept
        if cache == "shared":
            return self.live.shared.lake()
        if cache == "disk":
            return self.live.place.lake(timelake_cache="disk", timelake_cache_dir=self.cache_dir)
        return self.live.place.lake()

    def ask(self, query: str, cache: str, view: str, now: float) -> None:
        """One query, timed from opening the lake to its answer in memory."""
        device = f"device-{self.random.randrange(DEVICES):05d}"
        before = counts(self.kept) if cache == "kept" else dict.fromkeys(KINDS, 0)
        start = time.perf_counter()
        lake = self.open(cache)
        parts, rows, requests = [LONG], None, 0
        option = self.live.option
        if view != "long":
            if option.delay is None:
                raise ValueError(f"{option.name} has one table")
            known = lake.table(LONG).batch_number(INPUT)  # where the seam is
            n = int((now - START) // option.delay)
            if option.landing == "rolling":
                rows, requests = self.rolled(cache, -1 if known is None else known, newest=query.startswith("latest"))
            elif option.landing == "objects":
                rows, requests = self.tail(cache, -1 if known is None else known)
            else:
                parts.append(landing_name(n))
        answer = lake.sql(query_sql(query, parts, now, device, split=view == "both"))
        if rows is not None:  # the same question to the rows in memory; to join two small answers takes no time
            tail_sql = query_sql(query, ["tail"], now, device, split=False)
            memory = duckdb.connect()
            memory.register("tail", rows)
            memory.execute(tail_sql.replace("to_timestamp_micros", "make_timestamptz")).to_arrow_table()
        wall = time.perf_counter() - start
        after = counts(lake)
        requests += sum(after[k] - before[k] for k in ("get", "head", "list"))
        self.records.append(
            {
                "query": query,
                "cache": cache,
                "view": view,
                "wall": wall,
                "requests": requests,
                "bytes_read": after["bytes_read"] - before["bytes_read"],
                "rows": answer.num_rows,
            }
        )

    def age(self) -> float:
        """Seconds since the append of the newest row that a kept reader sees."""
        tables = [LONG]
        option = self.live.option
        if option.delay and option.landing == "series":
            tables = [landing_name(int((self.live.present + 1 - START) // option.delay))]
        since = sql_time(self.live.present - HOUR)
        newest = self.kept.sql(f"SELECT CAST(max(_ingest_ts) AS BIGINT) FROM {tables[0]} WHERE time >= {since}")
        return time.time() - newest[0][0].as_py() / 1e6


def run_live(live: Live, cache_dir: str) -> dict[str, Any]:
    """Writes and reads at the same time, then moves what is in the landing table, or maintains."""
    import multiprocessing

    context = multiprocessing.get_context("spawn")
    ready, go, results = context.Event(), context.Event(), context.Queue()
    writer = context.Process(target=write_live, args=(live, ready, go, results))
    writer.start()
    while not ready.wait(1):
        if not writer.is_alive():
            raise RuntimeError("the writer has ended before it began")
    reader = Reader(live, cache_dir)
    option = live.option
    views = ("long", "both", "view") if option.delay else ("long",)
    if option.landing in OBJECTS:
        views = ("both",)
    todo = [
        (query, cache, view)
        for query in QUERIES
        for view in views
        if view != "view" or query.startswith("latest")
        for cache in CACHES
    ]
    ages = []
    for query, cache, view in todo:  # fills the caches; not counted
        if cache != "cold":
            reader.ask(query, cache, view, live.present)
    reader.records.clear()
    go.set()
    began = time.time()
    rounds = 0
    while time.time() - began < live.seconds:
        for query, cache, view in todo:
            if time.time() - began > live.seconds and rounds:
                break
            reader.ask(query, cache, view, live.present + time.time() - began)
        rounds += 1
        if option.landing not in OBJECTS:
            ages.append(reader.age())
    wrote = results.get(timeout=300)
    writer.join()
    meter = Meter()
    store = Store(option, live.place, live.stream.rate, meter)
    if option.delay:
        store.move(store.number(live.present + 1e-3))
    else:
        store.maintain("hourly" if option.hourly else "final")
    return {
        "option": option.name,
        "stream": asdict(live.stream),
        "seconds": live.seconds,
        "rounds": rounds,
        "queries": reader.records,
        "ages": ages,
        "writes": wrote,
        "after": meter.steps,
    }


@contextlib.contextmanager
def proxies(program: str, bucket: str, client_bucket: str) -> Generator[None]:
    """Two proxies to S3 on this machine: one that only counts, and one with the shared cache."""
    running = []
    try:
        for port, more in ((DIRECT_PORT, []), (SHARED_PORT, ["-cache-mib", "3072"])):
            listen = ["-listen", f":{port}", "-admin", f":{port + 1}"]
            running.append(
                subprocess.Popen(
                    [program, "-ttfb", "0", "-aws-bucket", bucket, "-bucket", client_bucket, *listen, *more]
                )
            )
        time.sleep(1)
        yield
    finally:
        for process in running:
            process.terminate()


def run_lives(args: argparse.Namespace) -> None:
    """Runs the options one after the other, on the copies that ``sim --copy-to`` left."""
    of = stream(args.stream, args.rate)
    with proxies(args.proxy, args.s3_bucket, args.bucket), args.out.open("a") as out:
        for name in args.options.split(","):
            root = f"s3://{args.bucket}/{args.prefix}/{of.name}-{of.rate}/{name}"
            shared = {**PROXIED, "aws_endpoint": f"http://localhost:{SHARED_PORT}"}
            present = START + HISTORY + args.probe * MINUTE
            live = Live(BY_NAME[name], of, Place(root, PROXIED), Place(root, shared), present, args.seconds)
            with tempfile.TemporaryDirectory() as cache_dir:
                result = run_live(live, cache_dir)
            out.write(json.dumps({"kind": "live", **result}) + "\n")
            out.flush()
            print(name, result["rounds"], "rounds", json.dumps(result["after"]), flush=True)
            for (query, view), group in itertools.groupby(
                sorted(result["queries"], key=lambda r: (QUERIES.index(r["query"]), r["view"])),
                key=lambda r: (r["query"], r["view"]),
            ):
                found = list(group)
                medians = {c: [r["wall"] * 1000 for r in found if r["cache"] == c] for c in CACHES}
                print(f"  {query:11}{view:6}", {c: round(float(np.median(w))) for c, w in medians.items() if w})


def run_delete(args: argparse.Namespace) -> None:
    """Deletes the copies on S3 and says what is left of them."""
    left = delete_prefix(s3_client({}), args.s3_bucket, args.prefix)
    print(f"{left} objects left under s3://{args.s3_bucket}/{args.prefix}")
    sys.exit(left > 0)


# Kills: the move, and a writer and a move side by side.

KILL_ROWS = 40
KILL_BATCHES = 6
"""Per landing table."""
KILL_DELAY = 60.0
KILL_ROLLED = 3
KILL_PIECES = 2


def kill_rows(batch: int) -> pa.Table:
    """A batch of numbered rows, one in ten of them from the table before."""
    index = np.arange(batch * KILL_ROWS, (batch + 1) * KILL_ROWS)
    at = START + index * (KILL_DELAY / KILL_BATCHES / KILL_ROWS)
    at = np.where(index % 10 == 3, at - KILL_DELAY, at)
    return pa.table(
        [
            pa.array([f"device-{i % 7}" for i in index]),
            pa.array(np.round(at * 1e6).astype("datetime64[us]"), pa.timestamp("us")).cast(SCHEMA.field("time").type),
            pa.array(index.astype(float)),
            pa.array(index.astype(float)),
            pa.array(index.astype(float)),
        ],
        schema=SCHEMA,
    )


def kill_starts(n: int) -> list[float]:
    """The pieces in which a landing table is moved."""
    return piece_starts(START + n * KILL_DELAY, KILL_DELAY, KILL_PIECES)


def landing_numbers(lake: timelake.Lake) -> list[int]:
    """The landing tables that are there, the oldest first."""
    return sorted(int(name.rsplit("_", 1)[1]) for name in lake.tables() if ".landing_" in name)


def moved_all_of(number: int | None, n: int) -> bool:
    """Whether the long-term table has all rows of a landing table, by its last batch number."""
    return number is not None and number >= n * PIECES + KILL_PIECES - 1


def seam_sql(number: int | None, tables: Sequence[int]) -> str:
    """All rows: the long-term table's, and those of the landing tables that it doesn't have yet."""
    parts = [f"SELECT battery FROM {LONG}"]
    for n in tables:
        where = ""
        if number is not None and number // PIECES == n:  # some of its pieces are in the long-term table
            where = f" WHERE time >= {sql_time(kill_starts(n)[number % PIECES + 1])}"
        parts.append(f"SELECT battery FROM {landing_name(n)}{where}")
    return " UNION ALL ".join(parts)


def read_seam(place: Place, landing: str) -> list[int]:
    """The numbers of all rows, read as one table while others write and move.

    The public API can't read two tables at versions of one moment. So this reads the seam before and after the query,
    and asks again if the move has gone on in between.
    """
    from botocore.exceptions import ClientError

    lake = fresh(place)
    while True:
        long = lake.table(LONG)
        long.refresh()
        number = long.batch_number(INPUT)
        try:
            if landing in OBJECTS:
                tail = read_objects(place, -1 if number is None else number, KILL_ROLLED if landing == "rolling" else 1)
                parts = [lake.sql(seam_sql(number, [])), tail.rows.select(["battery"])]
                found = pa.concat_tables([part.cast(pa.schema([("battery", pa.float64())])) for part in parts])
                if landing == "rolling" and not newest_right(place, lake, -1 if number is None else number, tail):
                    return [-1]
            else:
                rest = [n for n in landing_numbers(lake) if not moved_all_of(number, n)]
                found = lake.sql(seam_sql(number, rest))
        except (
            RuntimeError,
            KeyError,
            ValueError,
            ClientError,
        ):  # what was in the landing table has been moved meanwhile
            time.sleep(0.01)
            continue
        long.refresh()
        if long.batch_number(INPUT) == number:
            return sorted(int(i) for i in found["battery"].to_pylist())


def newest_right(place: Place, lake: timelake.Lake, known: int, tail: Tail) -> bool:
    """Whether the last object says the newest time of each device as the rows themselves do."""
    said = read_objects(place, known, KILL_ROLLED, newest=True)
    if said.last != tail.last:  # another batch came in between
        return True
    stored = lake.sql(f"SELECT device, max(time) AS time FROM {LONG} GROUP BY device")

    def newest(rows: pa.Table) -> dict[str, Any]:
        both = [*zip(*(stored[c].to_pylist() for c in ("device", "time")), strict=True)]
        both += zip(*(rows[c].to_pylist() for c in ("device", "time")), strict=True)
        return dict(sorted(both))

    return newest(said.rows) == newest(tail.rows)


def fresh(place: Place) -> timelake.Lake:
    """A lake that always looks for the newest version."""
    return timelake.Lake(place.root, storage_options=place.options, settings={"version_check_interval": "0s"})


def open_landing(lake: timelake.Lake, n: int) -> timelake.Table | None:
    """The landing table for a batch, or None if its rows have been moved already."""
    long = lake.table(LONG)
    while True:
        try:
            return lake.table(landing_name(n))
        except KeyError:
            long.refresh()
            if moved_all_of(long.batch_number(INPUT), n):
                return None
        with contextlib.suppress(FileExistsError):
            return lake.create_table(landing_name(n), SCHEMA, time_column="time", series_key=["device"], dedup=False)


def land_table(lake: timelake.Lake, batch: int) -> None:
    """Appends a batch to its landing table, unless its rows have been moved already."""
    while True:
        table = open_landing(lake, batch // KILL_BATCHES)
        try:
            if table:
                table.append(kill_rows(batch), batch_id=f"batch-{batch}")
        except (timelake.ConflictError, RuntimeError, KeyError):  # moved and dropped meanwhile, or not known
            time.sleep(0.01)
        else:
            return


def land_object(place: Place, batch: int, roller: Roller | None) -> None:
    """Writes a batch as an object. It doesn't look whether the batch has been moved already."""
    bucket, _ = place.bucket_and_prefix
    rows = kill_rows(batch)
    data = roller.add(rows, batch) if roller else parquet(rows)
    if data is not None:
        place.client.put_object(Bucket=bucket, Key=object_key(place, batch), Body=data)


def child_write(place: Place, landing: str, checkpoint: Path, batches: int) -> None:
    """Appends numbered batches from the checkpoint on, as the reader of a stream does. Some are sent twice."""
    lake = fresh(place)
    roller = Roller(place, KILL_ROLLED) if landing == "rolling" else None
    for batch in range(int(checkpoint.read_text()), batches):
        for again in (batch, batch - 1)[: 2 if batch % 4 == 3 else 1]:
            if landing in OBJECTS:
                land_object(place, again, roller)
            else:
                land_table(lake, again)
        new = checkpoint.with_suffix(".new")
        new.write_text(str(batch + 1))
        new.replace(checkpoint)
    if landing not in OBJECTS:
        open_landing(lake, batches // KILL_BATCHES)  # the next one: so the last one is full


def child_move(place: Place, landing: str, batches: int) -> None:
    """Moves each landing table once the next one is there, or whatever objects are there, also beside a writer."""
    lake = fresh(place)
    if landing in OBJECTS:
        while True:
            move_objects(place, lake, KILL_ROLLED if landing == "rolling" else 1)
            if last_moved(lake) == batches - 1:
                return
    long = lake.table(LONG)
    known = long.batch_number(INPUT)
    # The drop of the last table may have been cut short.
    there = [known // PIECES] if known is not None and moved_all_of(known, known // PIECES) else []
    while True:
        for n in there:
            for _ in move(lake, n, kill_starts(n)):
                pass
        if moved_all_of(lake.table(LONG).batch_number(INPUT), batches // KILL_BATCHES - 1):
            return
        there = landing_numbers(lake)[:-1][:1]
        if not there:
            time.sleep(0.02)


def run_child(args: argparse.Namespace) -> None:
    """The writer or the mover, as a process that can be killed."""
    place = Place(args.root, json.loads(args.options))
    if args.role == "write":
        child_write(place, args.landing, args.checkpoint, args.batches)
    else:
        child_move(place, args.landing, args.batches)


@dataclass(frozen=True)
class Trial:
    """Kills on one way to land rows."""

    landing: Literal["series", "objects", "rolling"]
    folder: Path
    batches: int

    @property
    def checkpoint(self) -> Path:
        """How many batches the writer knows to be stored."""
        return self.folder / "checkpoint"

    @property
    def everything(self) -> list[int]:
        """The numbers of all rows."""
        return list(range(self.batches * KILL_ROWS))

    def place(self, server: Server) -> Place:
        """The lake on a server in memory."""
        return Place(f"s3://{MEMORY_BUCKET}/lake", server.options())

    def begin(self, server: Server) -> None:
        """An empty long-term table, and a writer that has done nothing."""
        self.checkpoint.write_text("0")
        lake = self.place(server).lake()
        lake.create_table(LONG, SCHEMA, time_column="time", series_key=["device"])

    def child(self, role: str, server: Server) -> subprocess.Popen[bytes]:
        """Starts a writer or a mover."""
        place = self.place(server)
        command = [sys.executable, "-m", "timebench.landing", "child", role, "--root", place.root]
        command += ["--options", json.dumps(place.options), "--landing", self.landing]
        command += ["--checkpoint", str(self.checkpoint), "--batches", str(self.batches)]
        return subprocess.Popen(command, stderr=subprocess.PIPE)

    def right(self, server: Server) -> bool:
        """Whether the table is whole at the end: also in its files, where a row that was moved twice counts twice."""
        place = self.place(server)
        stored = place.lake().table(LONG).info()["rows"]
        return read_seam(place, self.landing) == self.everything and stored == len(self.everything)


def kill(process: subprocess.Popen[bytes]) -> None:
    """Ends a process at once, as when its machine goes away."""
    with contextlib.suppress(ProcessLookupError):
        os.kill(process.pid, signal.SIGKILL)
    process.communicate()


def finished(process: subprocess.Popen[bytes]) -> None:
    """Waits for a process that nobody kills."""
    _, stderr = process.communicate(timeout=120)
    if process.returncode:
        raise RuntimeError(stderr.decode()[-2000:])


def cut_at(at: int, fate: Fate) -> Callable[[Request], Fate]:
    """A rule that serves the requests before the ``at``-th, gives that one a fate, and holds all after it."""
    stopped = False

    def rule(request: Request) -> Fate:
        nonlocal stopped
        if stopped:
            return Fate.HOLD
        stopped = request.number == at
        return fate if stopped else Fate.SERVE

    return rule


def kill_at_each_request(trial: Trial, requests: Iterable[int] | None = None) -> dict[str, int]:
    """Moves a table again and again, and ends the process at its first request, its second, and so on.

    Each request is once served only after the process has ended, and once stored without an answer.
    """
    bucket, gate = Bucket(), Gate()
    held, free = Server(bucket, gate), Server(bucket)
    trial.begin(free)
    child_write(trial.place(free), trial.landing, trial.checkpoint, trial.batches)
    state = dict(bucket.objects)
    outcome = {"orders": 0, "wrong": 0}
    for fate in (Fate.HOLD, Fate.LOSE):
        for at in requests or itertools.count(1):
            bucket.restore(state)
            gate.reset(cut_at(at, fate))
            process = trial.child("move", held)
            while not gate.reached.wait(0.01) and process.poll() is None:
                pass
            met = gate.met
            kill(process)
            gate.reset()
            if met is None:
                break
            half = read_seam(trial.place(free), trial.landing)
            finished(trial.child("move", free))
            outcome["orders"] += 1
            if half != trial.everything or not trial.right(free):
                outcome["wrong"] += 1
                print("WRONG", fate, at, met, len(half), len(trial.everything), flush=True)
    held.close()
    free.close()
    return outcome


def kill_at_random(trial: Trial, kills: int, seed: int) -> dict[str, int]:
    """A writer and a mover side by side, one of them killed every moment, and a reader that never sees a wrong row."""
    chance = random.Random(seed)  # noqa: S311 (when to kill)
    server = Server(Bucket())
    trial.begin(server)
    running = {role: trial.child(role, server) for role in ("write", "move")}
    outcome = {"kills": 0, "reads": 0, "wrong": 0}
    ends = time.monotonic() + chance.uniform(1, 3)
    while outcome["kills"] < kills and running:
        known = int(trial.checkpoint.read_text()) * KILL_ROWS
        rows = read_seam(trial.place(server), trial.landing)
        outcome["reads"] += 1
        if rows != list(range(len(rows))) or len(rows) < known:
            outcome["wrong"] += 1
            print("WRONG", len(rows), len(set(rows)), known, flush=True)
        running = {role: process for role, process in running.items() if process.poll() != 0}
        if running and time.monotonic() > ends:
            role = chance.choice(list(running))
            kill(running[role])
            outcome["kills"] += 1
            running[role] = trial.child(role, server)
            ends = time.monotonic() + chance.uniform(1, 3)
    outcome["written_by_then"] = int(trial.checkpoint.read_text())
    for process in running.values():
        finished(process)
    if not trial.right(server):
        outcome["wrong"] += 1
        print("WRONG at the end", flush=True)
    server.close()
    return outcome


def run_kills(args: argparse.Namespace) -> None:
    """Both kinds of kills, for landing tables and for objects."""
    wrong = 0
    with tempfile.TemporaryDirectory() as folder, args.out.open("a") as out:
        for landing in args.landing.split(","):
            each = kill_at_each_request(Trial(landing, Path(folder), 2 * KILL_BATCHES))
            print(landing, "at each request:", each, flush=True)
            trial = Trial(landing, Path(folder), args.batches)
            some = [kill_at_random(trial, args.kills, seed) for seed in range(args.seeds)]
            print(landing, "at random:", some, flush=True)
            record = {"kind": "kills", "landing": landing, "each_request": each, "random": some}
            out.write(json.dumps(record) + "\n")
            wrong += each["wrong"] + sum(s["wrong"] for s in some)
    sys.exit(wrong > 0)


# What it costs.

GB = 1024**3
S3_PRICES = PRICES["aws-s3"]
LAMBDA_CALL = 0.20 / 1e6
LAMBDA_GB_SECOND = 0.0000133334
"""AWS Lambda on Arm in us-east-2, from AWS's price list of 2026-12-01."""
VCPU_GB = 1769 / 1024
"""The memory at which a function has one vCPU."""
MACHINE_HOUR = 0.03974
"""c8g.medium: one vCPU, 2 GiB, in us-east-2."""


def waits(records: Sequence[Mapping[str, Any]]) -> dict[str, float]:
    """Seconds that a step waits for S3, without its computing: the median of what `live` measured, by kind of step."""
    found: dict[str, list[float]] = {}
    for record in records:
        if record["kind"] == "live":
            objects = "objects " * record["option"].startswith(OBJECTS)
            for steps in (record["writes"]["steps"], record["after"]):
                for kind, step in steps.items():
                    found.setdefault(objects + kind, []).append(max(0.0, step["wall"] - step["cpu"]) / step["n"])
    return {kind: float(np.median(values)) for kind, values in found.items()}


def price(record: Mapping[str, Any], wait: Mapping[str, float]) -> dict[str, float]:
    """Dollars per million rows of a simulated option, and what else its row of the table says."""
    steps: Mapping[str, Mapping[str, float]] = record["steps"]
    rows = steps["append"]["rows"]
    million = 1e6 / rows
    every = [{**dict.fromkeys(KINDS, 0), **step} for step in steps.values()]
    requests = sum((s["put"] + s["list"]) * S3_PRICES.tier1 + (s["get"] + s["head"]) * S3_PRICES.tier2 for s in every)
    objects = "objects " * record["option"].startswith(OBJECTS)
    seconds = sum(
        s["cpu"] + s["n"] * wait.get(objects + kind, wait.get(kind, wait.get("move", 0.0))) for kind, s in steps.items()
    )
    calls = sum(s["n"] for s in steps.values())
    per_hour = record["stream"]["rate"] * HOUR / 1e6
    return {
        "requests": requests * million,
        "function": (calls * LAMBDA_CALL + seconds * VCPU_GB * LAMBDA_GB_SECOND) * million,
        "machine": MACHINE_HOUR / per_hour,
        "storage_month": record["end"]["bytes"] / record["end"]["rows"] * 1e6 / GB * S3_PRICES.storage_gb_month,
        "requests_per_append": sum(s["put"] + s["list"] + s["get"] + s["head"] for s in every) / steps["append"]["n"],
        "written_per_row": sum(s.get("rows_written", 0) for s in every) / rows,
        "cpu_share": sum(s["cpu"] for s in every) / (record["hours"] * HOUR),
        "files_peak": record["files_peak"],
        "files_end": record["end"]["files"],
    }


def run_report(args: argparse.Namespace) -> None:
    """Prints the results as Markdown."""
    records = [json.loads(line) for path in args.files for line in path.read_text().splitlines()]
    wait = waits(records)
    print("Seconds of waiting per step:", {k: round(v, 3) for k, v in wait.items()})
    sims = [r for r in records if r["kind"] == "sim"]
    for name, group in itertools.groupby(sims, key=lambda r: f"{r['stream']['name']}, {r['stream']['rate']} rows/s"):
        print(f"\n### {name}\n")
        print(
            "| Option | Requests | Function | Both | Storage, a month | Requests per append | Rows written per row",
            end=" ",
        )
        print("| CPU | Files, at most and at the end |\n|---|--:|--:|--:|--:|--:|--:|--:|--:|")
        for r in group:
            p = price(r, wait)
            both = p["requests"] + p["function"]
            print(
                f"| {r['option']} | ${p['requests']:.4f} | ${p['function']:.4f} | ${both:.4f} | "
                f"${p['storage_month']:.6f} | {p['requests_per_append']:.1f} | {p['written_per_row']:.1f} | "
                f"{p['cpu_share']:.1%} | {p['files_peak']}, {p['files_end']} |"
            )
            if not r["complete"]:
                print("**ROWS ARE MISSING OR DOUBLE**")
        print(f"\nA machine that runs all the time: ${MACHINE_HOUR / (group_rate(name) * HOUR / 1e6):.4f}")
    for r in (r for r in records if r["kind"] == "live"):
        report_live(r)


def group_rate(name: str) -> int:
    """Rows per second in the name of a group."""
    return int(name.rsplit(", ", 1)[1].split(maxsplit=1)[0])


def report_live(record: Mapping[str, Any]) -> None:
    """Median and slowest time and the median requests of each query, cache, and view."""
    ages = record["ages"]
    seen = f", age of the newest row {np.median(ages):.1f} s (at most {max(ages):.1f})" if ages else ""
    walls = record["writes"]["walls"]
    print(f"\n### Live: {record['option']}, {record['stream']['name']}, {record['stream']['rate']} rows/s")
    print(f"\n{record['rounds']} rounds{seen}. Appends: {np.median(walls) * 1000:.0f} ms, at most {max(walls):.1f} s.")
    print("After:", {k: {n: round(v, 2) for n, v in s.items()} for k, s in record["after"].items()})
    print("\n| Query | Tables | " + " | ".join(CACHES) + " |\n|---|---|" + "--:|" * len(CACHES))
    for query, view in dict.fromkeys((r["query"], r["view"]) for r in record["queries"]):
        cells = []
        for cache in CACHES:
            found = [r for r in record["queries"] if (r["query"], r["view"], r["cache"]) == (query, view, cache)]
            wall = [r["wall"] * 1000 for r in found]
            requests = np.median([r["requests"] for r in found]) if found else 0
            cells.append(f"{np.median(wall):.0f} ms ({requests:.0f})" if found else "")
        print(f"| {query} | {view} | {' | '.join(cells)} |")


def kill_commands(commands: Any) -> None:  # noqa: ANN401 (argparse's own type for this is private)
    """The commands of the kill tests."""
    kills = commands.add_parser("kills", help="stop the move at each request, and at random")
    kills.add_argument("--kills", type=int, default=100)
    kills.add_argument("--batches", type=int, default=600)
    kills.add_argument("--landing", default="series,objects,rolling")
    kills.add_argument("--seeds", type=int, default=3)
    kills.add_argument("--out", type=Path, required=True)
    kills.set_defaults(run=run_kills)
    process = commands.add_parser("child", help="a writer or mover that kills starts")
    process.add_argument("role", choices=["write", "move"])
    process.add_argument("--root", required=True)
    process.add_argument("--options", required=True)
    process.add_argument("--landing", required=True)
    process.add_argument("--checkpoint", type=Path, required=True)
    process.add_argument("--batches", type=int, required=True)
    process.set_defaults(run=run_child)


def main(argv: Sequence[str] | None = None) -> None:
    """The command line."""
    parser = argparse.ArgumentParser(prog="python -m timebench.landing", description=__doc__)
    commands = parser.add_subparsers(required=True)
    sim = commands.add_parser("sim", help="replay a day, and count")
    sim.add_argument("--stream", choices=["few-late", "many-late"], default="few-late")
    sim.add_argument("--rate", type=int, default=1000)
    sim.add_argument("--options", help="comma-separated; all by default")
    sim.add_argument("--hours", type=float, default=24)
    sim.add_argument("--short-hours", type=float, default=3, help="of the options with 1-second batches")
    sim.add_argument("--probe", type=int, help="minutes after which to copy the tables")
    sim.add_argument("--copy-to", help="the bucket on S3 for the copies")
    sim.add_argument("--copy", default=",".join(LIVE), help="the options to copy")
    sim.add_argument("--bucket", default="timelake-test")
    sim.add_argument("--prefix", default="tests/landing")
    sim.add_argument("--jobs", type=int, default=8)
    sim.add_argument("--out", type=Path, required=True)
    sim.set_defaults(run=run_simulations)
    live = commands.add_parser("live", help="query the copies on S3 while a writer goes on")
    live.add_argument("--stream", choices=["few-late", "many-late"], default="few-late")
    live.add_argument("--rate", type=int, default=1000)
    live.add_argument("--options", default=",".join(LIVE))
    live.add_argument("--probe", type=int, required=True, help="as for sim")
    live.add_argument("--seconds", type=float, default=180)
    live.add_argument("--s3-bucket", required=True)
    live.add_argument("--bucket", default="timelake-test", help="the bucket in the tables' own paths")
    live.add_argument("--prefix", default="tests/landing")
    live.add_argument("--proxy", default="bench/.bin/s3proxy")
    live.add_argument("--out", type=Path, required=True)
    live.set_defaults(run=run_lives)
    delete = commands.add_parser("delete", help="delete the copies on S3")
    delete.add_argument("--s3-bucket", required=True)
    delete.add_argument("--prefix", default="tests/landing")
    delete.set_defaults(run=run_delete)
    kill_commands(commands)
    report = commands.add_parser("report", help="print the results as Markdown")
    report.add_argument("files", type=Path, nargs="+")
    report.set_defaults(run=run_report)
    args = parser.parse_args(argv)
    args.run(args)


if __name__ == "__main__":
    main()
