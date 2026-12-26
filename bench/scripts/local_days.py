"""What days in a time zone cost (spec 48): from rollups, from the raw rows, and beside UTC days.

    uv run python bench/scripts/local_days.py WAREHOUSE          # makes the tables, and measures everything
    uv run python bench/scripts/local_days.py WAREHOUSE plain    # only queries without a time zone, on the same tables

Made-up readings: 1,000 devices, one reading a minute, 32 days.
"""

import statistics
import sys
import time
from datetime import UTC, datetime

import numpy as np
import pyarrow as pa

import timelake

DEVICES, DAYS, READINGS = 1000, 32, 1440
FIRST_DAY = int(datetime(2026, 2, 25, tzinfo=UTC).timestamp()) * 1_000_000
TIME = pa.timestamp("us", tz="UTC")

AGGREGATES = """count(*) AS n, avg(value) AS mean, min(value) AS low, max(value) AS high,
    first(r.time, value) AS opening, last(r.time, value) AS closing"""
RANGE = "r.time >= TIMESTAMP '2026-02-25 12:00:00' AND r.time < TIMESTAMP '2026-03-28 11:00:00'"
TEN = "r.device IN (7, 107, 207, 307, 407, 507, 607, 707, 807, 907)"
CHICAGO = ", 'America/Chicago', 360"


def report(clock: str = "", source: str = "iot.r r", only: str = "true") -> str:
    """Days on `clock`, which is further arguments of `time_bucket`."""
    return f"""SELECT r.device, time_bucket(INTERVAL '1 day', r.time{clock}) AS day, {AGGREGATES}
        FROM {source} WHERE {RANGE} AND {only} GROUP BY 1, 2"""


SITES = "iot.r r JOIN iot.sites s ON s.device = r.device"
PLAIN = {
    "UTC days, 1 series": report(only="r.device = 7"),
    "UTC days, 10 series": report(only=TEN),
    "UTC days, 1000 series": report(),
    "UTC days, 1000 sites joined": report(source=SITES),
    "no buckets, 1 series": f"SELECT max(value) FROM iot.r r WHERE {RANGE} AND r.device = 7",
    "newest rows": "SELECT time, value FROM iot.r WHERE device = 7 ORDER BY time DESC LIMIT 10",
}
LOCAL = {
    "local days, 1 series": report(CHICAGO, only="r.device = 7"),
    "local days, 10 series": report(CHICAGO, only=TEN),
    "local days, 1000 series": report(CHICAGO),
    "local days, 1000 sites, one zone in columns": report(", s.one_zone, s.one_start", SITES),
    "local days, 1000 sites, three zones in columns": report(", s.zone, s.start", SITES),
}


def fill(lake: timelake.Lake) -> None:
    """Makes the readings, their two rollups, and the table of sites."""
    schema = pa.schema([("time", TIME), ("device", pa.int32()), ("value", pa.float64())])
    table = lake.create_table("iot.r", schema, time_column="time", series_key=["device"])
    rng = np.random.default_rng(1)
    devices = np.repeat(np.arange(DEVICES, dtype=np.int32), READINGS)
    for day in range(DAYS):
        times = np.tile(FIRST_DAY + (day * READINGS + np.arange(READINGS)) * 60_000_000, DEVICES)
        values = rng.normal(50, 10, len(times)).round(2)
        table.append(pa.table([pa.array(times, TIME), devices, values], schema=schema))
    for name, width in [("r_1h", "1 hour"), ("r_15m", "15 minutes")]:
        began = time.perf_counter()
        lake.sql(f"""CREATE MATERIALIZED ROLLUP iot.{name} AS
            SELECT device, time_bucket(INTERVAL '{width}', time) AS bucket, count(*) AS n, count(value) AS counted,
                   sum(value) AS total, min(value) AS low, max(value) AS high, first(time, value) AS opening,
                   last(time, value) AS closing
            FROM iot.r GROUP BY device, bucket WITH (refresh_interval = 'off')""")
        print(f"created {name} in {time.perf_counter() - began:.1f} s", flush=True)
    clocks = [("America/Chicago", 360), ("Asia/Kolkata", 480), ("Europe/Berlin", 0)]
    sites = pa.table(
        {
            "device": np.arange(DEVICES, dtype=np.int32),
            "zone": [clocks[i % 3][0] for i in range(DEVICES)],
            "start": pa.array([clocks[i % 3][1] for i in range(DEVICES)], pa.int32()),
            "one_zone": ["America/Chicago"] * DEVICES,
            "one_start": pa.array([360] * DEVICES, pa.int32()),
        }
    )
    lake.create_table("iot.sites", sites.schema).append(sites)


def measure(lake: timelake.Lake, sql: str) -> tuple[float, float, pa.Table, str]:
    """Milliseconds of the query and of its plan, its rows, and what it read."""
    began = time.perf_counter()
    rows, stats = lake.sql_with_stats(sql)
    took = time.perf_counter()
    lake.sql(f"EXPLAIN {sql}")
    read = f"{stats['scan']['files_opened']} files opened, {stats['scan']['bytes_read'] / 1e6:.1f} MB"
    return (took - began) * 1000, (time.perf_counter() - took) * 1000, rows, read


def sorted_rows(rows: pa.Table) -> pa.Table:
    """The rows in one order, without the mean, whose last digit depends on the order of adding."""
    return rows.sort_by([("device", "ascending"), ("day", "ascending")]).drop(["mean"])


def main(warehouse: str, only_plain: bool) -> None:
    """Measures the queries in turns, and prints medians. The first round doesn't count."""
    readers = {"rollup": timelake.Lake(warehouse)}
    if not only_plain:
        fill(readers["rollup"])
        readers["raw"] = timelake.Lake(warehouse, settings={"rollup_routing": "false"})
    times: dict[tuple[str, str], list[tuple[float, float]]] = {}
    reads: dict[tuple[str, str], str] = {}
    for _ in range(41 if only_plain else 9):
        for name, sql in (PLAIN if only_plain else PLAIN | LOCAL).items():
            answers = []
            for how, lake in readers.items():
                took, plan, rows, reads[name, how] = measure(lake, sql)
                times.setdefault((name, how), []).append((took, plan))
                answers.append(rows)
            if name in LOCAL and not sorted_rows(answers[0]).equals(sorted_rows(answers[1])):
                sys.exit(f"{name}: the rollup and the raw rows don't agree")
    for (name, how), runs in times.items():
        took, plan = zip(*runs[1:], strict=True)
        low, middle, high = statistics.quantiles(plan, n=4)
        planned = f"its plan {middle:6.2f} ms ({low:.2f} to {high:.2f})"
        print(f"{name:47} {how:6} {statistics.median(took):7.1f} ms, {planned}, {reads[name, how]}", flush=True)


if __name__ == "__main__":
    main(sys.argv[1], len(sys.argv) > 2)
