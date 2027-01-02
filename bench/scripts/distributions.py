"""How exact, how large, and how fast distributions are (spec 49).

`distributions.py [groups | errors | rollup | row-groups | hours | density | refresh]`.

Made-up values of many shapes, with one seed, so each run asks the same questions. The groups' rule was written with
other shapes and another seed. The rollup's times need a release build and a machine that does nothing else.
"""

from __future__ import annotations

import json
import shutil
import subprocess
import sys
import tempfile
import time
from collections.abc import Callable
from pathlib import Path

import numpy as np
import pyarrow as pa

import timelake

SERIES, DAYS = 1000, 7  # of the rollups

R = np.random.default_rng(20261226)
Values = np.ndarray
Make = Callable[[int], np.ndarray]


def mix(n: int, parts: list[tuple[float, Make]]) -> Values:
    """`n` values, a share of them from each part."""
    counts = R.multinomial(n, [share for share, _ in parts])
    return np.concatenate([make(int(count)) for (_, make), count in zip(parts, counts, strict=True)])


def bell(mean: float, stddev: float) -> Make:
    """Normally distributed values."""
    return lambda n: R.normal(mean, stddev, n)


# How many groups each has.
SHAPES: dict[str, tuple[int, Make]] = {
    "fan, exactly 0 when off": (2, lambda n: mix(n, [(1 / 3, np.zeros), (2 / 3, bell(1200, 8))])),
    "fan, about 0 when off": (2, lambda n: mix(n, [(1 / 3, bell(0, 0.5)), (2 / 3, bell(1200, 8))])),
    "fan, starts slowly": (
        2,
        lambda n: mix(n, [(0.3, bell(0, 0.1)), (0.65, bell(1200, 30)), (0.05, lambda k: R.uniform(0, 1200, k))]),
    ),
    "three speeds": (3, lambda n: mix(n, [(0.2, bell(30, 0.4)), (0.5, bell(45, 0.5)), (0.3, bell(60, 0.6))])),
    "three speeds and off": (
        4,
        lambda n: mix(n, [(0.25, np.zeros), (0.25, bell(30, 0.4)), (0.25, bell(45, 0.5)), (0.25, bell(60, 0.6))]),
    ),
    "forward, off, back": (3, lambda n: mix(n, [(0.3, bell(-12, 1)), (0.4, bell(0, 0.1)), (0.3, bell(12, 1))])),
    "narrow and wide": (2, lambda n: mix(n, [(0.5, bell(10, 0.05)), (0.5, bell(60, 8))])),
    "two, far from 0": (2, lambda n: mix(n, [(0.5, bell(1e6, 1)), (0.5, bell(1e6 + 20, 1))])),
    "rounded to 0.5, and off": (2, lambda n: np.round(mix(n, [(0.5, bell(0, 0.2)), (0.5, bell(48, 1.5))]) * 2) / 2),
    "even, with a gap": (
        2,
        lambda n: mix(n, [(0.5, lambda k: R.uniform(0, 4, k)), (0.5, lambda k: R.uniform(6, 10, k))]),
    ),
    "U": (2, lambda n: R.beta(0.3, 0.3, n)),
    "sine wave": (2, lambda n: 10 * np.sin(np.arange(n) * 2 * np.pi / 47) + R.normal(0, 0.1, n)),
    "two levels": (2, lambda n: R.choice([0.0, 100.0], n, p=[0.85, 0.15])),
    "three levels": (3, lambda n: R.choice([0.0, 50.0, 100.0], n, p=[0.4, 0.3, 0.3])),
    "always the same": (1, lambda n: np.full(n, 7.0)),
    "even": (1, lambda n: R.uniform(0, 1, n)),
    "ramp": (1, lambda n: np.linspace(0, 100, n)),
    "bell": (1, lambda n: R.normal(50, 5, n)),
    "triangle": (1, lambda n: R.triangular(0, 3, 10, n)),
    "exponential": (1, lambda n: R.exponential(7, n)),
    "Laplace": (1, lambda n: R.laplace(5, 1, n)),
    "Student's t, 3": (1, lambda n: R.standard_t(3, n)),
    "Pareto, 2.5": (1, lambda n: R.pareto(2.5, n)),
    "log-normal, 1": (1, lambda n: R.lognormal(3, 1, n)),
    "log-normal, 2": (1, lambda n: R.lognormal(0, 2, n)),
    "a day's temperature": (1, lambda n: 15 + 6 * np.sin(np.linspace(0, 2.5, n)) + R.normal(0, 0.4, n)),
    "counts of about 4": (1, lambda n: R.poisson(4, n).astype(float)),
    "1% spikes": (1, lambda n: np.where(R.random(n) < 0.01, 500, R.normal(20, 1, n))),
}
MANY_GROUPS = [name for name, (groups, _) in SHAPES.items() if groups > 1]


def query(lake: timelake.Lake, sql: str) -> list[dict]:
    """The rows of a query."""
    return pa.table(lake.sql(sql)).to_pylist()


def table_of(lake: timelake.Lake, name: str, columns: dict[str, object]) -> None:
    """Creates a plain table of `columns`."""
    rows = pa.table(columns)
    lake.create_table(name, rows.schema).append(rows)


def groups(lake: timelake.Lake, _warehouse: str) -> None:
    """How often the number of groups is wrong, for each shape and number of rows."""
    runs = 40
    sizes = [30, 60, 120, 240, 360, 1440, 3600]
    wrong: dict[str, dict[int, list[int]]] = {name: {} for name in SHAPES}
    for rows in sizes:
        values, shapes, run = [], [], []
        for name, (_, make) in SHAPES.items():
            for i in range(runs):
                values.append(make(rows))
                shapes += [name] * rows
                run += [i] * rows
        table = f"d.groups_{rows}"
        table_of(lake, table, {"shape": shapes, "run": run, "value": np.concatenate(values)})
        found = query(
            lake,
            f"SELECT shape, run, cardinality(distribution_groups(distribution(value))) AS n FROM {table} GROUP BY 1, 2",
        )
        for name, (expected, _) in SHAPES.items():
            counts = [row["n"] for row in found if row["shape"] == name]
            few = sum(n is not None and n < expected for n in counts)
            many = sum(n is not None and n > expected for n in counts)
            wrong[name][rows] = [few, many, sum(n is None for n in counts)]
    print(f"Of {runs} runs: too few groups, too many, not sure")
    print("| Shape | Groups |" + "".join(f" {rows:,} rows |" for rows in sizes))
    print("|---|--:|" + "--:|" * len(sizes))
    for name, by_rows in wrong.items():
        cells = [
            "ok" if c == [0, 0, 0] else "not sure" if c[2] == runs else f"{c[0]}, {c[1]}, {c[2]}"
            for c in by_rows.values()
        ]
        print(f"| {name} | {SHAPES[name][0]} | " + " | ".join(cells) + " |")


def errors(lake: timelake.Lake, _warehouse: str) -> None:
    """The errors of quantiles and shares in an hour, and in a day that is merged from hours."""
    for hours in (1, 24):
        errors_of(lake, hours)


def errors_of(lake: timelake.Lake, hours: int) -> None:
    """The errors with so many hours, beside those of `approx_quantile`."""
    runs, rows = 20, 360
    qs = [0.05, 0.5, 0.95]
    print(
        f"{hours} hours of {rows} rows merged, {runs} runs: mean and worst error, in points of the share of the values"
    )
    print(
        "| Shape | "
        + " | ".join(f"p{q * 100:.0f}, bins | p{q * 100:.0f}, t-digest" for q in qs)
        + " | share above a value |"
    )
    print("|---|" + "--:|" * (2 * len(qs) + 1))
    for number, (name, (_, make)) in enumerate(SHAPES.items()):
        days = [make(rows * hours) for _ in range(runs)]
        table = f"d.errors_{hours}_{number}"
        table_of(
            lake,
            table,
            {
                "run": np.repeat(np.arange(runs), rows * hours),
                "hour": np.tile(np.repeat(np.arange(hours), rows), runs),
                "value": np.concatenate(days),
            },
        )
        limits = [float(R.choice(day)) for day in days]
        limit = "CASE run " + " ".join(f"WHEN {i} THEN {x!r}" for i, x in enumerate(limits)) + " END"
        merged = query(
            lake,
            f"""SELECT run, {", ".join(f"distribution_quantile(d, {q}) AS b{i}" for i, q in enumerate(qs))},
                       distribution_share(d, CAST({limit} AS DOUBLE), NULL) AS above
                FROM (SELECT run, distribution(d) AS d
                      FROM (SELECT run, hour, distribution(value) AS d FROM {table} GROUP BY 1, 2) GROUP BY 1)
                ORDER BY run""",
        )
        quantiles = ", ".join(f"approx_quantile(value, {q}) AS t{i}" for i, q in enumerate(qs))
        digest = query(lake, f"SELECT run, {quantiles} FROM {table} GROUP BY 1 ORDER BY 1")
        cells = []
        for i, q in enumerate(qs):
            for found, key in ((merged, f"b{i}"), (digest, f"t{i}")):
                off = [rank_error(day, row[key], q) for day, row in zip(days, found, strict=True)]
                cells.append(f"{np.mean(off):.2f} / {max(off):.2f}")
        off = [abs(row["above"] - np.mean(day > x)) * 100 for day, row, x in zip(days, merged, limits, strict=True)]
        cells.append(f"{np.mean(off):.2f} / {max(off):.2f}")
        print(f"| {name} | " + " | ".join(cells) + " |")


def rank_error(values: Values, found: float, q: float) -> float:
    """By how many points of the values' share `found` misses the quantile `q`."""
    below, up_to = np.mean(values < found) * 100, np.mean(values <= found) * 100
    return max(0.0, below - q * 100, q * 100 - up_to)


def fill(lake: timelake.Lake, series: int, days: int, every: int = 10) -> None:
    """Readings of the shapes in turns, one `every` so many seconds."""
    steps = np.arange(days * 86400 // every)
    start = np.datetime64("2026-01-05", "us")
    schema = pa.schema([("time", pa.timestamp("us", "UTC")), ("series", pa.int32()), ("value", pa.float64())])
    table = lake.create_table("d.readings", schema, time_column="time", series_key=["series"])
    names = list(SHAPES)
    for first in range(0, series, 100):
        ids = np.arange(first, first + 100)
        values = np.concatenate([np.round(SHAPES[names[i % len(names)]][1](len(steps)), 3) for i in ids])
        times = np.tile(start + steps * np.timedelta64(every, "s"), len(ids))
        table.append(
            pa.table(
                {
                    "time": pa.array(times, pa.timestamp("us")).cast(schema.field("time").type),
                    "series": np.repeat(ids, len(steps)).astype(np.int32),
                    "value": values,
                }
            )
        )


def create(lake: timelake.Lake, warehouse: str, name: str, aggregates: str, options: str = "") -> dict[str, object]:
    """Creates an hourly rollup; its seconds and bytes."""
    began = time.perf_counter()
    lake.sql(f"""CREATE MATERIALIZED ROLLUP d.r_{name} AS
        SELECT series, time_bucket(INTERVAL '1 hour', time) AS bucket, {aggregates}
        FROM d.readings GROUP BY series, bucket WITH (refresh_interval = 'off'{options})""")
    took = time.perf_counter() - began
    size = sum(f.stat().st_size for f in Path(warehouse).rglob("*.parquet") if f"r_{name}" in f.parts)
    return {"create_s": round(took, 2), "bytes_per_bucket": round(size / SERIES / DAYS / 24, 1)}


def chart(reader: timelake.Lake, value: str, series: int) -> float:
    """The median milliseconds of a chart with buckets of 6 hours."""
    times = []
    for _ in range(7):
        began = time.perf_counter()
        reader.sql(f"""SELECT series, time_bucket(INTERVAL '6 hours', time) AS b, {value} AS v FROM d.readings
                       WHERE series < {series} GROUP BY 1, 2""")
        times.append(time.perf_counter() - began)
    return round(sorted(times)[3] * 1000, 1)


def median_ms(lake: timelake.Lake, sql: str) -> float:
    """The median milliseconds of 15 runs, after one that isn't counted."""
    lake.sql(sql)
    times = []
    for _ in range(15):
        began = time.perf_counter()
        lake.sql(sql)
        times.append(time.perf_counter() - began)
    return round(sorted(times)[7] * 1000, 1)


LAST_DAY = "TIMESTAMP '2026-01-11 00:00:00Z'"  # of the 7 days of readings
P95 = "distribution_quantile(distribution(value), 0.95)"


def hours(lake: timelake.Lake, warehouse: str) -> None:
    """The 95th percentile of each hour of the last day, from an hourly rollup and from the raw rows."""
    fill(lake, SERIES, DAYS)
    print(json.dumps(create(lake, warehouse, "hour", "distribution(value) AS s")))
    raw = timelake.Lake(warehouse, settings={"rollup_routing": "false"})
    ways = [("rollup", lake, P95), ("raw rows", raw, P95)]
    ways += [(f"{name}, raw rows", raw, f"{name}(value, 0.95)") for name in ("approx_quantile", "quantile")]
    for count in (10, 100, 1000):
        # In turns, so that a busy moment doesn't hit one of them alone.
        took: dict[str, list[float]] = {name: [] for name, _, _ in ways}
        for _ in range(16):
            for name, reader, value in ways:
                began = time.perf_counter()
                reader.sql(f"""SELECT series, time_bucket(INTERVAL '1 hour', time) AS b, {value} AS v FROM d.readings
                               WHERE series < {count} AND time >= {LAST_DAY} GROUP BY 1, 2""")
                took[name].append(time.perf_counter() - began)
        print(count, "series, ms:", {name: round(sorted(t[1:])[7] * 1000, 1) for name, t in took.items()}, flush=True)


def density(lake: timelake.Lake, warehouse: str) -> None:
    """From how many readings a bucket on a rollup is faster, for its own buckets and for merged ones."""
    raw = timelake.Lake(warehouse, settings={"rollup_routing": "false"})
    for every in (900, 300, 120, 60, 30, 10):
        fill(lake, SERIES, DAYS, every)
        create(lake, warehouse, "hour", "distribution(value) AS s")
        for count in (10, 100, 1000):
            where = f"series < {count}"
            of_raw = "SELECT series, time_bucket(INTERVAL '{}', time) AS b, " + P95 + " FROM d.readings WHERE {} "
            by = " GROUP BY 1, 2"
            day = f"{where} AND time >= {LAST_DAY}"
            stored = f"SELECT series, bucket, distribution_quantile(s, 0.95) FROM d.r_hour WHERE {where}"
            merged = f"""SELECT series, time_bucket(INTERVAL '1 day', bucket) AS b,
                         distribution_quantile(distribution(s), 0.95) FROM d.r_hour WHERE {where}"""
            found = {
                "hours of a day, rollup": median_ms(raw, f"{stored} AND bucket >= {LAST_DAY}"),
                "raw": median_ms(raw, of_raw.format("1 hour", day) + by),
                "days of a week, rollup": median_ms(raw, merged + by),
                "raw rows": median_ms(raw, of_raw.format("1 day", where) + by),
            }
            print(3600 // every, "readings an hour,", count, "series, ms:", found, flush=True)
        lake.sql("DROP MATERIALIZED ROLLUP d.r_hour")
        lake.drop_table("d.readings")
        shutil.rmtree(Path(warehouse) / "d", ignore_errors=True)


PLAIN = "avg(value) AS mean, min(value) AS low, max(value) AS high, count(value) AS n"
REFRESHED = {
    "plain": PLAIN,
    "with distribution": f"{PLAIN}, distribution(value) AS s",
    "with time_weighted_distribution": f"{PLAIN}, time_weighted_distribution(time, value) AS s",
}


def refresh(lake: timelake.Lake, warehouse: str) -> None:
    """Time and memory of refreshes, each in a process of its own: all of 7 days, and late rows of 2% of the series."""
    fill(lake, SERIES, DAYS)
    late = pa.table(
        {
            "time": pa.array([np.datetime64("2026-01-08T00:00:01", "us")] * 20, pa.timestamp("us")).cast(
                pa.timestamp("us", "UTC")
            ),
            "series": np.arange(0, 1000, 50).astype(np.int32),
            "value": np.ones(20),
        }
    )
    for turn in range(3):
        for width in ("1 hour", "10 minutes"):
            for name in REFRESHED:
                for what in ("first", "late"):
                    if what == "late":
                        lake.table("d.readings").append(late, maintain=False)
                    run = [sys.executable, __file__, "one-refresh", warehouse, name, width, what]
                    done = subprocess.run(run, check=True, capture_output=True, text=True)
                    print(turn, done.stdout, end="", flush=True)
                lake.sql("DROP MATERIALIZED ROLLUP d.r")


def one_refresh(warehouse: str, name: str, width: str, what: str) -> None:
    """One refresh, and the peak of this process's memory."""
    lake = timelake.Lake(warehouse)
    began = time.perf_counter()
    if what == "first":
        lake.sql(f"""CREATE MATERIALIZED ROLLUP d.r AS
                     SELECT series, time_bucket(INTERVAL '{width}', time) AS bucket, {REFRESHED[name]}
                     FROM d.readings GROUP BY series, bucket WITH (refresh_interval = 'off')""")
    else:
        lake.sql("REFRESH MATERIALIZED ROLLUP d.r")
    took = time.perf_counter() - began
    # `ru_maxrss` would count what the parent process had, too.
    status = Path("/proc/self/status").read_text()
    peak = next(int(line.split()[1]) // 1024 for line in status.splitlines() if line.startswith("VmHWM"))
    print(json.dumps({"rollup": name, "buckets": width, "refresh": what, "s": round(took, 2), "peak MB": peak}))


def row_groups(lake: timelake.Lake, warehouse: str) -> None:
    """The size and the chart times of a rollup by the rows of its row groups."""
    fill(lake, SERIES, DAYS)
    for rows in (1024, 2048, 4096, 8192, 16384, 1048576):
        option = f", 'timelake.row-group-rows' = '{rows}'"
        made = create(lake, warehouse, "sized", "distribution(value) AS s", option)
        value = "distribution_quantile(distribution(value), 0.95)"
        print(rows, made, {f"{n} series, ms": chart(lake, value, n) for n in (1, 10, 100, 1000)}, flush=True)
        lake.sql("DROP MATERIALIZED ROLLUP d.r_sized")
        shutil.rmtree(Path(warehouse) / "d" / "r_sized", ignore_errors=True)


def rollup(lake: timelake.Lake, warehouse: str) -> None:
    """Size, refresh, and chart times of hourly rollups."""
    fill(lake, SERIES, DAYS)
    states = {
        "plain": "avg(value) AS mean, min(value), max(value), count(value)",
        "time_weighted_mean": "time_weighted_mean(time, value) AS s",
        "distribution": "distribution(value) AS s",
        "time_weighted_distribution": "time_weighted_distribution(time, value) AS s",
    }
    out: dict[str, dict[str, object]] = {}
    for name, aggregates in states.items():
        out[name] = create(lake, warehouse, name, aggregates)
    raw = timelake.Lake(warehouse, settings={"rollup_routing": "false"})
    for name, value in [
        ("distribution", "distribution_quantile(distribution(value), 0.95)"),
        ("distribution, groups", "distribution_groups(distribution(value))"),
        ("time_weighted_distribution", "distribution_share(time_weighted_distribution(time, value), 50, NULL)"),
        ("time_weighted_mean", "time_weighted_mean(time, value)"),
        ("approx_quantile", "approx_quantile(value, 0.95)"),
    ]:
        for count in (1, 100, 1000):
            for kind, reader in (("rollup", lake), ("raw", raw)):
                by_kind = out.setdefault(f"{name}, 6-hour buckets", {})
                by_kind[f"{count} series, {kind}, median ms"] = chart(reader, value, count)
    print(json.dumps(out, indent=2))


if __name__ == "__main__":
    if sys.argv[1] == "one-refresh":
        one_refresh(*sys.argv[2:])
        sys.exit()
    modes = {
        "groups": groups,
        "errors": errors,
        "rollup": rollup,
        "row-groups": row_groups,
        "hours": hours,
        "density": density,
        "refresh": refresh,
    }
    with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as where:
        modes[sys.argv[1]](timelake.Lake(where), where)
