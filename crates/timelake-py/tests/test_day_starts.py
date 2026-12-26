"""Days that start at another time than midnight UTC (spec 48), compared with a slow model that uses `zoneinfo`."""

import bisect
import dataclasses
import datetime as dt
import itertools
import random
import zoneinfo
from collections import defaultdict
from collections.abc import Iterator

import pyarrow as pa
import pytest

import timelake

# The rules of the package, not of the machine, which can be older.
zoneinfo.reset_tzpath(())

UTC = dt.timezone.utc
MINUTE = dt.timedelta(minutes=1)
DAY = dt.timedelta(days=1)

# Half-hour and quarter-hour offsets, a change of half an hour (Lord Howe), and changes at midnight (Santiago, Beirut).
ZONES = [
    "UTC",
    "America/Chicago",
    "America/Edmonton",
    "America/St_Johns",
    "America/Santiago",
    "Asia/Beirut",
    "Asia/Kathmandu",
    "Asia/Kolkata",
    "Australia/Adelaide",
    "Australia/Lord_Howe",
    "Europe/Berlin",
    "Pacific/Chatham",
]
STARTS = [0, 1, 30, 60, 90, 120, 150, 179, 180, 360, 375, 390, 480, 1410, 1439]
"""Minutes after midnight: many near the hours at which clocks change."""


@dataclasses.dataclass(frozen=True)
class Site:
    """Where a series is, and when its day starts there."""

    device: int
    zone: str
    start: int


def day_start(date: dt.date, zone: str, start: int) -> dt.datetime:
    """When the day `date` starts: at the first of two such times, and a skipped one with the offset from before."""
    midnight = dt.datetime.combine(date, dt.time(), zoneinfo.ZoneInfo(zone))
    return (midnight + start * MINUTE).replace(fold=0).astimezone(UTC)


class Days:
    """The days of a site from `first` to `last`, by the start of each."""

    def __init__(self, first: dt.date, last: dt.date, zone: str, start: int) -> None:
        self.dates = [first + i * DAY for i in range((last - first).days + 1)]
        self.starts = [day_start(date, zone, start) for date in self.dates]
        assert self.starts == sorted(self.starts)

    def of(self, time: dt.datetime) -> tuple[dt.date, dt.datetime]:
        """The date and the start of the day that `time` is in."""
        i = bisect.bisect_right(self.starts, time) - 1
        return self.dates[i], self.starts[i]


Reading = tuple[dt.datetime, int, float]


def readings(rng: random.Random, sites: list[Site], first: dt.datetime, days: int) -> Iterator[Reading]:
    """Readings of each site, at uneven times, some exactly at the start of a day."""
    for site in sites:
        times = {first + rng.randrange(days * 24 * 60) * MINUTE for _ in range(days * 12)}
        dates = (first.date() + i * DAY for i in range(1, days - 1))
        times |= {day_start(date, site.zone, site.start) for date in dates if rng.random() < 0.5}
        yield from ((time, site.device, float(rng.randrange(1000))) for time in sorted(times))


Totals = tuple[int, float, float, float, float, float]


def totals_by_day(rows: list[Reading], sites: list[Site]) -> dict[tuple[int, dt.datetime, dt.date], Totals]:
    """Count, sum, smallest, largest, first, and last value of each site's days, computed row by row."""
    first, last = min(rows)[0].date() - 2 * DAY, max(rows)[0].date() + 2 * DAY
    days = {site.device: Days(first, last, site.zone, site.start) for site in sites}
    groups: dict[tuple[int, dt.datetime, dt.date], list[float]] = defaultdict(list)
    for time, device, value in sorted(rows):
        date, start = days[device].of(time)
        groups[device, start, date].append(value)
    return {key: (len(v), sum(v), min(v), max(v), v[0], v[-1]) for key, v in groups.items()}


AGGREGATES = """count(*) AS n, sum(value) AS total, min(value) AS low, max(value) AS high,
    first(time, value) AS opening, last(time, value) AS closing"""


ROLLUP = """CREATE MATERIALIZED ROLLUP iot.{name} AS
    SELECT device, time_bucket(INTERVAL '{width}', time) AS bucket, {aggregates}
    FROM iot.readings GROUP BY device, bucket WITH (refresh_interval = 'off')"""
OF_SITES = """SELECT r.device, time_bucket(INTERVAL '1 day', r.time, s.zone, s.day_start) AS day,
           local_date(r.time, s.zone, s.day_start) AS date, {aggregates}
    FROM iot.readings r JOIN iot.sites s ON s.device = r.device GROUP BY 1, 2, 3"""
OF_ONE = """SELECT device, time_bucket(INTERVAL '1 day', time, '{zone}', {start}) AS day,
           local_date(time, '{zone}', {start}) AS date, {aggregates}
    FROM iot.readings r WHERE device = {device} GROUP BY 1, 2, 3"""
BUCKETS = """SELECT bucket FROM time_buckets(INTERVAL '1 day', TIMESTAMP '2026-01-01 23:59:00',
    TIMESTAMP '2026-12-31 00:00:00', '{zone}', {start}) ORDER BY bucket"""


def answer(lake: timelake.Lake, sql: str) -> dict[tuple[int, dt.datetime, dt.date], Totals]:
    """The rows of `sql` as the model gives them."""
    rows = lake.sql(sql).to_pylist()
    found = {
        (r["device"], r["day"], r["date"]): (r["n"], r["total"], r["low"], r["high"], r["opening"], r["closing"])
        for r in rows
    }
    assert len(found) == len(rows), "a day comes more than once"
    return found


def fill(lake: timelake.Lake, rows: list[Reading], sites: list[Site]) -> None:
    """Writes the readings, rollups of the first part of them, and the sites."""
    schema = pa.schema([("time", pa.timestamp("us", tz="UTC")), ("device", pa.int32()), ("value", pa.float64())])
    table = lake.create_table("iot.readings", schema, time_column="time", series_key=["device"])
    rows = sorted(rows)
    cut = len(rows) * 4 // 5

    def batch(part: list[Reading]) -> pa.Table:
        return pa.table(dict(zip(schema.names, zip(*part, strict=True), strict=True)), schema=schema)

    table.append(batch(rows[:cut]))
    for name, width in [("hours", "1 hour"), ("quarters", "15 minutes")]:
        lake.sql(ROLLUP.format(name=name, width=width, aggregates=AGGREGATES))
    table.append(batch(rows[cut:]))
    of_sites = pa.table(
        {
            "device": pa.array([s.device for s in sites], pa.int32()),
            "zone": [s.zone for s in sites],
            "day_start": pa.array([s.start for s in sites], pa.int32()),
        }
    )
    lake.create_table("iot.sites", of_sites.schema).append(of_sites)


@pytest.mark.parametrize("seed", range(8))
def test_days_of_sites_are_those_of_the_model(lake: timelake.Lake, seed: int) -> None:
    rng = random.Random(seed)  # noqa: S311 (test data)
    sites = [Site(device, rng.choice(ZONES), rng.choice([*STARTS, rng.randrange(1440)])) for device in range(8)]
    # Around the changes of the clocks in spring and autumn, on both halves of the globe.
    first = dt.datetime(rng.randrange(2015, 2035), rng.choice([3, 4, 9, 10, 11]), 1, tzinfo=UTC)
    rows = list(readings(rng, sites, first, 40))
    fill(lake, rows, sites)
    expected = totals_by_day(rows, sites)

    assert answer(lake, OF_SITES.format(aggregates=AGGREGATES)) == expected
    for site in sites:
        sql = OF_ONE.format(zone=site.zone, start=site.start, device=site.device, aggregates=AGGREGATES)
        assert answer(lake, sql) == {key: totals for key, totals in expected.items() if key[0] == site.device}


@pytest.mark.parametrize(("zone", "start"), [*itertools.product(["America/Chicago", "Asia/Beirut"], STARTS)])
def test_time_buckets_makes_the_days_of_the_model(lake: timelake.Lake, zone: str, start: int) -> None:
    first, last = dt.date(2026, 1, 1), dt.date(2026, 12, 31)
    found = lake.sql(BUCKETS.format(zone=zone, start=start)).column("bucket").to_pylist()
    days = Days(first - 2 * DAY, last + 2 * DAY, zone, start)
    begin = days.of(dt.datetime(2026, 1, 1, 23, 59, tzinfo=UTC))[1]
    assert found == [s for s in days.starts if begin <= s < dt.datetime(2026, 12, 31, tzinfo=UTC)]


def test_the_model_knows_the_changes_of_the_clocks() -> None:
    """The slow model itself: days of 23 and 25 hours, and starts that are skipped or come twice."""

    def hours(date: dt.date, start: int) -> float:
        begin, end = (day_start(d, "America/Chicago", start) for d in (date, date + DAY))
        return (end - begin).total_seconds() / 3600

    spring, autumn = dt.date(2026, 3, 8), dt.date(2026, 11, 1)
    assert [hours(spring - DAY, 360), hours(spring, 360)] == [23, 24]
    assert [hours(autumn - DAY, 360), hours(autumn, 360)] == [25, 24]
    assert day_start(spring, "America/Chicago", 150) == dt.datetime(2026, 3, 8, 8, 30, tzinfo=UTC)  # 3:30 there
    assert day_start(autumn, "America/Chicago", 90) == dt.datetime(2026, 11, 1, 6, 30, tzinfo=UTC)  # the first 1:30
