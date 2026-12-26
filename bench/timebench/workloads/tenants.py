"""Customers of very different sizes in one database, for what a company does with all data of one customer (#612).

100 customers with many devices each. The largest one has a fifth of the devices, and the others get smaller as the
customers of a business do: the r-th largest in proportion to 1 / r. Each device sends a reading every 10 minutes for a
year. A device's id doesn't tell whose it is, as serial numbers don't.

How the tables are laid out decides what one customer's data costs, so the layout is a parameter:

- ``customer``: one table, whose series key begins with the customer.
- ``device``: one table with the device alone as the key, the customer an ordinary column.
- ``tables``: a table per customer.

Everything is drawn from one seed. ``prepare`` notes the sums of each customer's columns, which an export must have.
"""

from __future__ import annotations

import datetime as dt
import json
from typing import TYPE_CHECKING, ClassVar, override

import numpy as np
import pyarrow as pa

from timebench.results import INGESTED
from timebench.workloads import Batch, Stage, TableSpec, Workload

if TYPE_CHECKING:
    from collections.abc import Iterator

SEED = 20261226
GENERATOR_VERSION = 1
"""Bumped when the generator's output changes, so that the sums noted before are made again."""
CUSTOMERS = 100
LARGEST = 0.2
"""The largest customer's share of the devices."""
START = int(dt.datetime(2026, 1, 1, tzinfo=dt.UTC).timestamp())
DAY = 86_400
STEP = 600
"""Seconds between two readings of a device."""
STEPS_PER_DAY = DAY // STEP
BULK_DAYS = 5
"""Days of history in one commit."""
READINGS = pa.schema(
    [
        pa.field("time", pa.timestamp("us", tz="UTC"), nullable=False),
        pa.field("customer", pa.string(), nullable=False),
        pa.field("device", pa.string(), nullable=False),
        pa.field("temperature", pa.float64()),
        pa.field("pressure", pa.float64()),
        pa.field("flow", pa.float64()),
        pa.field("status", pa.int64()),
    ]
)
VALUES = ("temperature", "pressure", "flow", "status")
LAYOUTS = ("customer", "device", "tables")


def sizes(devices: int) -> list[int]:
    """The devices of each customer, largest first; at least one each."""
    largest = round(devices * LARGEST)
    shares = 1 / np.arange(2, CUSTOMERS + 1)
    exact = shares / shares.sum() * (devices - largest)
    rest = np.floor(exact).astype(int).clip(min=1)
    # What rounding down left goes to those that lost the most by it.
    rest[np.argsort(rest - exact, kind="stable")[: devices - largest - rest.sum()]] += 1
    return [largest, *sorted(rest.tolist(), reverse=True)]


class Tenants(Workload):
    """100 customers of very different sizes, each device a reading every 10 minutes."""

    name = "tenants"
    title = "Customers of very different sizes"
    devices_of: ClassVar[dict[str, int]] = {"tiny": 500, "small": 2_000, "standard": 20_000}
    days_of: ClassVar[dict[str, int]] = {"tiny": 10}
    """Days of data at a scale, where it isn't a year."""
    scales: ClassVar[dict[str, str]] = {
        "tiny": "500 devices, 10 days (720,000 rows): for tests, not for times",
        "small": "2,000 devices, a year (105 million rows)",
        "standard": "20,000 devices, a year (1.05 billion rows)",
    }
    default_scale = "small"
    namespace = "tenants"
    suites = ()

    def __init__(self, scale: str | None = None, *, layout: str = "customer", days: int = 0) -> None:
        super().__init__(scale)
        if layout not in LAYOUTS:
            msg = f"unknown layout {layout!r} (layouts: {', '.join(LAYOUTS)})"
            raise ValueError(msg)
        self.layout = layout
        self.days = days or self.days_of.get(self.scale, 365)
        self.span_days = self.days
        rng = np.random.default_rng(SEED)
        names = rng.permutation(CUSTOMERS)  # a customer's name doesn't tell its size
        self.customers = [f"c{n:03d}" for n in names.tolist()]
        """Largest first."""
        self.sizes = sizes(self.devices_of[self.scale])
        owners = np.repeat(np.arange(CUSTOMERS), self.sizes)
        self.owners = owners[rng.permutation(len(owners))]
        """The customer (its place in ``customers``) of each device."""
        self.device_names = pa.array([f"d{n:06d}" for n in range(len(owners))])
        self.owner_names = pa.array(self.customers).take(pa.array(self.owners))
        key = ("customer", "device") if layout == "customer" else ("device",)
        if layout == "tables":  # a day of a small customer is a few hundred rows: too few for a file of its own
            self.tables = tuple(TableSpec(self.table_of(c), "time", key, chunk="month") for c in self.customers)
        else:
            self.tables = (TableSpec("readings", "time", key),)

    def table_of(self, customer: str) -> str:
        """The table that a customer's readings are in."""
        return f"readings_{customer}" if self.layout == "tables" else "readings"

    @property
    def chosen(self) -> dict[str, str]:
        """The customers that are exported (and one day deleted), by their size."""
        return {"small": self.customers[-1], "middle": self.customers[CUSTOMERS // 2 - 1], "largest": self.customers[0]}

    @property
    @override
    def dataset(self) -> str:
        return f"{super().dataset}-{self.layout}"

    @override
    def params(self) -> dict[str, object]:
        return {"layout": self.layout, "days": self.days, "devices": len(self.owners), "seed": SEED}

    @property
    def marker(self) -> dict[str, object]:
        """What the noted sums were made with."""
        return {"version": GENERATOR_VERSION, "seed": SEED, "days": self.days, "devices": len(self.owners)}

    @override
    def prepare(self) -> None:
        path = self.data_dir / "expected.json"
        if path.exists() and json.loads(path.read_text())["marker"] == self.marker:
            return
        print(f"adding up {self.dataset} ({len(self.owners)} devices, {self.days} days)", flush=True)
        totals = np.zeros((CUSTOMERS, len(VALUES)))
        for first in range(0, self.days * STEPS_PER_DAY, BULK_DAYS * STEPS_PER_DAY):
            steps = min(BULK_DAYS * STEPS_PER_DAY, self.days * STEPS_PER_DAY - first)
            for i, value in enumerate(self.values(first, steps)):
                totals[:, i] += np.bincount(self.owners, value.sum(axis=0), CUSTOMERS)
        rows = [n * self.days * STEPS_PER_DAY for n in self.sizes]
        expected = {
            c: {"rows": n, "sums": dict(zip(VALUES, sums, strict=True))}
            for c, n, sums in zip(self.customers, rows, totals.tolist(), strict=True)
        }
        self.data_dir.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps({"marker": self.marker, "customers": expected}))

    def expected(self, customer: str) -> tuple[int, dict[str, float]]:
        """The rows of a customer's history, and the sum of each value column."""
        found = json.loads((self.data_dir / "expected.json").read_text())["customers"][customer]
        return found["rows"], found["sums"]

    def values(self, first: int, steps: int) -> list[np.ndarray]:
        """The value columns of ``steps`` readings from the ``first`` on: one row per time, one column per device.

        Each day has a seed of its own, so a reading is the same however many are asked for at once.
        """
        days = range(first // STEPS_PER_DAY, (first + steps - 1) // STEPS_PER_DAY + 1)
        begin = first - days.start * STEPS_PER_DAY
        columns = zip(*(self.day(n) for n in days), strict=True)
        return [np.concatenate(parts)[begin : begin + steps] for parts in columns]

    def day(self, n: int) -> list[np.ndarray]:
        """The value columns of the ``n``-th day."""
        rng = np.random.default_rng((SEED, n))
        shape = (STEPS_PER_DAY, len(self.owners))
        device = np.arange(shape[1])
        hours = np.arange(STEPS_PER_DAY)[:, None] * STEP / 3600
        daily = np.sin((hours + device % 24) * np.pi / 12)
        temperature = 20 + device % 30 + 5 * daily + rng.normal(0, 0.4, shape)
        pressure = 4 + device % 7 / 2 + rng.normal(0, 0.05, shape)
        flow = np.clip(30 + 10 * daily + rng.normal(0, 2, shape), 0, None)
        status = (rng.random(shape) < 0.01).astype(np.int64)
        return [np.round(temperature, 2), np.round(pressure, 3), np.round(flow, 1), status]

    def rows(self, first: int, steps: int) -> pa.Table:
        """The readings of all devices at ``steps`` times, in the order in which they arrive."""
        devices = len(self.owners)
        times = (START + (first + np.arange(steps)) * STEP).astype("datetime64[s]").astype("datetime64[us]")
        every = pa.array(np.tile(np.arange(devices), steps))
        columns = [
            pa.array(np.repeat(times, devices)).cast(READINGS.field("time").type),
            self.owner_names.take(every),
            self.device_names.take(every),
            *(pa.array(v.ravel()) for v in self.values(first, steps)),
        ]
        return pa.table(columns, schema=READINGS)

    def batches(self, first: int, steps: int) -> list[Batch]:
        """The same rows, a batch for each table."""
        rows = self.rows(first, steps)
        if self.layout != "tables":
            return [("readings", rows)]
        owner = np.tile(self.owners, steps)
        order = np.argsort(owner, kind="stable")
        ends = np.cumsum(np.bincount(owner, minlength=CUSTOMERS))
        sorted_rows = rows.take(pa.array(order))
        starts = [0, *ends[:-1].tolist()]
        return [
            (self.table_of(c), sorted_rows.slice(start, end - start))
            for c, start, end in zip(self.customers, starts, ends.tolist(), strict=True)
        ]

    @property
    def end(self) -> int:
        """The first reading after the history, counted from the start."""
        return self.days * STEPS_PER_DAY

    def later(self, n: int) -> list[Batch]:
        """The ``n``-th readings after the history: what arrives while something else goes on."""
        return self.batches(self.end + n, 1)

    @override
    def schema(self, table: str) -> pa.Schema:
        return READINGS

    @override
    def initial(self) -> Iterator[Batch]:
        yield from ()

    @override
    def stream(self) -> Iterator[list[Batch]]:
        # A table per customer gets a month at a time: a file per commit and table is what loading leaves.
        steps = STEPS_PER_DAY * (30 if self.layout == "tables" else BULK_DAYS)
        for first in range(0, self.end, steps):
            yield self.batches(first, min(steps, self.end - first))

    @override
    def stages(self) -> list[Stage]:
        return [Stage("history", self.stream(), INGESTED, live=False, now=START + self.end * STEP)]

    @override
    def tuning_statements(self, system: str) -> list[str]:
        """The rollups of each table."""
        statements = super().tuning_statements(system)
        names = [(t.name, ", ".join(t.series_key)) for t in self.tables]
        return [sql.replace("{table}", name).replace("{key}", key) for name, key in names for sql in statements]
