"""The end-to-end run's synthetic data: which readings are sent, in which records, and what must arrive.

Every reading follows from its device and second, so the table can be checked against the plan value by value.
"""

from __future__ import annotations

import gzip
import json
import random
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

import numpy as np
import pyarrow as pa

if TYPE_CHECKING:
    from collections.abc import Iterator

GATEWAY_DEVICES = 20
"""Devices behind one gateway, whose readings of a second travel in one record."""


@dataclass(frozen=True)
class Record:
    """One Kinesis record."""

    key: str
    data: bytes
    readings: int = 0


@dataclass
class Plan:
    """What to send: ``devices`` readings a second for ``seconds``, some records twice, some unreadable."""

    start: int
    """The first reading's time, in seconds since the epoch."""
    devices: int
    seconds: int
    resend: float = 0.02
    """Share of records sent twice, the second time up to 30 s later, as producers do after a lost response."""
    unreadable: float = 0.005
    """Unreadable records sent, as a share of the readable ones."""
    seed: int = 1
    bad: list[str] = field(default_factory=list)
    """The ids of the unreadable records sent so far."""

    @property
    def rows(self) -> int:
        """Rows the table must hold in the end."""
        return self.devices * self.seconds

    def batches(self) -> Iterator[list[Record]]:
        """The records of each second."""
        rng = random.Random(self.seed)  # noqa: S311 (synthetic data)
        late: dict[int, list[Record]] = {}
        second = 0
        while second < self.seconds or late:
            batch = late.pop(second, [])
            for gateway in range(0, self.devices, GATEWAY_DEVICES) if second < self.seconds else ():
                record = self.record(gateway, second)
                batch.append(record)
                if rng.random() < self.resend:
                    late.setdefault(second + rng.randrange(1, 31), []).append(record)
                if rng.random() < self.unreadable:
                    batch.append(self.junk(gateway, second))
            yield batch
            second += 1

    def record(self, gateway: int, second: int) -> Record:
        """One gateway's readings of a second."""
        devices = np.arange(gateway, min(gateway + GATEWAY_DEVICES, self.devices))
        time = np.datetime_as_string(np.datetime64(self.start + second, "s"), timezone="UTC")
        values = zip(devices.tolist(), temp(devices, second).tolist(), humidity(devices, second).tolist(), strict=True)
        readings = [
            {"time": str(time), "device_id": f"d{d:06}", "temp": spelled(t, d), "humidity": h} for d, t, h in values
        ]
        return Record(f"gateway-{gateway}", json.dumps(readings).encode(), len(readings))

    def junk(self, gateway: int, second: int) -> Record:
        """A record no reading can be loaded from; its id is in what the handler keeps."""
        name = f"junk-{gateway}-{second}"
        kinds = (
            f'{{"device_id": "{name}", "time": "2026-'.encode(),
            json.dumps({"device_id": name, "temp": 1.0}).encode(),
            json.dumps({"device_id": name, "time": "yesterday", "temp": 1.0}).encode(),
            gzip.compress(name.encode(), mtime=0),
        )
        self.bad.append(name)
        return Record(f"gateway-{gateway}", kinds[len(self.bad) % len(kinds)])

    def check(self, table: pa.Table) -> dict[str, Any]:
        """Compares a table's ``device_id``, ``time``, ``temp``, ``humidity`` with the plan, row by row.

        ``missing_by_key`` counts what is missing by the partition key it was sent under.
        """
        device = np.array([int(d[1:]) for d in table["device_id"].to_pylist()], dtype=np.int64)
        second = table["time"].cast(pa.int64()).to_numpy() // 1_000_000 - self.start
        known = (device < self.devices) & (second >= 0) & (second < self.seconds)
        times_seen = np.bincount(device[known] * self.seconds + second[known], minlength=self.rows)
        right = (table["temp"].to_numpy() == temp(device, second)) & (
            table["humidity"].to_numpy() == humidity(device, second)
        )
        missing = (times_seen == 0).reshape(self.devices, self.seconds).sum(axis=1)
        gateways = np.add.reduceat(missing, np.arange(0, self.devices, GATEWAY_DEVICES))
        return {
            "expected": self.rows,
            "rows": table.num_rows,
            "missing": int(missing.sum()),
            "missing_by_key": {f"gateway-{i * GATEWAY_DEVICES}": int(n) for i, n in enumerate(gateways) if n},
            "more_than_once": int((times_seen > 1).sum()),
            "not_sent": int((~known).sum()),
            "wrong_values": int((known & ~right).sum()),
        }


def temp(device: np.ndarray, second: np.ndarray | int) -> np.ndarray:
    """The devices' temperature at these seconds: whole numbers and quarters, which a double holds exactly."""
    return 20 + (device * 7 + second) % 160 / 4


def humidity(device: np.ndarray, second: np.ndarray | int) -> np.ndarray:
    """The devices' humidity at these seconds."""
    return 30 + (device + second) % 40


def spelled(value: float, device: int) -> float | str:
    """A number as different firmware writes it: 21, 21.0, or "21.0"."""
    if device % 10 == 1:
        return str(value)
    return int(value) if value.is_integer() and device % 2 else value
