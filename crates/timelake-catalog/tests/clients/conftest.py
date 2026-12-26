"""Fixtures: a warehouse on local disk, a catalog serving it, and Timelake's own reads to compare with.

The programs are built beforehand (`cargo build -p timelake-cli` and `cargo build -p timelake-catalog`).
"""

from __future__ import annotations

import csv
import io
import os
import secrets
import subprocess
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

if TYPE_CHECKING:
    from collections.abc import Generator, Iterator

ROOT = Path(__file__).resolve().parents[4]
TARGET = Path(os.environ.get("CARGO_TARGET_DIR", ROOT / "target")) / "debug"

READINGS = """time,device,value
2026-01-01T00:00:00Z,1,1.5
2026-01-01T00:01:00Z,1,2.5
2026-01-01T00:00:00Z,2,10.0
2026-01-02T00:00:00Z,2,11.0
"""


def program(name: str) -> str:
    """The path of a built program; skips the test without it, except in CI, where that is a mistake."""
    path = TARGET / name
    if not path.exists():
        message = f"{path} isn't built (cargo build -p timelake-cli -p timelake-catalog)"
        if os.environ.get("CI"):
            pytest.fail(message)
        pytest.skip(message)
    return str(path)


@dataclass(frozen=True)
class Warehouse:
    """A warehouse on local disk, written and read with the `timelake` command."""

    path: Path

    def timelake(self, *args: str) -> str:
        """Runs a command and returns what it prints."""
        command = [program("timelake"), "-w", str(self.path), *args]
        done = subprocess.run(command, capture_output=True, text=True, check=False)  # noqa: S603  # our own binary
        assert done.returncode == 0, f"{args}: {done.stderr}"
        return done.stdout

    def rows(self, sql: str) -> list[tuple[str, ...]]:
        """The rows of a query, as text."""
        header, *rows = csv.reader(io.StringIO(self.timelake("sql", "--format", "csv", sql)))
        assert header
        return [tuple(row) for row in rows]

    def create_readings(self) -> None:
        """Creates `iot.readings`."""
        layout = ["--time-column", "time", "--series-key", "device", "--no-ingest-time"]
        self.timelake("create", "iot.readings", "--schema", "time:timestamptz,device:long,value:double", *layout)

    def expire(self) -> None:
        """Expires every snapshot of `iot.readings` but the current one."""
        self.timelake("alter", "iot.readings", "--set", "snapshot-retention=0s", "--set", "min-snapshots=1")
        self.timelake("maintain", "iot.readings", "--no-compact")

    def files(self) -> set[str]:
        """The files of `iot.readings`, but for the two that every table there has under the same names."""
        directory = self.path / "iot" / "readings"
        paths = {str(path.relative_to(directory)) for path in directory.rglob("*") if path.is_file()}
        return paths - {"metadata/version-hint.text", "metadata/timelake-head"}

    def append(self, table: str, text: str) -> None:
        """Appends CSV text to a table, as a Timelake writer that knows nothing of the catalog."""
        file = self.path.parent / "append.csv"
        file.write_text(text)
        self.timelake("append", table, str(file), "--no-maintain")


@pytest.fixture
def warehouse(tmp_path: Path) -> Warehouse:
    """A warehouse with the time-series table `iot.readings`: four rows of two devices over two days."""
    warehouse = Warehouse(tmp_path / "warehouse")
    warehouse.create_readings()
    warehouse.append("iot.readings", READINGS)
    return warehouse


# What the clients of `guarded` send.
TOKEN = secrets.token_hex(16)


@contextmanager
def serving(warehouse: Warehouse, *options: str, token: str = "") -> Generator[str]:
    """Serves the warehouse on a free port, and gives the catalog's address."""
    command = [program("timelake-catalog"), "--warehouse", str(warehouse.path), "--listen", "127.0.0.1:0", *options]
    environment = os.environ | {"TIMELAKE_CATALOG_TOKEN": token}
    with subprocess.Popen(command, env=environment, stdout=subprocess.PIPE, text=True) as server:  # noqa: S603  # our own binary
        try:
            assert server.stdout is not None
            yield server.stdout.readline().split(" at ")[1].split()[0]
        finally:
            server.kill()


@pytest.fixture
def catalog(warehouse: Warehouse) -> Iterator[str]:
    """The address of a catalog serving `warehouse`."""
    with serving(warehouse) as address:
        yield address


@pytest.fixture
def guarded(warehouse: Warehouse) -> Iterator[str]:
    """The address of a catalog that wants `TOKEN`."""
    with serving(warehouse, token=TOKEN) as address:
        yield address


@pytest.fixture
def rebasing_all(warehouse: Warehouse) -> Iterator[str]:
    """The address of a catalog that puts everybody's appends on top of what came before them."""
    with serving(warehouse, "--rebase-appends", "all") as address:
        yield address


@pytest.fixture(params=["asked", "all"])
def rebasing(request: pytest.FixtureRequest) -> str:
    """The address of a catalog, by default and with `--rebase-appends all`."""
    return request.getfixturevalue({"asked": "catalog", "all": "rebasing_all"}[request.param])
