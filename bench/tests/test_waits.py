"""What the machine waited for: both sources that Linux offers, and a machine without them."""

from __future__ import annotations

import os
import sys
from typing import TYPE_CHECKING

import pytest

from timebench import waits

if TYPE_CHECKING:
    from pathlib import Path

MEMINFO = """MemTotal:       15943416 kB
MemFree:         9216512 kB
MemAvailable:   14825396 kB
Dirty:            131072 kB
Writeback:          2048 kB
WritebackTmp:          0 kB
HugePages_Total:       0
"""
STAT = """cpu  84211 312 21904 5210433 {iowait} 0 1290 0 0 0
cpu0 10533 39 2738 651304 402 0 161 0 0 0
intr 30461522 0 0 0
ctxt 58211300
"""
PRESSURE = """some avg10=0.12 avg60=0.40 avg300=0.21 total={some}
full avg10=0.08 avg60=0.31 avg300=0.17 total=999999999
"""


def machine(proc: Path, *, iowait: int = 3216, pressure: dict[str, int] | None = None) -> Path:
    """Writes the files that ``waits`` reads, in the kernel's formats; ``pressure`` in microseconds, by file."""
    proc.mkdir(exist_ok=True)
    (proc / "meminfo").write_text(MEMINFO)
    (proc / "stat").write_text(STAT.format(iowait=iowait))
    for file, some in (pressure or {}).items():
        (proc / "pressure").mkdir(exist_ok=True)
        (proc / "pressure" / file).write_text(PRESSURE.format(some=some))
    return proc


def test_pressure_says_what_was_waited_for(tmp_path: Path) -> None:
    before = waits.read(machine(tmp_path, pressure={"io": 5_000_000, "memory": 70_000, "cpu": 41_000}))
    after = waits.read(machine(tmp_path, pressure={"io": 9_250_000, "memory": 70_000, "cpu": 42_500}))
    memory = {"dirty_bytes": 131072 * 1024, "writeback_bytes": 2048 * 1024, "free_bytes": 9216512 * 1024}
    assert waits.between(before, after) == {
        "source": "/proc/pressure",
        "ms": {"disk": 4250.0, "memory": 0.0, "processor": 1.5},
        "before": memory,
        "after": memory,
    }


@pytest.mark.parametrize("off", ["missing", "unreadable", "empty"])
def test_without_pressure_the_processors_say_it(off: str, tmp_path: Path) -> None:
    if off == "unreadable":
        (tmp_path / "pressure" / "io").mkdir(parents=True)
    if off == "empty":
        (tmp_path / "pressure").mkdir()
        (tmp_path / "pressure" / "io").write_text("")
    before = waits.read(machine(tmp_path, iowait=3216))
    after = waits.read(machine(tmp_path, iowait=3621))
    waited = waits.between(before, after)
    assert waited is not None
    assert waited["source"] == "/proc/stat"
    assert waited["ms"] == {"iowait": 405 * 1000 / os.sysconf("SC_CLK_TCK")}


def test_a_machine_without_either_has_no_waits(tmp_path: Path) -> None:
    assert waits.read(tmp_path) is None
    assert waits.between(None, None) is None


def test_two_sources_are_not_compared(tmp_path: Path) -> None:
    stat = waits.read(machine(tmp_path))
    pressure = waits.read(machine(tmp_path, pressure={"io": 1, "memory": 1, "cpu": 1}))
    assert waits.between(stat, pressure) is None


@pytest.mark.skipif(sys.platform != "linux", reason="only Linux has these files")
def test_this_machine_has_one_of_them() -> None:
    before, after = waits.read(), waits.read()
    waited = waits.between(before, after)
    assert waited is not None
    print(f"\n{waited}")  # `pytest -rP` shows which one
    assert waited["before"]["free_bytes"] > 0


def test_the_processors_work_is_added_up(tmp_path: Path) -> None:
    """Idle time and waits for a disk aren't work."""
    ticks = 84211 + 312 + 21904 + 1290
    assert waits.cpu_seconds(machine(tmp_path)) == pytest.approx(ticks / os.sysconf("SC_CLK_TCK"))
    assert waits.cpu_seconds(tmp_path / "missing") is None
