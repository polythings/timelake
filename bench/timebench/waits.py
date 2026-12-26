"""What the machine waited for while a commit ran, from what Linux keeps under ``/proc``.

A slow commit that didn't compute has waited: for the disk, for memory, or for a processor. The numbers are the whole
machine's, so they include a database server's waits and those of everything else that runs.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Callable

    from timebench.results import MemoryRecord, WaitRecord

PROC = Path("/proc")
PRESSURE = {"disk": "io", "memory": "memory", "processor": "cpu"}
"""The files of ``/proc/pressure``, by what was waited for."""


@dataclass(frozen=True)
class Reading:
    """The machine at one moment."""

    source: str
    waited: dict[str, float]
    """Milliseconds waited since the machine started, by ``WaitRecord`` field."""
    memory: MemoryRecord


def read(proc: Path = PROC) -> Reading | None:
    """What the machine has waited for so far, from the more telling source it offers; None without either (macOS)."""
    return attempt("/proc/pressure", pressure, proc) or attempt("/proc/stat", iowait, proc)


def attempt(source: str, waited: Callable[[Path], dict[str, float]], proc: Path) -> Reading | None:
    """A reading from one source; None if the machine doesn't offer it. A note never ends a run."""
    try:
        return Reading(source, waited(proc), memory(proc))
    except (OSError, ValueError, LookupError):
        return None


def between(before: Reading | None, after: Reading | None) -> WaitRecord | None:
    """What the machine waited for between two readings of the same source."""
    if before is None or after is None or before.source != after.source:
        return None
    waited = {kind: round(ms - before.waited[kind], 1) for kind, ms in after.waited.items()}
    return {"source": after.source, "ms": waited, "before": before.memory, "after": after.memory}


def pressure(proc: Path) -> dict[str, float]:
    """Time in which at least one task waited, by what for (pressure stall information).

    A kernel can have it and leave it off unless it's started with ``psi=1``. The files are missing then, or can't be
    read.
    """
    return {name: stalled(proc / "pressure" / file) for name, file in PRESSURE.items()}


def stalled(file: Path) -> float:
    """The milliseconds of ``some avg10=0.00 avg60=0.00 avg300=0.00 total=<microseconds>``, a pressure file's start."""
    some = file.read_text().splitlines()[0]
    return int(some.rpartition("total=")[2]) / 1000


def iowait(proc: Path) -> dict[str, float]:
    """Time in which processors had nothing to do while a task waited for a disk, added up over all processors."""
    cpu = (proc / "stat").read_text().splitlines()[0].split()  # cpu user nice system idle iowait ...
    return {"iowait": int(cpu[5]) * 1000 / os.sysconf("SC_CLK_TCK")}


def cpu_seconds(proc: Path = PROC) -> float | None:
    """How long processors have worked since the machine started, added up over all of them; None without ``/proc``."""
    try:
        cpu = (proc / "stat").read_text().splitlines()[0].split()  # cpu user nice system idle iowait irq softirq ...
        return sum(int(cpu[i]) for i in (1, 2, 3, 6, 7)) / os.sysconf("SC_CLK_TCK")
    except (OSError, ValueError, LookupError):
        return None


def memory(proc: Path) -> MemoryRecord:
    """How much written data isn't on the disk yet, and how much memory is unused."""
    lines = dict(line.split(":", 1) for line in (proc / "meminfo").read_text().splitlines())
    dirty, writeback, free = (int(lines[name].split()[0]) * 1024 for name in ("Dirty", "Writeback", "MemFree"))
    return {"dirty_bytes": dirty, "writeback_bytes": writeback, "free_bytes": free}
