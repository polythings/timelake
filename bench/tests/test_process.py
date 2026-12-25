"""Checks that run side by side in processes (`timebench.process`)."""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from timebench.process import side_by_side

if TYPE_CHECKING:
    from collections.abc import Callable, Generator

LONG = 1_000_000
"""More characters than fit in a pipe that nobody reads."""


@contextmanager
def long_answers() -> Generator[Callable[[str], list[str]]]:
    """Starts a check with long results."""
    yield lambda group: [group * LONG]


@contextmanager
def slow() -> Generator[Callable[[str], list[str]]]:
    """Starts a check that takes long for every group but ``a``."""

    def check(group: str) -> list[str]:
        time.sleep(0 if group == "a" else 600)
        return []

    yield check


def one_result(name: str) -> None:
    """Runs a check until its first result, and then waits: the program that the test below kills."""
    next(side_by_side({"long_answers": long_answers, "slow": slow}[name], ["a", "b", "c"], 2))
    print("started", flush=True)
    time.sleep(600)


@pytest.mark.parametrize("name", ["long_answers", "slow"])
def test_the_processes_of_a_check_end_when_it_is_killed(name: str) -> None:
    folder, module = Path(__file__).parent, Path(__file__).stem
    command = [sys.executable, "-c", f"import {module}; {module}.one_result({name!r})"]
    with subprocess.Popen(command, cwd=folder, stdout=subprocess.PIPE, text=True, start_new_session=True) as program:
        try:
            assert program.stdout
            assert program.stdout.readline() == "started\n"
            program.kill()
            program.communicate(timeout=20)  # until no process has its output open any more
        except subprocess.TimeoutExpired:
            pytest.fail("processes of the check are still there")
        finally:
            with suppress(OSError):
                os.killpg(program.pid, signal.SIGKILL)
