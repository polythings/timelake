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

from timebench.process import UnfinishedError, side_by_side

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


@contextmanager
def failing() -> Generator[Callable[[str], list[str]]]:
    """Starts a check that fails for ``error``, ends its process for a number, and counts the groups since its start."""
    checked: list[str] = []

    def check(group: str) -> list[str]:
        if group.isdigit():
            os._exit(int(group))
        checked.append(group)
        if group == "error":
            msg = "no answer"
            raise OSError(msg)
        return [f"{group} is number {len(checked)}"]

    yield check


def test_the_others_go_on_when_a_group_fails() -> None:
    results: dict[str, list[str]] = {}
    with pytest.raises(UnfinishedError) as unfinished:
        results.update(side_by_side(failing, ["a", "error", "b", "c"], 1))
    assert unfinished.value.groups == {"error": "OSError: no answer"}
    # What the check needs was started anew after the failure.
    assert results == {"a": ["a is number 1"], "b": ["b is number 1"], "c": ["c is number 2"]}


@pytest.mark.parametrize("code", ["3", "0"])
def test_the_others_go_on_when_a_process_ends(code: str) -> None:
    """Whatever it ends with: a group that nobody has checked is never left out silently."""
    results: dict[str, list[str]] = {}
    with pytest.raises(UnfinishedError) as unfinished:
        results.update(side_by_side(failing, [code, "a", "b", "c", "d"], 2))
    assert unfinished.value.groups.keys() == {code}
    assert results.keys() == set("abcd")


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
