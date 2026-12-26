"""Processes that use some build of Timelake, driven over standard input and output, and checks that run side by side.

Such a process reads a command per line, a JSON list of name, arguments, and options, and answers each with one line:
``{"ok": …}`` or ``{"error": …}`` (``orders_process.py``, ``compat_process.py``, ``compat_process.mjs``).
"""

from __future__ import annotations

import json
import multiprocessing as mp
import os
import queue
import subprocess
import sys
import threading
import traceback
from contextlib import suppress
from typing import IO, TYPE_CHECKING, Any, TypeAlias, TypeVar, cast

if TYPE_CHECKING:
    from collections.abc import Callable, Iterator, Sequence
    from contextlib import AbstractContextManager
    from pathlib import Path

    T = TypeVar("T")
    Started: TypeAlias = Callable[[], AbstractContextManager[Callable[[str], list[T]]]]


class CheckError(Exception):
    """The check itself went wrong, not Timelake."""


class Process:
    """A program that answers commands."""

    def __init__(self, command: Sequence[str], env: dict[str, str] | None = None) -> None:
        env = os.environ | (env or {})
        self.process = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env)
        self.input, self.output = cast("IO[str]", self.process.stdin), cast("IO[str]", self.process.stdout)

    def send(self, name: str, *args: object, **options: object) -> None:
        """Sends a command without waiting for its answer."""
        with suppress(BrokenPipeError):  # it has ended: ``answer`` says so
            self.input.write(json.dumps([name, args, options]) + "\n")
            self.input.flush()

    def answer(self) -> dict[str, Any]:
        """The answer to the last command."""
        line = self.output.readline()
        return json.loads(line) if line else {"error": f"the process ended with {self.process.wait()}"}

    def call(self, name: str, *args: object, **options: object) -> dict[str, Any]:
        """Runs a command."""
        self.send(name, *args, **options)
        return self.answer()

    def do(self, name: str, *args: object, **options: object) -> Any:  # noqa: ANN401 (whatever the command returns)
        """Runs a command that has to work for the check to go on."""
        answer = self.call(name, *args, **options)
        if "error" in answer:
            msg = f"{name}{args}: {answer['error']}"
            raise CheckError(msg)
        return answer["ok"]

    def kill(self) -> None:
        """Ends the process at once."""
        self.process.kill()
        self.process.wait()
        for pipe in (self.input, self.output):
            with suppress(OSError):
                pipe.close()


def python(script: Path, args: Sequence[str], engine: Path | None = None) -> Process:
    """A Python script that uses the installed ``timelake`` package, or the one in the folder ``engine``."""
    return Process([sys.executable, str(script), *args], {"PYTHONPATH": str(engine)} if engine else None)


def end_with_parent() -> None:
    """Makes this process end as soon as the one that started it has ended, also if that one was killed.

    Otherwise it could stay for good: it waits to hand its results to a queue that nobody reads any more, and can't see
    that, since it has both ends of the queue's pipe itself.
    """
    if parent := mp.parent_process():

        def watch() -> None:
            parent.join()
            os._exit(1)  # not sys.exit: that would wait for the queue

        threading.Thread(target=watch, daemon=True).start()


class UnfinishedError(CheckError):
    """Groups that a check couldn't finish, each with why."""

    def __init__(self, groups: dict[str, str]) -> None:
        super().__init__("not finished: " + "; ".join(f"{group} ({why})" for group, why in groups.items()))
        self.groups = groups


Done: TypeAlias = "tuple[str, list[T], str]"
"""A group with its results, and why it isn't finished if it isn't."""


def _work(started: Started[T], todo: mp.Queue[str | None], done: mp.Queue[Done[T]]) -> None:
    """Checks groups from a queue until it ends, in a process of its own."""
    end_with_parent()
    group = todo.get()
    while group is not None:
        with started() as check:
            group = _check(check, group, todo, done)


def _check(
    check: Callable[[str], list[T]], group: str | None, todo: mp.Queue[str | None], done: mp.Queue[Done[T]]
) -> str | None:
    """Checks a group and those after it until one fails; returns the next.

    What the check needs is started anew for that one: a failure can leave it in any state.
    """
    while group is not None:
        try:
            done.put((group, check(group), ""))
        except Exception as e:  # noqa: BLE001 (told with the group; the others have nothing to do with it)
            traceback.print_exc()
            done.put((group, [], f"{type(e).__name__}: {e}"[:400]))
            return todo.get()
        group = todo.get()
    return None


def side_by_side(started: Started[T], groups: Sequence[str], jobs: int) -> Iterator[tuple[str, list[T]]]:
    """Checks groups in ``jobs`` processes; yields the results of each as it ends.

    ``started`` starts what the check needs, and gives the function that checks one group by its name. Where a group
    fails, the others go on, and an ``UnfinishedError`` comes after them.
    """
    waiting, unfinished = list(groups), dict[str, str]()
    spawn = mp.get_context("spawn")
    todo, done = spawn.Queue(), spawn.Queue()
    workers = [spawn.Process(target=_work, args=(started, todo, done)) for _ in range(min(jobs, len(waiting)))]
    for group in [*waiting, *(None for _ in workers)]:
        todo.put(group)
    for worker in workers:
        worker.start()
    while waiting:
        working = any(worker.is_alive() for worker in workers)  # asked first: what one put before it ended is there
        try:
            group, results, why = done.get(timeout=1)
        except queue.Empty:
            if working:
                continue
            break
        waiting.remove(group)
        if why:
            unfinished[group] = why
        else:
            yield group, results
    for worker in workers:
        worker.join()
    if codes := [str(worker.exitcode) for worker in workers if worker.exitcode]:
        unfinished |= dict.fromkeys(waiting, f"a process of the check ended with {', '.join(codes)}")
    if unfinished:
        raise UnfinishedError(unfinished)
