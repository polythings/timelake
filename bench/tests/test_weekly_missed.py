"""``infra/weekly.sh missed`` and ``collect``: runs that never came or broke off, with stand-ins for AWS and GitHub."""

from __future__ import annotations

import os
import shutil
import subprocess
import time
from typing import TYPE_CHECKING

import pytest

from timebench import BENCH

if TYPE_CHECKING:
    from pathlib import Path

AWS = """#!/bin/sh
case "$1 $2" in
  "cloudformation describe-stacks") echo name ;;
  "s3 sync") cp -p bucket/* "$4" ;;
  "s3api list-objects-v2") cat marks ;;
  "ec2 describe-instances") cat state ;;
  *) exit 1 ;;
esac
"""
# The workflow's runs, newest first, with how their start went. Yesterday was 24 December.
GH = """#!/bin/sh
case "$1 $2" in
  "run list") cut -d ' ' -f 1 starts ;;
  "run view") sed -n "s/^$3 //p" starts ;;
  *) exit 1 ;;
esac
"""
DATE = """#!/bin/sh
case $* in *%u*) cat day ;; *) echo 2026-12-24 ;; esac
"""
SKIPPED = "13 skipped 2026-12-25T06:56:23Z"
STARTED = "11 success 2026-12-24T13:00:21Z"
BEFORE = "2026-12-15T14:09:35+00:00\t_out/logs/weekly.done\n2026-10-15T21:06:49+00:00\t_out/logs/weekly.failed\n"
FRIDAY, WEDNESDAY = 5, 3


@pytest.fixture
def bench(tmp_path: Path) -> Path:
    """A folder with the script, the stand-ins, and nothing in the repository or in the bucket."""
    for folder in ("infra", "results/runs", "bin", "infra/bucket"):
        (tmp_path / folder).mkdir(parents=True)
    for script in ("weekly.sh", "env.sh"):
        shutil.copy(BENCH / "infra" / script, tmp_path / "infra")
    for name, program in {"aws": AWS, "gh": GH, "date": DATE}.items():
        (tmp_path / "bin" / name).write_text(program)
        (tmp_path / "bin" / name).chmod(0o755)
    return tmp_path


def weekly(bench: Path, command: str) -> subprocess.CompletedProcess[str]:
    env = {**os.environ, "PATH": f"{bench}/bin:{os.environ['PATH']}", "AWS_ACCESS_KEY_ID": "test"}
    script = ["bash", bench / "infra/weekly.sh", command]
    return subprocess.run(script, env=env, capture_output=True, text=True, timeout=30, check=False)


def missed(
    bench: Path, *starts: str, day: int = FRIDAY, marks: str = "", state: str = "stopped"
) -> tuple[int, list[str]]:
    """How the look for missing runs ends, and what it says."""
    given = {"starts": "\n".join(starts) + "\n", "day": f"{day}\n", "marks": BEFORE + marks, "state": f"{state}\n"}
    for name, text in given.items():
        (bench / "infra" / name).write_text(text)
    done = weekly(bench, "missed")
    assert done.stderr == ""
    return done.returncode, done.stdout.splitlines()


def test_a_run_that_is_done(bench: Path) -> None:
    marks = "2026-12-25T01:41:36+00:00\t_out/logs/profile-iiot.done\n"
    assert missed(bench, SKIPPED, STARTED, marks=marks) == (0, ["the run that 11 started is done"])


def test_a_run_that_still_runs(bench: Path) -> None:
    assert missed(bench, SKIPPED, STARTED, state="running") == (0, ["the run that 11 started isn't done yet"])


def test_a_run_that_failed(bench: Path) -> None:
    marks = "2026-12-24T15:00:00+00:00\t_out/logs/profile-iiot.failed\n"
    code, (said,) = missed(bench, SKIPPED, STARTED, marks=marks)
    assert code == 1
    assert said.startswith("::error::The run that 11 started failed")


@pytest.mark.parametrize("day", [WEDNESDAY, FRIDAY])
def test_a_run_that_broke_off(bench: Path, day: int) -> None:
    """The marks of earlier runs don't count. A start may be so late that its run ends two days after it was due."""
    code, (said,) = missed(bench, SKIPPED, STARTED, day=day)
    assert code == 1
    assert said.startswith("::error::The run that 11 started broke off")


def test_the_newest_start_counts(bench: Path) -> None:
    marks = "2026-12-24T14:00:00+00:00\t_out/logs/profile-iiot.failed\n"
    again = "12 success 2026-12-24T15:00:00Z"
    assert missed(bench, again, STARTED, marks=marks, state="running")[0] == 0


def test_a_start_that_waits_for_the_instance(bench: Path) -> None:
    assert missed(bench, SKIPPED, "11  2026-12-24T13:00:21Z") == (0, ["11 is still starting a run"])


@pytest.mark.parametrize("starts", [[SKIPPED], ["11 failure 2026-12-24T13:00:21Z"]])
def test_a_start_that_never_came(bench: Path, starts: list[str]) -> None:
    code, (said,) = missed(bench, *starts)
    assert code == 1
    assert said.startswith("::error::No run has started since 2026-12-24")
    assert missed(bench, *starts, day=WEDNESDAY) == (0, ["no start was due yesterday"])


def test_collect_names_the_runs_that_broke_off(bench: Path) -> None:
    now = time.time()
    end = '{"kind": "end", "finished": "2026-12-24T18:00:00+00:00"}\n'
    files = {
        "done.jsonl": (end, now),
        "published.jsonl": ('{"kind": "run"}\n', now - 90_000),
        "running.jsonl": ('{"kind": "run"}\n', now - 80_000),
        "broken.jsonl": ('{"kind": "run"}\n{"kind": "query", "sql": "LIKE \'a%\'"}\n', now - 90_000),
    }
    for name, (text, changed) in files.items():
        (bench / "infra/bucket" / name).write_text(text)
        os.utime(bench / "infra/bucket" / name, (changed, changed))
    (bench / "results/runs/published.jsonl").touch()
    done = weekly(bench, "collect")
    assert (done.returncode, done.stderr) == (0, "")
    warning, new = done.stdout.splitlines()
    assert new == "new: done.jsonl"
    assert warning.startswith("::warning title=A run broke off::broken.jsonl ")
    assert warning.endswith('{"kind": "query", "sql": "LIKE \'a%25\'"}')
    assert {f.name for f in (bench / "results/runs").iterdir()} == {"done.jsonl", "published.jsonl"}
