"""``infra/weekly.sh start`` against a stand-in for the AWS CLI."""

from __future__ import annotations

import os
import subprocess
from typing import TYPE_CHECKING

import pytest

from timebench import BENCH

if TYPE_CHECKING:
    from pathlib import Path

# Answers every call weekly.sh makes, and fails the first $FAILURES `start-instances` calls with $ERROR.
AWS = """#!/usr/bin/env bash
echo "$1 $2" >> "$CALLS"
case "$1 $2" in
  "ec2 start-instances")
    if [ "$(grep -c '^ec2 start-instances' "$CALLS")" -le "$FAILURES" ]; then
      echo "An error occurred ($ERROR) when calling the StartInstances operation" >&2
      exit 254
    fi ;;
  "cloudformation describe-stacks") echo i-0123 ;;
  "ssm describe-instance-information") echo Online ;;
  "ssm send-command") echo command-1 ;;
  "ssm get-command-invocation") echo Success ;;
esac
"""


@pytest.fixture
def calls(tmp_path: Path) -> Path:
    """The file the stand-in lists its calls in."""
    stub = tmp_path / "bin" / "aws"
    stub.parent.mkdir()
    stub.write_text(AWS)
    stub.chmod(0o755)
    return tmp_path / "calls"


def start(calls: Path, failures: int, error: str = "InsufficientInstanceCapacity") -> subprocess.CompletedProcess[str]:
    """Runs ``weekly.sh start`` with a start that fails ``failures`` times."""
    env = {
        **os.environ,
        "PATH": f"{calls.parent / 'bin'}:{os.environ['PATH']}",
        "CALLS": str(calls),
        "FAILURES": str(failures),
        "ERROR": error,
        "START_RETRY_S": "0",
        "START_TRIES": "3",
        "AWS_ACCESS_KEY_ID": "test",
    }
    command = ["bash", BENCH / "infra" / "weekly.sh", "start", "abc123", "weekly"]
    return subprocess.run(command, env=env, capture_output=True, text=True, timeout=60, check=False)


def test_start_waits_for_capacity(calls: Path) -> None:
    done = start(calls, failures=2)
    assert done.returncode == 0, done.stderr
    made = calls.read_text().splitlines()
    assert made.count("ec2 start-instances") == 3
    assert "ec2 stop-instances" not in made
    assert made.count("ssm send-command") == 2  # the checkout, and the run


def test_start_gives_up_without_capacity(calls: Path) -> None:
    done = start(calls, failures=9)
    assert done.returncode != 0
    assert "no capacity for i-0123 after 3 tries" in done.stderr
    assert calls.read_text().splitlines().count("ec2 start-instances") == 3


def test_start_fails_at_once_on_other_errors(calls: Path) -> None:
    done = start(calls, failures=9, error="UnauthorizedOperation")
    assert done.returncode != 0
    assert "UnauthorizedOperation" in done.stderr
    assert calls.read_text().splitlines().count("ec2 start-instances") == 1
