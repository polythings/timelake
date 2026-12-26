"""The systems whose writers need a JVM.

The protocol is tested with a stand-in process. The tests of the real writers run only where ``infra/jvm.sh`` built
them, on a machine of a benchmark run: neither CI nor a laptop has them.
"""

from __future__ import annotations

import sys
from typing import TYPE_CHECKING

import pytest
from lakes import need, rows, table, values
from test_harness import Tiny

from timebench import harness, jvm
from timebench.config import BenchConfig
from timebench.results import read_jsonl
from timebench.systems.hudi import Hudi
from timebench.systems.paimon import Paimon
from timebench.targets import Target, Tuning

if TYPE_CHECKING:
    from pathlib import Path

    from timebench.systems.jvm import JvmSystem

STAND_IN = """
import json, sys
import pyarrow as pa
for line in sys.stdin:
    command = json.loads(line)
    print("noise", file=sys.stderr)
    if command["op"] == "maintain":
        break
    if command["op"] == "append":
        with open(command["file"], "rb") as file:
            rows = pa.ipc.open_stream(file).read_all().num_rows
        answer = {"error": f"{command['table']} got {rows} rows"}
    else:
        answer = {"ok": True}
    print(json.dumps(answer), flush=True)
"""


@pytest.fixture
def built() -> None:
    if not (jvm.HOME / "stamp").is_file():
        pytest.skip("the JVM writers aren't built (infra/jvm.sh)")
    need("httpfs")


@pytest.fixture
def config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> BenchConfig:
    monkeypatch.setattr(harness, "RUNS", tmp_path / "runs")
    return BenchConfig(lakes=tmp_path / "lakes")


def test_a_command_gets_an_answer_an_error_or_the_end_of_the_process(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(jvm, "command", lambda _: [sys.executable, "-c", STAND_IN])
    writer = jvm.JvmWriter(tmp_path, "none", options={})
    assert writer.start_seconds > 0
    with pytest.raises(jvm.JvmError, match="readings got 2 rows"):
        writer.append("readings", rows(1, 2))
    with pytest.raises(jvm.JvmError, match="the JVM ended with 0"):
        writer.send("maintain")
    writer.close()
    assert "noise" in (tmp_path / "jvm.log").read_text()


def test_a_missing_build_is_named(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(jvm, "HOME", tmp_path)
    with pytest.raises(jvm.JvmError, match=r"infra/jvm\.sh"):
        jvm.command("hudi")


@pytest.mark.usefixtures("built")
@pytest.mark.parametrize("tuning", [Tuning.TUNED, Tuning.DEFAULT])
@pytest.mark.parametrize("name", ["paimon", "hudi"])
def test_a_run_answers_as_the_reference_does(name: str, tuning: Tuning, config: BenchConfig) -> None:
    spec = harness.RunSpec(
        config=config, workload=Tiny(), target=Target("local"), systems=["reference", name], tuning=tuning, runs=1
    )
    records = read_jsonl(harness.run(spec))
    phases = [r for r in records if r["kind"] in {"ingest", "maintain"} and r["system"] == name]
    assert [r["status"] for r in phases] == ["ok", "ok"], phases
    assert 0 < phases[1]["current_data_bytes"] <= phases[1]["data_bytes"]
    assert phases[0]["jvm_start_s"] > 0
    queries = [r for r in records if r["kind"] == "query" and r["system"] == name]
    assert {q["checkpoint"] for q in queries} == {"ingested", "maintained"}
    assert all(q["status"] == "ok" and q["correct"] for q in queries), queries


@pytest.mark.usefixtures("built")
@pytest.mark.parametrize("tuning", [Tuning.TUNED, Tuning.DEFAULT])
@pytest.mark.parametrize("kind", [Paimon, Hudi])
def test_a_row_that_arrives_again_is_kept_once(kind: type[JvmSystem], tuning: Tuning, config: BenchConfig) -> None:
    system = table(kind, config, tuning, dedup=True)
    system.append("readings", rows(1, 2, 2))
    system.append("readings", rows(2, 3))
    assert values(system) == [1, 2, 3]
    system.maintain()
    assert isinstance(system, kind)
    system.release()
    assert values(system) == [1, 2, 3]
