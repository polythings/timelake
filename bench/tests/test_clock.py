"""What the time of a query covers: from sending it until its whole answer is in the client's memory, and nothing else.

Every Python reader answers a time, a text, a number, a list, and nothing at all, in a new process as in a run. No
module may be loaded meanwhile, and nothing may look at the answer. The database servers' readers talk to stand-ins
here, so runs also note what was loaded (``loaded_while_timed``).
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow as pa
import pytest
from stand_ins import ANSWERS, ROWS, SQL

from timebench.config import BenchConfig
from timebench.systems import System, systems
from timebench.targets import Place, Target, Tuning
from timebench.workloads import TableSpec

if TYPE_CHECKING:
    from collections.abc import Generator

HERE = Path(__file__).parent
FILES = [
    (name, reader)
    for name in ("reference", "timelake", "iceberg", "lance", "parquet")
    for reader in systems()[name].readers
]
SERVERS = [
    (name, systems()[name].readers[0]) for name in ("timescaledb", "questdb", "clickhouse", "influxdb3", "iotdb")
]


@pytest.fixture
def config(tmp_path: Path) -> BenchConfig:
    return BenchConfig(lakes=tmp_path / "lakes")


@pytest.fixture(scope="module")
def ports() -> Generator[dict[str, int]]:
    """The ports of PostgreSQL's, InfluxDB's, and IoTDB's stand-ins."""
    with subprocess.Popen([sys.executable, HERE / "stand_ins.py"], stdout=subprocess.PIPE, text=True) as servers:
        assert servers.stdout
        try:
            yield json.loads(servers.stdout.readline())
        finally:
            servers.terminate()


def measured(system: str, reader: str, config: BenchConfig, cwd: Path) -> dict[str, dict[str, Any]]:
    """The records of every query in ``SQL``, with one repeat each, from a new process as a run starts it."""
    job = {"system": system, "reader": reader, "target": "local", "dataset": "d", "tuning": Tuning.TUNED, "runs": 1}
    done = subprocess.run(
        [sys.executable, HERE / "clock_worker.py", json.dumps(job), json.dumps(SQL)],
        cwd=cwd,
        env=config.environ(),
        capture_output=True,
        text=True,
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    return json.loads(done.stdout.splitlines()[-1])


def assert_only_the_query_was_timed(records: dict[str, dict[str, Any]]) -> None:
    """Every kind of answer came, and nothing was loaded for it while the clock ran."""
    assert {kind: r["rows"] for kind, r in records.items()} == {kind: a.num_rows for kind, a in ANSWERS.items()}
    assert {kind: r["loaded_while_timed"] for kind, r in records.items() if "loaded_while_timed" in r} == {}
    assert all(len(r["times"]) == 2 for r in records.values())


@pytest.mark.parametrize(("system", "reader"), FILES)
def test_only_the_query_is_timed_on_files(system: str, reader: str, config: BenchConfig, tmp_path: Path) -> None:
    place = Place(Target("local"), "d", system, config=config)
    place.clear()
    tables: System = systems()[system](place, "d")
    tables.reset()
    tables.create(TableSpec("readings", "time", ("device",)), ROWS.schema)
    tables.append("readings", ROWS)
    place.save_state(tables.state())
    assert_only_the_query_was_timed(measured(system, reader, config, tmp_path))


@pytest.mark.parametrize(("system", "reader"), SERVERS)
def test_only_the_query_is_timed_on_servers(
    system: str, reader: str, config: BenchConfig, ports: dict[str, int], tmp_path: Path
) -> None:
    for kind, answer in ANSWERS.items():
        with pa.ipc.new_file(tmp_path / f"{kind}.arrow", answer.schema) as file:
            file.write_table(answer)
    state = {"schema": "d", "database": "d", "url": f"http://127.0.0.1:{ports['influx']}", "tables": {}}
    Place(Target("local"), "d", system, config=config).save_state(state)
    servers = BenchConfig(
        lakes=config.lakes,
        timescaledb_dsn=f"postgresql://127.0.0.1:{ports['postgres']}/bench",
        questdb_pg=f"127.0.0.1:{ports['postgres']}",
        iotdb=f"127.0.0.1:{ports['iotdb']}",
    )
    assert_only_the_query_was_timed(measured(system, reader, servers, tmp_path))
