"""The writer process for systems whose writers need a JVM (``tools/jvmwriter``, built by ``infra/jvm.sh``).

It takes one command per line and answers each. A batch goes to it as an Arrow file, so a commit's time has that file
in it. The process starts before the clock and stays until the maintenance is done; how long the start took is recorded
beside the results.
"""

from __future__ import annotations

import json
import subprocess
import time
from typing import IO, TYPE_CHECKING, Any, cast

from timebench import BENCH

if TYPE_CHECKING:
    from pathlib import Path

    import pyarrow as pa

    from timebench.workloads import TableSpec

HOME = BENCH / ".bin/jvm"
HEAP = "4g"
"""The JVM's memory, as much as a small Flink or Spark worker has."""
FLAGS = (
    f"-Xmx{HEAP}",
    "--add-opens=java.base/java.nio=ALL-UNNAMED",  # Arrow's docs ask for it
    "-Dorg.slf4j.simpleLogger.defaultLogLevel=warn",
)


class JvmError(RuntimeError):
    """What the writer answered to a command that failed."""


NOT_FOR = {"paimon": ("hudi-", "avro-", "parquet-"), "hudi": ("paimon-",), "cassandra": ("paimon-", "hudi-", "hadoop-")}
"""Jars that a format's writer runs without: Paimon's bundle has its own copy of classes that Hudi needs."""


def command(kind: str) -> list[str]:
    """How the writer of a format is started."""
    if not (HOME / "stamp").is_file():
        msg = "the JVM writers aren't built: run infra/jvm.sh on the machine of the run"
        raise JvmError(msg)
    jars = [str(jar) for jar in sorted((HOME / "lib").glob("*.jar")) if not jar.name.startswith(NOT_FOR[kind])]
    return [str(HOME / "jdk/bin/java"), *FLAGS, "-cp", ":".join(jars), "bench.Main"]


class JvmWriter:
    """One writer process, with the tables of one system open."""

    def __init__(self, folder: Path, kind: str, **options: object) -> None:
        """Starts the process and opens the tables of the format ``kind``; ``folder`` is for the batches and the log."""
        started = time.perf_counter()
        folder.mkdir(parents=True, exist_ok=True)
        self.batch = folder / "batch.arrows"
        self.log = (folder / "jvm.log").open("ab")
        self.process = subprocess.Popen(
            command(kind), stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.log, text=True
        )
        self.send("open", format=kind, **options)
        self.start_seconds = time.perf_counter() - started

    def send(self, op: str, **arguments: object) -> dict[str, Any]:
        """Runs one command and returns its answer."""
        stdin, stdout = cast("IO[str]", self.process.stdin), cast("IO[str]", self.process.stdout)
        stdin.write(json.dumps({"op": op, **arguments}) + "\n")
        stdin.flush()
        line = stdout.readline()
        if not line:
            msg = f"the JVM ended with {self.process.wait()}; its log is {self.log.name}"
            raise JvmError(msg)
        answer: dict[str, Any] = json.loads(line)
        if "error" in answer:
            raise JvmError(answer["error"])
        return answer

    def write(self, data: pa.Table) -> str:
        """The rows as a file for the process."""
        import pyarrow as pa

        with pa.OSFile(str(self.batch), "wb") as file, pa.ipc.new_stream(file, data.schema) as stream:
            stream.write_table(data)
        return str(self.batch)

    def create(self, spec: TableSpec, schema: pa.Schema) -> None:
        """Creates a table."""
        self.send(
            "create",
            table=spec.name,
            series_key=list(spec.series_key),
            time_column=spec.time_column,
            dedup=spec.dedup,
            file=self.write(schema.empty_table()),
        )

    def append(self, table: str, data: pa.Table) -> None:
        """Commits the rows."""
        self.send("append", table=table, file=self.write(data))

    def close(self) -> None:
        """Ends the process."""
        cast("IO[str]", self.process.stdin).close()
        self.process.wait(timeout=60)
        self.log.close()
